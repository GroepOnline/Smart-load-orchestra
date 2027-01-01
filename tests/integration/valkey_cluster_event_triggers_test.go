//go:build integration

package integration

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/relay"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
	"github.com/GroepOnline/Smart-load-orchestra/tests/integration/harness"
)

type recordingTriggerEvaluator struct {
	mu      sync.Mutex
	seen    map[string]int
	failIDs map[string]error
}

func newRecordingTriggerEvaluator(failIDs map[string]error) *recordingTriggerEvaluator {
	return &recordingTriggerEvaluator{
		seen:    make(map[string]int),
		failIDs: failIDs,
	}
}

func (e *recordingTriggerEvaluator) EvaluateInternalEventsBatch(_ context.Context, events []domain.Event) ([]controlsvc.InternalEventEvalOutcome, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]controlsvc.InternalEventEvalOutcome, len(events))
	for i, ev := range events {
		e.seen[ev.ID]++
		if err, ok := e.failIDs[ev.ID]; ok {
			out[i] = controlsvc.InternalEventEvalOutcome{EventID: ev.ID, Err: err}
			continue
		}
		out[i] = controlsvc.InternalEventEvalOutcome{EventID: ev.ID, Result: controlsvc.TriggerEvalResult{MatchedTriggers: 1}}
	}
	return out, nil
}

func (e *recordingTriggerEvaluator) Count(id string) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.seen[id]
}

func (e *recordingTriggerEvaluator) Total() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	total := 0
	for _, n := range e.seen {
		total += n
	}
	return total
}

func newClusterTriggerConsumer(
	t *testing.T,
	pin redisstore.SlotClientProvider,
	outbox *redisstore.OutboxStore,
	eval controlsvc.InternalEventBatchEvaluator,
	clock domain.Clock,
	shard int,
	group, consumer string,
	policy controlsvc.EventTriggerBootstrapPolicy,
	replayWindow time.Duration,
	maxAttempts int,
) *controlsvc.EventTriggerStreamConsumer {
	t.Helper()
	c, err := controlsvc.NewEventTriggerStreamConsumer(controlsvc.EventTriggerStreamConfig{
		EventShardCount:       16,
		Shards:                []int{shard},
		StreamGroup:           group,
		ConsumerName:          consumer,
		OutboxPollInterval:    20 * time.Millisecond,
		OutboxBatchSize:       32,
		StreamMaxLen:          1000,
		StreamReadBlock:       50 * time.Millisecond,
		StreamReadBatchSize:   32,
		StreamClaimMinIdle:    120 * time.Millisecond,
		StreamClaimInterval:   60 * time.Millisecond,
		StreamClaimBatchSize:  32,
		MaxDeliveryAttempts:   maxAttempts,
		BootstrapPolicy:       policy,
		BootstrapReplayWindow: replayWindow,
		IdempotencyDoneTTL:    time.Hour,
		DLQMaxLen:             100,
		WorkerShutdownTimeout: 2 * time.Second,
	}, controlsvc.EventTriggerStreamDeps{
		Slots:     pin,
		Outbox:    outbox,
		Evaluator: eval,
		Clock:     clock,
		Logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewEventTriggerStreamConsumer(%s): %v", consumer, err)
	}
	return c
}

func appendClusterTriggerEvent(ctx context.Context, t *testing.T, outbox *redisstore.OutboxStore, now time.Time, id, eventType string, shard int) {
	t.Helper()
	if err := outbox.Append(ctx, domain.Event{
		ID: id, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		Type:  eventType,
		Shard: int64(shard),
		Data:  map[string]any{"tenant_id": "ten_cluster", "status": "succeeded"},
	}); err != nil {
		t.Fatalf("outbox.Append(%s): %v", id, err)
	}
}

// TestEventTriggerStreamClusterRestartAndReclaim verifies:
//   - AC1: Restarting a consumer after advancing past events older than
//     idempotency_done_ttl_ms produces zero duplicate admissions.
//   - AC2: A peer replica reclaims an unacked pending entry via XAUTOCLAIM
//     after StreamClaimMinIdle and completes delivery.
func TestEventTriggerStreamClusterRestartAndReclaim(t *testing.T) {
	cluster := sharedA14Cluster.Start(t)
	ctx := t.Context()

	controlClient := a14Client(t, cluster, "acl_control", cluster.Password(t, "acl_control"))
	clock := &integrationClock{now: time.Now().UTC().Truncate(time.Millisecond)}
	pin := a14Pin()
	controlPin := redisstore.NewClusterPin(controlClient)
	outbox, err := redisstore.NewOutboxStore(controlPin, clock, 16, pin)
	if err != nil {
		t.Fatal(err)
	}

	const shard = 5
	const group = "chef-event-triggers-ac1-ac2"

	// AC1: bridge + consume once, then advance clock past idempotency_done_ttl_ms
	// and restart with a fresh consumer instance in the same group.
	eval1 := newRecordingTriggerEvaluator(nil)
	consumer1 := newClusterTriggerConsumer(t, controlPin, outbox, eval1, clock, shard, group, "server-a", controlsvc.EventTriggerBootstrapTail, 0, 3)
	if err := consumer1.EnsureGroups(ctx); err != nil {
		t.Fatalf("EnsureGroups: %v", err)
	}
	appendClusterTriggerEvent(ctx, t, outbox, clock.Now(), "evt_01ARZ3NDEKTSV4RRFFQ69G6A11", "job.succeeded", shard)
	if _, err := consumer1.BridgeShard(ctx, shard); err != nil {
		t.Fatalf("BridgeShard: %v", err)
	}
	if n, err := consumer1.ConsumeShard(ctx, shard); err != nil || n != 1 {
		t.Fatalf("ConsumeShard = (%d, %v), want (1, nil)", n, err)
	}
	if got := eval1.Count("evt_01ARZ3NDEKTSV4RRFFQ69G6A11"); got != 1 {
		t.Fatalf("initial delivery count = %d, want 1", got)
	}

	// Simulate restart well after idempotency_done_ttl_ms (1h).
	clock.now = clock.now.Add(4 * time.Hour)
	evalRestart := newRecordingTriggerEvaluator(nil)
	restarted := newClusterTriggerConsumer(t, controlPin, outbox, evalRestart, clock, shard, group, "server-a-restarted", controlsvc.EventTriggerBootstrapTail, 0, 3)
	if err := restarted.EnsureGroups(ctx); err != nil {
		t.Fatalf("restarted EnsureGroups: %v", err)
	}
	if _, err := restarted.BridgeShard(ctx, shard); err != nil {
		t.Fatalf("restarted BridgeShard: %v", err)
	}
	if n, err := restarted.ConsumeShard(ctx, shard); err != nil || n != 0 {
		t.Fatalf("restarted ConsumeShard = (%d, %v), want (0, nil)", n, err)
	}
	if evalRestart.Total() != 0 {
		t.Fatalf("expected 0 duplicate admissions after restart, got %d", evalRestart.Total())
	}

	// AC2: replica-a leaves an entry unacked (transient eval failure), replica-b
	// reclaims it via XAUTOCLAIM after StreamClaimMinIdle and succeeds.
	reclaimEventID := "evt_01ARZ3NDEKTSV4RRFFQ69G6A22"
	appendClusterTriggerEvent(ctx, t, outbox, clock.Now(), reclaimEventID, "job.succeeded", shard)
	if _, err := restarted.BridgeShard(ctx, shard); err != nil {
		t.Fatalf("BridgeShard AC2: %v", err)
	}
	evalFail := newRecordingTriggerEvaluator(map[string]error{reclaimEventID: errors.New("transient store error")})
	replicaA := newClusterTriggerConsumer(t, controlPin, outbox, evalFail, clock, shard, group, "replica-a", controlsvc.EventTriggerBootstrapTail, 0, 3)
	if _, err := replicaA.ConsumeShard(ctx, shard); err == nil {
		t.Fatal("expected replicaA ConsumeShard to return transient eval error")
	}

	time.Sleep(160 * time.Millisecond)

	evalPeer := newRecordingTriggerEvaluator(nil)
	replicaB := newClusterTriggerConsumer(t, controlPin, outbox, evalPeer, clock, shard, group, "replica-b", controlsvc.EventTriggerBootstrapTail, 0, 3)
	reclaimed, err := replicaB.ReclaimShard(ctx, shard)
	if err != nil {
		t.Fatalf("replicaB.ReclaimShard: %v", err)
	}
	if reclaimed != 1 || evalPeer.Count(reclaimEventID) != 1 {
		t.Fatalf("reclaimed=%d count=%d, want 1 and 1", reclaimed, evalPeer.Count(reclaimEventID))
	}
	var prom strings.Builder
	replicaB.WriteMetrics(ctx, &prom)
	if !strings.Contains(prom.String(), `chef_control_event_trigger_reclaimed_total{shard="5"} 1`) {
		t.Fatalf("expected reclaimed metric in output:\n%s", prom.String())
	}
}

// TestEventTriggerStreamClusterConcurrentWithRelay verifies AC3: concurrent
// chef-server EventTriggerStreamConsumer (acl_control) and chef-relay
// relay.Worker (acl_relay) both bridge and consume the same shard without
// dropping any event from either webhooks or internal triggers.
func TestEventTriggerStreamClusterConcurrentWithRelay(t *testing.T) {
	cluster := sharedA14Cluster.Start(t)
	ctx := t.Context()

	controlClient := a14Client(t, cluster, "acl_control", cluster.Password(t, "acl_control"))
	relayClient := a14Client(t, cluster, "acl_relay", cluster.Password(t, "acl_relay"))
	clock := &integrationClock{now: time.Now().UTC().Truncate(time.Millisecond)}
	pin := a14Pin()
	controlPin := redisstore.NewClusterPin(controlClient)
	relayPin := redisstore.NewClusterPin(relayClient)

	controlEntities, err := redisstore.NewEntityStore(controlPin, clock, pin)
	if err != nil {
		t.Fatal(err)
	}
	controlOutbox, err := redisstore.NewOutboxStore(controlPin, clock, 16, pin)
	if err != nil {
		t.Fatal(err)
	}
	relayEntities, err := redisstore.NewEntityStore(relayPin, clock, pin)
	if err != nil {
		t.Fatal(err)
	}
	relayOutbox, err := redisstore.NewOutboxStore(relayPin, clock, 16, pin)
	if err != nil {
		t.Fatal(err)
	}

	signingSecret := "whsec_" + base64.StdEncoding.EncodeToString([]byte("cluster_trigger_relay_secret_32!"))
	t.Setenv("CHEF_CLUSTER_TRIGGER_RELAY_SECRET", signingSecret)
	authResolver, err := auth.NewResolver(auth.ResolverConfig{MaxSecretBytes: 65536})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = authResolver.Close() })

	var hookMu sync.Mutex
	hookSeen := make(map[string]int)
	hookSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		hookMu.Lock()
		hookSeen[r.Header.Get("webhook-id")]++
		hookMu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(hookSrv.Close)

	const (
		shard     = 6
		eventType = "trigger.relay.concurrent"
	)
	seedWebhookSecretAndDest(ctx, t, controlEntities, "sec_01ARZ3NDEKTSV4RRFFQ69G6B01", "sub_01ARZ3NDEKTSV4RRFFQ69G6B01", "CHEF_CLUSTER_TRIGGER_RELAY_SECRET", hookSrv.URL+"/hook", []string{eventType})

	relaySecretResolver, err := webhook.NewEntitySecretResolver(relayEntities, authResolver, "webhook")
	if err != nil {
		t.Fatal(err)
	}
	relayDispatcher, err := webhook.NewSubscriptionDispatcherWithClient(hookSrv.Client(), relaySecretResolver, relayPin, pin, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	relayCfg := loadClusterRelayConfig(t, "relay-concurrent", []int{shard})
	relayCfg.StreamGroup = "chef-relay-ac3"
	relayWorker, err := relay.NewWorker(relayCfg, relay.Dependencies{
		Slots: relayPin, Outbox: relayOutbox, Destinations: relayEntities, Deliverer: relayDispatcher,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}

	eval := newRecordingTriggerEvaluator(nil)
	triggerConsumer := newClusterTriggerConsumer(t, controlPin, controlOutbox, eval, clock, shard, "chef-event-triggers-ac3", "server-concurrent", controlsvc.EventTriggerBootstrapTail, 0, 3)

	if err := relayWorker.EnsureGroups(ctx); err != nil {
		t.Fatalf("relay EnsureGroups: %v", err)
	}
	if err := triggerConsumer.EnsureGroups(ctx); err != nil {
		t.Fatalf("trigger EnsureGroups: %v", err)
	}

	runCtx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		_ = relayWorker.Run(runCtx)
	}()
	go func() {
		defer wg.Done()
		_ = triggerConsumer.Run(runCtx)
	}()

	eventIDs := []string{
		"evt_01ARZ3NDEKTSV4RRFFQ69G6C01",
		"evt_01ARZ3NDEKTSV4RRFFQ69G6C02",
		"evt_01ARZ3NDEKTSV4RRFFQ69G6C03",
		"evt_01ARZ3NDEKTSV4RRFFQ69G6C04",
		"evt_01ARZ3NDEKTSV4RRFFQ69G6C05",
		"evt_01ARZ3NDEKTSV4RRFFQ69G6C06",
	}
	for _, id := range eventIDs {
		appendClusterTriggerEvent(ctx, t, controlOutbox, clock.Now(), id, eventType, shard)
	}

	deadline := harness.TestDeadline(10 * time.Second)
	for time.Now().Before(deadline) {
		hookMu.Lock()
		hooksOK := len(hookSeen) == len(eventIDs)
		hookMu.Unlock()
		triggersOK := true
		for _, id := range eventIDs {
			if eval.Count(id) < 1 {
				triggersOK = false
				break
			}
		}
		if hooksOK && triggersOK {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	cancel()
	wg.Wait()

	for _, id := range eventIDs {
		if eval.Count(id) < 1 {
			t.Fatalf("internal trigger consumer missed event %s", id)
		}
		hookMu.Lock()
		gotHook := hookSeen[id]
		hookMu.Unlock()
		if gotHook < 1 {
			t.Fatalf("relay worker missed webhook event %s", id)
		}
	}
}

// TestEventTriggerStreamClusterDLQAndBootstrap verifies:
//   - AC4: A permanently failing event moves to same-slot {ev:<shard>}:trigger_dlq
//     after MaxDeliveryAttempts under WAITAOF durability without stalling healthy events.
//   - AC5: First-deploy bootstrap ("tail" and "bounded_replay") skips 7-day-old
//     historical stream entries.
func TestEventTriggerStreamClusterDLQAndBootstrap(t *testing.T) {
	cluster := sharedA14Cluster.Start(t)
	ctx := t.Context()

	controlClient := a14Client(t, cluster, "acl_control", cluster.Password(t, "acl_control"))
	clock := &integrationClock{now: time.Now().UTC().Truncate(time.Millisecond)}
	pin := a14Pin()
	controlPin := redisstore.NewClusterPin(controlClient)
	outbox, err := redisstore.NewOutboxStore(controlPin, clock, 16, pin)
	if err != nil {
		t.Fatal(err)
	}

	// --- AC4: Poison event dead-lettered under WAITAOF without stalling healthy event ---
	const dlqShard = 7
	poisonID := "evt_01ARZ3NDEKTSV4RRFFQ69G6D01"
	healthyID := "evt_01ARZ3NDEKTSV4RRFFQ69G6D02"
	evalDLQ := newRecordingTriggerEvaluator(map[string]error{poisonID: errors.New("permanent trigger failure")})
	consumerDLQ := newClusterTriggerConsumer(t, controlPin, outbox, evalDLQ, clock, dlqShard, "chef-event-triggers-ac4", "server-dlq", controlsvc.EventTriggerBootstrapTail, 0, 2)
	if err := consumerDLQ.EnsureGroups(ctx); err != nil {
		t.Fatalf("EnsureGroups AC4: %v", err)
	}
	appendClusterTriggerEvent(ctx, t, outbox, clock.Now(), poisonID, "job.failed", dlqShard)
	appendClusterTriggerEvent(ctx, t, outbox, clock.Now(), healthyID, "job.succeeded", dlqShard)
	if _, err := consumerDLQ.BridgeShard(ctx, dlqShard); err != nil {
		t.Fatalf("BridgeShard AC4: %v", err)
	}
	if _, err := consumerDLQ.ConsumeShard(ctx, dlqShard); err == nil {
		t.Fatal("expected ConsumeShard to report poison failure")
	}
	if evalDLQ.Count(healthyID) != 1 {
		t.Fatalf("healthy event should not stall behind poison event: count=%d", evalDLQ.Count(healthyID))
	}

	time.Sleep(160 * time.Millisecond)
	if _, err := consumerDLQ.ReclaimShard(ctx, dlqShard); err == nil {
		t.Fatal("expected ReclaimShard to report attempt-2 poison failure while routing to DLQ")
	}

	depths, err := consumerDLQ.DLQDepths(ctx)
	if err != nil {
		t.Fatalf("DLQDepths: %v", err)
	}
	if depths[dlqShard] != 1 {
		t.Fatalf("DLQDepths[%d] = %d, want 1", dlqShard, depths[dlqShard])
	}
	lags, err := consumerDLQ.StreamLag(ctx)
	if err != nil {
		t.Fatalf("StreamLag: %v", err)
	}
	if lags[dlqShard] != 0 {
		t.Fatalf("StreamLag[%d] = %d, want 0 after DLQ XACK", dlqShard, lags[dlqShard])
	}
	dlqKey, _ := redisstore.OutboxTriggerDLQKey(dlqShard)
	dlqCmd, err := controlPin.Cmdable(ctx, dlqKey)
	if err != nil {
		t.Fatal(err)
	}
	entries, err := dlqCmd.XRange(ctx, dlqKey, "-", "+").Result()
	if err != nil || len(entries) != 1 {
		t.Fatalf("XRange(%s) = (%d, %v), want (1, nil)", dlqKey, len(entries), err)
	}
	if entries[0].Values["event_id"] != poisonID {
		t.Fatalf("DLQ event_id = %v, want %s", entries[0].Values["event_id"], poisonID)
	}

	// --- AC5: First-deploy bootstrap skips 7-day-old historical entries ---
	const bootShard = 8
	streamKey, _ := redisstore.OutboxStreamKey(bootShard)
	bootCmd, err := controlPin.Cmdable(ctx, streamKey)
	if err != nil {
		t.Fatal(err)
	}
	now := clock.Now()
	oldEvent, _ := json.Marshal(domain.Event{ID: "evt_01ARZ3NDEKTSV4RRFFQ69G6E01", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now.Add(-7 * 24 * time.Hour), UpdatedAt: now.Add(-7 * 24 * time.Hour), Type: "job.succeeded", Shard: bootShard})
	recentEvent, _ := json.Marshal(domain.Event{ID: "evt_01ARZ3NDEKTSV4RRFFQ69G6E02", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now.Add(-10 * time.Second), UpdatedAt: now.Add(-10 * time.Second), Type: "job.succeeded", Shard: bootShard})
	if err := bootCmd.XAdd(ctx, &redis.XAddArgs{
		Stream: streamKey,
		ID:     formatStreamTimeID(now.Add(-7 * 24 * time.Hour)),
		Values: map[string]any{"event_id": "evt_01ARZ3NDEKTSV4RRFFQ69G6E01", "event_type": "job.succeeded", "payload": string(oldEvent)},
	}).Err(); err != nil {
		t.Fatalf("XAdd 7d-old entry: %v", err)
	}
	if err := bootCmd.XAdd(ctx, &redis.XAddArgs{
		Stream: streamKey,
		ID:     formatStreamTimeID(now.Add(-10 * time.Second)),
		Values: map[string]any{"event_id": "evt_01ARZ3NDEKTSV4RRFFQ69G6E02", "event_type": "job.succeeded", "payload": string(recentEvent)},
	}).Err(); err != nil {
		t.Fatalf("XAdd recent entry: %v", err)
	}

	evalTail := newRecordingTriggerEvaluator(nil)
	tailConsumer := newClusterTriggerConsumer(t, controlPin, outbox, evalTail, clock, bootShard, "chef-event-triggers-ac5-tail", "server-tail", controlsvc.EventTriggerBootstrapTail, 0, 3)
	if err := tailConsumer.EnsureGroups(ctx); err != nil {
		t.Fatalf("tail EnsureGroups: %v", err)
	}
	if n, err := tailConsumer.ConsumeShard(ctx, bootShard); err != nil || n != 0 {
		t.Fatalf("tail ConsumeShard = (%d, %v), want (0, nil)", n, err)
	}
	if evalTail.Total() != 0 {
		t.Fatalf("tail bootstrap replayed %d historical entries, want 0", evalTail.Total())
	}

	evalBounded := newRecordingTriggerEvaluator(nil)
	boundedConsumer := newClusterTriggerConsumer(t, controlPin, outbox, evalBounded, clock, bootShard, "chef-event-triggers-ac5-bounded", "server-bounded", controlsvc.EventTriggerBootstrapBoundedReplay, 5*time.Minute, 3)
	if err := boundedConsumer.EnsureGroups(ctx); err != nil {
		t.Fatalf("bounded EnsureGroups: %v", err)
	}
	if n, err := boundedConsumer.ConsumeShard(ctx, bootShard); err != nil || n != 1 {
		t.Fatalf("bounded ConsumeShard = (%d, %v), want (1, nil)", n, err)
	}
	if evalBounded.Count("evt_01ARZ3NDEKTSV4RRFFQ69G6E01") != 0 {
		t.Fatal("bounded_replay replayed 7-day-old event")
	}
	if evalBounded.Count("evt_01ARZ3NDEKTSV4RRFFQ69G6E02") != 1 {
		t.Fatal("bounded_replay did not deliver recent event within replay window")
	}
}

func formatStreamTimeID(ts time.Time) string {
	return strconv.FormatInt(ts.UnixMilli(), 10) + "-0"
}
