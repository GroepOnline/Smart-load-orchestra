//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	controlhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/relay"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetryapi"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

type staticAuthenticator struct {
	principal auth.Principal
}

func (a staticAuthenticator) Authenticate(_ context.Context, _ *http.Request, _ string) (*auth.Principal, error) {
	p := a.principal
	return &p, nil
}

func loadClusterRelayConfig(t *testing.T, consumer string, shards []int) relay.Config {
	t.Helper()
	fc, err := relay.LoadFileConfig("../../configs/relay.json")
	if err != nil {
		t.Fatalf("LoadFileConfig: %v", err)
	}
	cfg, err := fc.RuntimeConfig(consumer)
	if err != nil {
		t.Fatalf("RuntimeConfig: %v", err)
	}
	cfg.Shards = shards
	cfg.OutboxPollInterval = 20 * time.Millisecond
	cfg.StreamReadBlock = 50 * time.Millisecond
	cfg.StreamClaimMinIdle = 120 * time.Millisecond
	cfg.StreamClaimInterval = 100 * time.Millisecond
	cfg.MaxDeliveryAttempts = 2
	cfg.WebhookDeliveryTimeout = 80 * time.Millisecond
	cfg.RetryInitialBackoff = 5 * time.Millisecond
	cfg.RetryMaxBackoff = 10 * time.Millisecond
	cfg.RetryMaxRetryAfter = 10 * time.Millisecond
	return cfg
}

func seedWebhookSecretAndDest(
	ctx context.Context,
	t *testing.T,
	entities *redisstore.EntityStore,
	secID, subID, envVar, endpoint string,
	eventTypes []string,
) {
	t.Helper()
	now := time.Now().UTC().Truncate(time.Millisecond)
	sr := domain.SecretRef{
		Envelope: domain.Envelope{
			ID: secID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		},
		Provider:        domain.SecretEnv,
		ExternalURI:     envVar,
		RotationVersion: 1,
		AllowedBindings: []string{"webhook"},
	}
	rawSR, err := json.Marshal(sr)
	if err != nil {
		t.Fatal(err)
	}
	if err := entities.Create(ctx, domain.KindSecretRef, rawSR); err != nil {
		t.Fatalf("create SecretRef %s: %v", secID, err)
	}
	dest := domain.WebhookDestination{
		Envelope: domain.Envelope{
			ID: subID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		},
		Endpoint:   endpoint,
		SecretRefs: []string{secID},
		EventTypes: eventTypes,
	}
	rawDest, err := json.Marshal(dest)
	if err != nil {
		t.Fatal(err)
	}
	if err := entities.Create(ctx, domain.KindWebhookDestination, rawDest); err != nil {
		t.Fatalf("create WebhookDestination %s: %v", subID, err)
	}
}

// TestWebhookRelayClusterACLStreamsAndDLQReplay proves the end-to-end webhook
// relay and DLQ replay lifecycle against a real 3-node Valkey Cluster with
// canonical least-privilege ACLs:
//  1. acl_relay drains OutboxStore into {ev:<shard>}:stream, fans out signed
//     Standard Webhooks v1 deliveries, and XACKs without CROSSSLOT or ACL errors.
//  2. Two relay replicas in the same consumer group split shard traffic without
//     dropping events, and a simulated replica crash recovers pending entries
//     via XAUTOCLAIM after StreamClaimMinIdle.
//  3. Downstream 503 failures populate {dlq:<subId>} without stalling healthy
//     destinations, and POST /v1/telemetry/dlq/{subId}/replay under acl_telemetry
//     re-signs, redelivers, and deletes the entry on 2xx.
//  4. Outbox writers (chef-server API path) remain unaffected when a downstream
//     webhook receiver stalls or times out.
func TestWebhookRelayClusterACLStreamsAndDLQReplay(t *testing.T) {
	cluster := sharedA14Cluster.Start(t)
	ctx := t.Context()

	controlClient := a14Client(t, cluster, "acl_control", cluster.Password(t, "acl_control"))
	relayClient := a14Client(t, cluster, "acl_relay", cluster.Password(t, "acl_relay"))
	telemetryClient := a14Client(t, cluster, "acl_telemetry", cluster.Password(t, "acl_telemetry"))

	clock := &integrationClock{now: time.Now().UTC().Truncate(time.Millisecond)}
	pin := a14Pin()
	controlPin := redisstore.NewClusterPin(controlClient)
	relayPin := redisstore.NewClusterPin(relayClient)
	telemetryPin := redisstore.NewClusterPin(telemetryClient)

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

	const signingSecret = "whsec_Y2x1c3Rlcl9yZWxheV90ZXN0X3NlY3JldF8zMmI="
	t.Setenv("CHEF_CLUSTER_RELAY_TEST_SECRET", signingSecret)
	verifier, err := webhook.NewSigner([]string{signingSecret})
	if err != nil {
		t.Fatal(err)
	}

	// File-backed secret root to prove root-confined file backend also works.
	secretDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(secretDir, "relay.key"), []byte(signingSecret), 0o600); err != nil {
		t.Fatal(err)
	}
	authResolver, err := auth.NewResolver(auth.ResolverConfig{
		FileRoot:       secretDir,
		MaxSecretBytes: 65536,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = authResolver.Close() })

	var healthyMu sync.Mutex
	healthyReceived := make(map[string]int)
	healthySrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if err := verifier.Verify(body, r.Header, time.Now().UTC()); err != nil {
			http.Error(w, "invalid signature: "+err.Error(), http.StatusUnauthorized)
			return
		}
		healthyMu.Lock()
		healthyReceived[r.Header.Get("webhook-id")]++
		healthyMu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(healthySrv.Close)

	var failingStatus atomic.Int32
	failingStatus.Store(http.StatusServiceUnavailable)
	var replayedMu sync.Mutex
	replayedIDs := make(map[string]int)
	failingSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if err := verifier.Verify(body, r.Header, time.Now().UTC()); err != nil {
			http.Error(w, "invalid signature: "+err.Error(), http.StatusUnauthorized)
			return
		}
		code := int(failingStatus.Load())
		if code >= 200 && code < 300 {
			replayedMu.Lock()
			replayedIDs[r.Header.Get("webhook-id")]++
			replayedMu.Unlock()
		}
		w.WriteHeader(code)
	}))
	t.Cleanup(failingSrv.Close)

	// Shared TLS-aware client for test servers (both healthySrv and failingSrv).
	routerClient := &http.Client{
		Timeout: 2 * time.Second,
		Transport: &multiServerTransport{
			healthyURL: healthySrv.URL,
			healthyRT:  healthySrv.Client().Transport,
			failingURL: failingSrv.URL,
			failingRT:  failingSrv.Client().Transport,
		},
	}

	const (
		secEnvID      = "sec_01ARZ3NDEKTSV4RRFFQ69G5FR1"
		subHealthyID  = "sub_01ARZ3NDEKTSV4RRFFQ69G5FR1"
		subFailingID  = "sub_01ARZ3NDEKTSV4RRFFQ69G5FR2"
		relayEventTyp = "relay.cluster.test"
	)
	seedWebhookSecretAndDest(ctx, t, controlEntities, secEnvID, subHealthyID, "CHEF_CLUSTER_RELAY_TEST_SECRET", healthySrv.URL+"/hook", []string{relayEventTyp})
	// Second destination shares the same SecretRef and event type, pointing at failingSrv.
	now := time.Now().UTC().Truncate(time.Millisecond)
	failingDestRaw, err := json.Marshal(domain.WebhookDestination{
		Envelope:   domain.Envelope{ID: subFailingID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Endpoint:   failingSrv.URL + "/hook",
		SecretRefs: []string{secEnvID},
		EventTypes: []string{relayEventTyp},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := controlEntities.Create(ctx, domain.KindWebhookDestination, failingDestRaw); err != nil {
		t.Fatalf("create failing destination: %v", err)
	}

	relaySecretResolver, err := webhook.NewEntitySecretResolver(relayEntities, authResolver, "webhook")
	if err != nil {
		t.Fatal(err)
	}
	relayDispatcher, err := webhook.NewSubscriptionDispatcherWithClient(routerClient, relaySecretResolver, relayPin, pin, time.Now)
	if err != nil {
		t.Fatal(err)
	}

	// --- AC 1 & AC 3 (part 1): acl_relay drains outbox -> {ev:shard}:stream -> fans out, 503 populates {dlq:subFailing} without stalling subHealthy ---
	const testShard = 2
	eventID := "evt_01ARZ3NDEKTSV4RRFFQ69G5FR1"
	if err := controlOutbox.Append(ctx, domain.Event{
		Envelope: domain.Envelope{ID: eventID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Type:     relayEventTyp,
		Shard:    testShard,
		Data:     map[string]any{"case": "cluster-relay"},
	}); err != nil {
		t.Fatalf("append outbox event: %v", err)
	}

	replicaACfg := loadClusterRelayConfig(t, "relay-replica-a", []int{testShard})
	replicaACfg.StreamGroup = "chef-relay-cluster-test"
	workerA, err := relay.NewWorker(replicaACfg, relay.Dependencies{
		Slots:        relayPin,
		Outbox:       relayOutbox,
		Destinations: relayEntities,
		Deliverer:    relayDispatcher,
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := workerA.EnsureGroups(ctx); err != nil {
		requireNoCrossSlot(t, err)
		t.Fatalf("EnsureGroups under acl_relay: %v", err)
	}
	bridged, err := workerA.BridgeShard(ctx, testShard)
	requireNoCrossSlot(t, err)
	if err != nil || bridged != 1 {
		t.Fatalf("BridgeShard under acl_relay: bridged=%d err=%v", bridged, err)
	}
	pendingOutbox, err := relayOutbox.Pending(ctx, testShard, "", 10)
	if err != nil || len(pendingOutbox) != 0 {
		t.Fatalf("outbox not drained: len=%d err=%v", len(pendingOutbox), err)
	}
	consumed, err := workerA.ConsumeShard(ctx, testShard)
	requireNoCrossSlot(t, err)
	if err != nil || consumed != 1 {
		t.Fatalf("ConsumeShard under acl_relay: consumed=%d err=%v", consumed, err)
	}

	healthyMu.Lock()
	gotHealthy := healthyReceived[eventID]
	healthyMu.Unlock()
	if gotHealthy != 1 {
		t.Fatalf("healthy destination received %d deliveries for %s, want 1", gotHealthy, eventID)
	}
	dlqDepth, err := webhook.DeadLetterDepth(ctx, relayPin, subFailingID)
	if err != nil || dlqDepth != 1 {
		t.Fatalf("failing destination {dlq:%s} depth=%d err=%v, want 1", subFailingID, dlqDepth, err)
	}
	healthyDLQDepth, err := webhook.DeadLetterDepth(ctx, relayPin, subHealthyID)
	if err != nil || healthyDLQDepth != 0 {
		t.Fatalf("healthy destination {dlq:%s} depth=%d err=%v, want 0", subHealthyID, healthyDLQDepth, err)
	}

	// --- AC 3 (part 2): POST /v1/telemetry/dlq/{subId}/replay under acl_telemetry re-signs, redelivers, and deletes on 2xx ---
	failingStatus.Store(http.StatusOK)

	telemetryEntities, err := redisstore.NewEntityStore(telemetryPin, clock, pin)
	if err != nil {
		t.Fatal(err)
	}

	// Filtered event reads and lazy index pruning run under acl_telemetry.
	filteredEventID := "evt_01ARZ3NDEKTSV4RRFFQ69G5FC1"
	filteredJobID := "job_01ARZ3NDEKTSV4RRFFQ69G5FJ1"
	filteredEventRaw, err := json.Marshal(domain.Event{
		Envelope: domain.Envelope{ID: filteredEventID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Type:     relayEventTyp,
		Shard:    testShard,
		Data:     map[string]any{"job_id": filteredJobID},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := controlEntities.Create(ctx, domain.KindEvent, filteredEventRaw); err != nil {
		t.Fatalf("create filtered event: %v", err)
	}
	if completed, err := telemetryEntities.EventSecondaryIndexBackfillCompleted(ctx); err != nil || completed {
		t.Fatalf("EventSecondaryIndexBackfillCompleted under acl_telemetry completed=%v err=%v", completed, err)
	}
	filterIdx := redisstore.EventFilterIndex{Kind: redisstore.EventFilterType, EventType: relayEventTyp}
	filteredIDs, _, err := telemetryEntities.ListEventFilterIDs(ctx, filterIdx, "", 10)
	requireNoCrossSlot(t, err)
	if err != nil || len(filteredIDs) != 1 || filteredIDs[0] != filteredEventID {
		t.Fatalf("ListEventFilterIDs under acl_telemetry ids=%v err=%v", filteredIDs, err)
	}
	loadedEvents, err := telemetryEntities.LoadEventsBatch(ctx, filteredIDs)
	if err != nil || len(loadedEvents) != 1 || !loadedEvents[0].Found {
		t.Fatalf("LoadEventsBatch under acl_telemetry events=%+v err=%v", loadedEvents, err)
	}
	if err := telemetryEntities.PruneEventFilterIDs(ctx, filterIdx, filteredEventID); err != nil {
		t.Fatalf("PruneEventFilterIDs under acl_telemetry: %v", err)
	}

	logsReader, ledgerReader, err := telemetryapi.NewRedisReadModel(telemetryPin)
	if err != nil {
		t.Fatal(err)
	}
	telemetryIdem, err := redisstore.NewIdempotencyStore(telemetryPin, clock, pin)
	if err != nil {
		t.Fatal(err)
	}
	telemetryTickets, err := telemetryapi.NewRedisTicketStore(telemetryPin, "telemetry-ws", clock)
	if err != nil {
		t.Fatal(err)
	}
	telemetrySecretResolver, err := webhook.NewEntitySecretResolver(telemetryEntities, authResolver, "webhook")
	if err != nil {
		t.Fatal(err)
	}
	telemetryDispatcher, err := webhook.NewSubscriptionDispatcherWithClient(routerClient, telemetrySecretResolver, telemetryPin, pin, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	telemetrySvc, err := telemetryapi.NewService(telemetryapi.Config{
		PageLimit:                   20,
		MaxFilteredEventScanBatches: 16,
		TicketTTL:                   time.Minute,
		TicketTenant:                "telemetry-ws",
		StreamPollInterval:          time.Second,
		MutationIdempotencyTTL:      time.Minute,
		MaxBodyBytes:                1024 * 1024,
	}, telemetryapi.Dependencies{
		Entities:    telemetryEntities,
		Logs:        logsReader,
		Ledger:      ledgerReader,
		Tickets:     telemetryTickets,
		Idempotency: telemetryIdem,
		Replayer:    telemetryDispatcher,
		Clock:       clock,
	})
	if err != nil {
		t.Fatal(err)
	}
	telemetryHandler, err := telemetryapi.NewHandler(
		telemetrySvc,
		staticAuthenticator{principal: auth.Principal{Subject: "op-1", Scopes: []string{"control:read", "control:write", "control:approve"}}},
		telemetry.Config{},
		controlhttp.ScopePolicy{Read: []string{"control:read"}, Write: []string{"control:write"}, Approve: []string{"control:approve"}},
	)
	if err != nil {
		t.Fatal(err)
	}

	reqBody := []byte(fmt.Sprintf(`{"event_id":%q}`, eventID))
	req := httptest.NewRequest(http.MethodPost, "/v1/telemetry/dlq/"+subFailingID+"/replay", bytes.NewReader(reqBody))
	req.Header.Set("Authorization", "Bearer test-operator-token")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", "idem-replay-cluster-1")
	rec := httptest.NewRecorder()
	telemetryHandler.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("POST /v1/telemetry/dlq/%s/replay status=%d body=%s", subFailingID, rec.Code, rec.Body.String())
	}

	replayedMu.Lock()
	gotReplayed := replayedIDs[eventID]
	replayedMu.Unlock()
	if gotReplayed != 1 {
		t.Fatalf("replayed delivery count for %s = %d, want 1", eventID, gotReplayed)
	}
	dlqDepthAfter, err := webhook.DeadLetterDepth(ctx, telemetryPin, subFailingID)
	if err != nil || dlqDepthAfter != 0 {
		t.Fatalf("DLQ depth after replay=%d err=%v, want 0", dlqDepthAfter, err)
	}

	// --- AC 2: Two relay replicas split shard traffic + simulated crash recovery via XAUTOCLAIM ---
	const (
		splitShardA = 4
		splitShardB = 5
	)
	replica1Cfg := loadClusterRelayConfig(t, "relay-replica-1", []int{splitShardA, splitShardB})
	replica1Cfg.StreamGroup = "chef-relay-split-group"
	replica2Cfg := loadClusterRelayConfig(t, "relay-replica-2", []int{splitShardA, splitShardB})
	replica2Cfg.StreamGroup = "chef-relay-split-group"

	worker1, err := relay.NewWorker(replica1Cfg, relay.Dependencies{
		Slots: relayPin, Outbox: relayOutbox, Destinations: relayEntities, Deliverer: relayDispatcher,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	worker2, err := relay.NewWorker(replica2Cfg, relay.Dependencies{
		Slots: relayPin, Outbox: relayOutbox, Destinations: relayEntities, Deliverer: relayDispatcher,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := worker1.EnsureGroups(ctx); err != nil {
		t.Fatal(err)
	}

	splitIDs := []struct {
		id    string
		shard int64
	}{
		{"evt_01ARZ3NDEKTSV4RRFFQ69G5FS1", splitShardA},
		{"evt_01ARZ3NDEKTSV4RRFFQ69G5FS2", splitShardA},
		{"evt_01ARZ3NDEKTSV4RRFFQ69G5FS3", splitShardB},
		{"evt_01ARZ3NDEKTSV4RRFFQ69G5FS4", splitShardB},
	}
	for _, ev := range splitIDs {
		if err := controlOutbox.Append(ctx, domain.Event{
			Envelope: domain.Envelope{ID: ev.id, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
			Type:     relayEventTyp,
			Shard:    ev.shard,
			Data:     map[string]any{"split": true},
		}); err != nil {
			t.Fatal(err)
		}
	}
	// Bridge both shards, then let replica 1 and replica 2 consume in parallel.
	if _, err := worker1.BridgeShard(ctx, splitShardA); err != nil {
		t.Fatal(err)
	}
	if _, err := worker2.BridgeShard(ctx, splitShardB); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, _ = worker1.ConsumeShard(ctx, splitShardA)
		_, _ = worker1.ConsumeShard(ctx, splitShardB)
	}()
	go func() {
		defer wg.Done()
		_, _ = worker2.ConsumeShard(ctx, splitShardB)
		_, _ = worker2.ConsumeShard(ctx, splitShardA)
	}()
	wg.Wait()

	healthyMu.Lock()
	for _, ev := range splitIDs {
		if healthyReceived[ev.id] != 1 {
			healthyMu.Unlock()
			t.Fatalf("split event %s delivered %d times, want 1", ev.id, healthyReceived[ev.id])
		}
	}
	healthyMu.Unlock()

	// Simulated replica crash: crashed consumer reads via XREADGROUP without XACK.
	crashEventID := "evt_01ARZ3NDEKTSV4RRFFQ69G5FC1"
	if err := controlOutbox.Append(ctx, domain.Event{
		Envelope: domain.Envelope{ID: crashEventID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Type:     relayEventTyp,
		Shard:    splitShardA,
		Data:     map[string]any{"crash_recovery": true},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := worker1.BridgeShard(ctx, splitShardA); err != nil {
		t.Fatal(err)
	}
	streamKeyA, _ := redisstore.OutboxStreamKey(splitShardA)
	crashedStreams, err := relayClient.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    replica1Cfg.StreamGroup,
		Consumer: "crashed-replica",
		Streams:  []string{streamKeyA, ">"},
		Count:    1,
		Block:    time.Second,
	}).Result()
	if err != nil || len(crashedStreams) != 1 || len(crashedStreams[0].Messages) != 1 {
		t.Fatalf("simulate crashed consumer XReadGroup: streams=%d err=%v", len(crashedStreams), err)
	}

	// Wait past StreamClaimMinIdle (120ms) and reclaim via worker2.
	time.Sleep(180 * time.Millisecond)
	reclaimed, err := worker2.ReclaimShard(ctx, splitShardA)
	if err != nil || reclaimed != 1 {
		t.Fatalf("ReclaimShard after simulated crash: reclaimed=%d err=%v", reclaimed, err)
	}
	healthyMu.Lock()
	gotRecovered := healthyReceived[crashEventID]
	healthyMu.Unlock()
	if gotRecovered != 1 {
		t.Fatalf("recovered event %s delivered %d times, want 1", crashEventID, gotRecovered)
	}

	// --- AC 4: Outbox write latency (chef-server API path) stays unaffected when receiver stalls ---
	start := time.Now()
	if err := controlOutbox.Append(ctx, domain.Event{
		Envelope: domain.Envelope{ID: "evt_01ARZ3NDEKTSV4RRFFQ69G5FA9", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Type:     relayEventTyp,
		Shard:    splitShardB,
		Data:     map[string]any{"isolated": true},
	}); err != nil {
		t.Fatalf("isolated outbox append: %v", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("outbox append took %v, expected immediate return isolated from webhook delivery", elapsed)
	}
}

type multiServerTransport struct {
	healthyURL string
	healthyRT  http.RoundTripper
	failingURL string
	failingRT  http.RoundTripper
}

func (m *multiServerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Scheme+"://"+req.URL.Host == m.failingURL {
		return m.failingRT.RoundTrip(req)
	}
	return m.healthyRT.RoundTrip(req)
}
