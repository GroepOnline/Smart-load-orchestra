//go:build integration

package webhook_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/bootstrap"
	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	controlhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetryapi"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
	"github.com/GroepOnline/Smart-load-orchestra/tests/integration/harness"
)

type realClock struct{}

func (realClock) Now() time.Time { return time.Now().UTC() }

type capturedDelivery struct {
	Path      string
	WebhookID string
	Timestamp string
	Signature string
	UserAgent string
	Body      []byte
	Status    int
}

type webhookTestEnv struct {
	rdb        *redis.Client
	pin        redisstore.SlotClientProvider
	entities   *redisstore.EntityStore
	leases     *redisstore.ExclusiveLeaseStore
	outbox     *redisstore.OutboxStore
	dlq        webhook.DeadLetterQueue
	control    *controlsvc.Service
	telemetryH http.Handler
	dispatcher *webhook.Dispatcher
	ids        *domain.ULIDGenerator
	shardCount int
	secretDir  string
	envSecret  string
	fileSecret string
}

func setupWebhookValkeyEnv(t *testing.T, receiver *httptest.Server) *webhookTestEnv {
	t.Helper()
	endpoint := harness.StartValkey(t)
	rdb := redis.NewClient(&redis.Options{Addr: endpoint})
	t.Cleanup(func() { _ = rdb.Close() })

	pin := redisstore.NewStandalonePin(rdb)
	clock := realClock{}
	writePin := redisstore.Pin{Local: 1, Replicas: 0, Timeout: time.Second}
	const shardCount = 4

	entities, err := redisstore.NewEntityStore(pin, clock, writePin)
	if err != nil {
		t.Fatal(err)
	}
	leases, err := redisstore.NewExclusiveLeaseStore(pin, clock, writePin)
	if err != nil {
		t.Fatal(err)
	}
	outbox, err := redisstore.NewOutboxStore(pin, clock, shardCount, writePin)
	if err != nil {
		t.Fatal(err)
	}
	idem, err := redisstore.NewIdempotencyStore(pin, clock, writePin)
	if err != nil {
		t.Fatal(err)
	}
	attemptStore, err := redisstore.NewStore(pin, clock)
	if err != nil {
		t.Fatal(err)
	}
	validator, err := bootstrap.CompileSchemas(filepath.Join("..", "..", "..", "schemas"))
	if err != nil {
		t.Fatal(err)
	}
	ids, err := domain.NewULIDGenerator(clock, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}

	ctrl, err := controlsvc.NewService(controlsvc.Config{
		Planes:              []string{domain.Control},
		SchemaCount:         len(domain.EntityKinds()),
		IdemInflightTTL:     30 * time.Second,
		IdemDoneTTL:         time.Hour,
		MutationJournalTTL:  time.Hour,
		DefaultPageLimit:    20,
		MaxPageLimit:        100,
		EventShardCount:     shardCount,
		DefaultDispatchMode: domain.DispatchShadow,
		DefaultDedupePolicy: domain.DedupeNone,
		ApprovalPolicy:      controlsvc.ApprovalPolicy{ReviewerScopes: []string{"control:approve"}, ConsumeMaxRetries: 2},
		ILBPolicy: ilb.PolicyConfig{
			EWMADecay: 0.2, PeakDecay: 0.1, UCB1Mu: 0.5, DiscountGamma: 0.95,
			Weights:        ilb.Weights{Fit: 0.35, Load: 0.2, Pressure: 0.2, Latency: 0.1, Health: 0.1, Cost: 0.05},
			PSILimits:      ilb.PSILimits{CPUAvg10: 50000000, MemoryAvg10: 50000000, IOAvg10: 50000000, MaxAgeMs: 30000},
			MaxErrorStreak: 3, ErrorStreakCooldownMs: 3000, LatencySaturationMs: 500,
			CostSaturationUnits: 1000, FitSaturation: 2, TierHysteresis: 0.1,
			TopKPerBudget: 2, MaxBurstStartsPerMinute: 60, MinEstimatedUnits: 1,
		},
	}, controlsvc.Dependencies{
		Entities: entities, Aux: entities, Leases: leases, Outbox: outbox,
		Idempotency: idem, Validator: validator, Clock: clock, IDs: ids,
		Attempts: attemptStore, AttemptPin: writePin,
	})
	if err != nil {
		t.Fatal(err)
	}

	secretDir := t.TempDir()
	envSecret := "whsec_" + base64.StdEncoding.EncodeToString([]byte("env-signing-key-0123456789abcdef"))
	fileSecret := "whsec_" + base64.StdEncoding.EncodeToString([]byte("file-signing-key-fedcba987654321"))
	t.Setenv("CHEF_INT_WEBHOOK_ENV_SECRET", envSecret)
	if err := os.WriteFile(filepath.Join(secretDir, "webhook.key"), []byte(fileSecret+"\n"), 0o600); err != nil {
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

	entitySecrets, err := webhook.NewEntitySecretResolver(entities, authResolver, "webhook:sign")
	if err != nil {
		t.Fatal(err)
	}
	dlq, err := webhook.NewRedisDeadLetterQueue(pin, "webhook-dlq")
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(receiver.Certificate())
	dispatcher, err := webhook.NewDispatcherWithSSRF("integration-test", entitySecrets, dlq, 2*time.Second, webhook.SSRFOptions{
		Resolver: func(context.Context, string) ([]net.IP, error) {
			return []net.IP{net.ParseIP("93.184.216.34")}, nil
		},
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			_, port, splitErr := net.SplitHostPort(addr)
			if splitErr != nil {
				return nil, splitErr
			}
			return (&net.Dialer{Timeout: 2 * time.Second}).DialContext(ctx, network, net.JoinHostPort("127.0.0.1", port))
		},
		RootCAs: pool,
	})
	if err != nil {
		t.Fatal(err)
	}

	logs, ledger, err := telemetryapi.NewRedisReadModel(pin)
	if err != nil {
		t.Fatal(err)
	}
	tickets, err := telemetryapi.NewRedisTicketStore(pin, "telemetry-ws", clock)
	if err != nil {
		t.Fatal(err)
	}
	telSvc, err := telemetryapi.NewService(telemetryapi.Config{
		PageLimit:              20,
		TicketTTL:              time.Minute,
		TicketTenant:           "telemetry-ws",
		StreamPollInterval:     100 * time.Millisecond,
		MutationIdempotencyTTL: time.Hour,
		MaxBodyBytes:           1 << 20,
	}, telemetryapi.Dependencies{
		Entities:    entities,
		Logs:        logs,
		Ledger:      ledger,
		Tickets:     tickets,
		Idempotency: idem,
		Replayer:    dispatcher,
		Clock:       clock,
	})
	if err != nil {
		t.Fatal(err)
	}
	authenticator := auth.AuthenticatorFunc(func(_ context.Context, _ *http.Request, token string) (*auth.Principal, error) {
		switch token {
		case "approve-token":
			return &auth.Principal{Subject: "ops-approver", Scopes: []string{"control:read", "control:write", "control:approve"}}, nil
		case "write-only-token":
			return &auth.Principal{Subject: "ops-writer", Scopes: []string{"control:read", "control:write"}}, nil
		default:
			return nil, errors.New("unauthorized")
		}
	})
	telHandler, err := telemetryapi.NewHandler(telSvc, authenticator, telemetry.Config{}, controlhttp.ScopePolicy{
		Read:    []string{"control:read"},
		Write:   []string{"control:write"},
		Approve: []string{"control:approve"},
	})
	if err != nil {
		t.Fatal(err)
	}

	return &webhookTestEnv{
		rdb:        rdb,
		pin:        pin,
		entities:   entities,
		leases:     leases,
		outbox:     outbox,
		dlq:        dlq,
		control:    ctrl,
		telemetryH: telHandler,
		dispatcher: dispatcher,
		ids:        ids,
		shardCount: shardCount,
		secretDir:  secretDir,
		envSecret:  envSecret,
		fileSecret: fileSecret,
	}
}

func (e *webhookTestEnv) newWorker(t *testing.T, holderID string, pollInterval, leaseTTL time.Duration) *webhook.OutboxWorker {
	t.Helper()
	w, err := webhook.NewOutboxWorker(webhook.OutboxWorkerConfig{
		ShardCount:     e.shardCount,
		BatchSize:      50,
		ScanPageLimit:  50,
		PollInterval:   pollInterval,
		LeaseKey:       "worker:webhook:outbox",
		LeaseTTL:       leaseTTL,
		HolderID:       holderID,
		ReleaseTimeout: time.Second,
	}, webhook.OutboxWorkerDeps{
		Outbox:       e.outbox,
		Destinations: e.entities,
		Leases:       e.leases,
		Deliverer:    e.dispatcher,
		Clock:        realClock{},
	})
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func (e *webhookTestEnv) assertOutboxEmpty(t *testing.T) {
	t.Helper()
	for shard := int64(0); shard < int64(e.shardCount); shard++ {
		pending, err := e.outbox.Pending(t.Context(), shard, "", 100)
		if err != nil {
			t.Fatalf("Pending shard %d: %v", shard, err)
		}
		if len(pending) != 0 {
			t.Fatalf("shard %d still has %d pending events: %+v", shard, len(pending), pending)
		}
	}
}

func TestOutboxWorkerDeliveryDLQReplayAndBindingEnforcement(t *testing.T) {
	var statusCode atomic.Int32
	statusCode.Store(http.StatusNoContent)

	var mu sync.Mutex
	var received []capturedDelivery
	receiver := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		code := int(statusCode.Load())
		mu.Lock()
		received = append(received, capturedDelivery{
			Path:      r.URL.Path,
			WebhookID: r.Header.Get("webhook-id"),
			Timestamp: r.Header.Get("webhook-timestamp"),
			Signature: r.Header.Get("webhook-signature"),
			UserAgent: r.Header.Get("User-Agent"),
			Body:      body,
			Status:    code,
		})
		mu.Unlock()
		w.WriteHeader(code)
	}))
	t.Cleanup(receiver.Close)

	env := setupWebhookValkeyEnv(t, receiver)
	ctx := t.Context()

	// 1. Create env-backed and file-backed SecretRefs with "webhook:sign", plus one unauthorized SecretRef.
	envRef, _, err := env.control.CreateSecretRef(ctx, controlsvc.MutateOptions{IdempotencyKey: "sec-env"}, domain.SecretRef{
		Provider:        domain.SecretEnv,
		ExternalURI:     "CHEF_INT_WEBHOOK_ENV_SECRET",
		RotationVersion: 1,
		AllowedBindings: []string{"webhook:sign"},
	})
	if err != nil {
		t.Fatalf("CreateSecretRef env: %v", err)
	}
	fileRef, _, err := env.control.CreateSecretRef(ctx, controlsvc.MutateOptions{IdempotencyKey: "sec-file"}, domain.SecretRef{
		Provider:        domain.SecretFile,
		ExternalURI:     "webhook.key",
		RotationVersion: 1,
		AllowedBindings: []string{"webhook:sign"},
	})
	if err != nil {
		t.Fatalf("CreateSecretRef file: %v", err)
	}
	deniedRef, _, err := env.control.CreateSecretRef(ctx, controlsvc.MutateOptions{IdempotencyKey: "sec-denied"}, domain.SecretRef{
		Provider:        domain.SecretEnv,
		ExternalURI:     "CHEF_INT_WEBHOOK_ENV_SECRET",
		RotationVersion: 1,
		AllowedBindings: []string{"source:ingress"},
	})
	if err != nil {
		t.Fatalf("CreateSecretRef denied: %v", err)
	}

	// 2. Register two active WebhookDestinations for fan-out and one unauthorized destination.
	subA, _, err := env.control.CreateWebhookDestination(ctx, controlsvc.MutateOptions{IdempotencyKey: "sub-a"}, domain.WebhookDestination{
		Endpoint:   receiver.URL + "/sub-a",
		SecretRefs: []string{envRef.ID, fileRef.ID},
		EventTypes: []string{"pool.created", "attempt.completed"},
	})
	if err != nil {
		t.Fatalf("CreateWebhookDestination subA: %v", err)
	}
	subB, _, err := env.control.CreateWebhookDestination(ctx, controlsvc.MutateOptions{IdempotencyKey: "sub-b"}, domain.WebhookDestination{
		Endpoint:   receiver.URL + "/sub-b",
		SecretRefs: []string{fileRef.ID},
		EventTypes: []string{"attempt.completed"},
	})
	if err != nil {
		t.Fatalf("CreateWebhookDestination subB: %v", err)
	}
	if _, _, err := env.control.CreateWebhookDestination(ctx, controlsvc.MutateOptions{IdempotencyKey: "sub-denied"}, domain.WebhookDestination{
		Endpoint:   receiver.URL + "/sub-denied",
		SecretRefs: []string{deniedRef.ID},
		EventTypes: []string{"denied.event"},
	}); err != nil {
		t.Fatalf("CreateWebhookDestination subDenied: %v", err)
	}

	// Drain initial setup events (unsubscribed secret-ref/webhook-destination created events).
	worker := env.newWorker(t, "chef-server:primary", 50*time.Millisecond, 5*time.Second)
	if err := worker.DrainOnce(ctx); err != nil {
		t.Fatalf("initial DrainOnce: %v", err)
	}
	env.assertOutboxEmpty(t)

	// 3. Trigger a Control Plane event (pool.created) and a Node Plane event (attempt.completed).
	if _, _, err := env.control.CreatePool(ctx, controlsvc.MutateOptions{IdempotencyKey: "pool-1"}, domain.Pool{
		Name: "webhook-test-pool", Tiers: []domain.PoolTier{},
	}); err != nil {
		t.Fatalf("CreatePool: %v", err)
	}
	nodeEvtID, err := env.ids.New()
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	if err := env.outbox.Append(ctx, domain.Event{
		Envelope: domain.Envelope{ID: "evt_" + nodeEvtID.String(), SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Type:     "attempt.completed",
		Shard:    1,
		Data:     map[string]any{"attempt_id": "att_01ARZ3NDEKTSV4RRFFQ69G5FAV", "state": "succeeded"},
	}); err != nil {
		t.Fatalf("append node event: %v", err)
	}

	if err := worker.DrainOnce(ctx); err != nil {
		t.Fatalf("DrainOnce subscribed events: %v", err)
	}
	env.assertOutboxEmpty(t)

	// Verify Standard Webhooks v1 dual-signing headers and payloads.
	envVerifier, err := webhook.NewSigner([]string{env.envSecret})
	if err != nil {
		t.Fatal(err)
	}
	fileVerifier, err := webhook.NewSigner([]string{env.fileSecret})
	if err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	got := append([]capturedDelivery(nil), received...)
	received = nil
	mu.Unlock()
	if len(got) != 3 {
		t.Fatalf("got %d deliveries; want 3 (1 pool.created -> subA, 2 attempt.completed -> subA+subB)", len(got))
	}
	for _, d := range got {
		if !strings.HasPrefix(d.UserAgent, "chefgroep-exec-webhook/") {
			t.Fatalf("unexpected User-Agent %q", d.UserAgent)
		}
		h := http.Header{}
		h.Set("webhook-id", d.WebhookID)
		h.Set("webhook-timestamp", d.Timestamp)
		h.Set("webhook-signature", d.Signature)
		if err := fileVerifier.Verify(d.Body, h, time.Now().UTC()); err != nil {
			t.Fatalf("file-backed signature verification failed for %s: %v", d.Path, err)
		}
		if d.Path == "/sub-a" {
			if err := envVerifier.Verify(d.Body, h, time.Now().UTC()); err != nil {
				t.Fatalf("env-backed dual signature verification failed for /sub-a: %v", err)
			}
		}
		var ev domain.Event
		if err := json.Unmarshal(d.Body, &ev); err != nil || ev.ID == "" {
			t.Fatalf("invalid event JSON payload: %s err=%v", d.Body, err)
		}
	}

	// 4. Denied allowed_bindings must fail closed without signing or sending.
	deniedEvtID, err := env.ids.New()
	if err != nil {
		t.Fatal(err)
	}
	if err := env.outbox.Append(ctx, domain.Event{
		Envelope: domain.Envelope{ID: "evt_" + deniedEvtID.String(), SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Type:     "denied.event",
		Shard:    2,
		Data:     map[string]any{"test": true},
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.DrainOnce(ctx); err != nil {
		t.Fatalf("DrainOnce denied event: %v", err)
	}
	env.assertOutboxEmpty(t)
	mu.Lock()
	deniedHits := len(received)
	mu.Unlock()
	if deniedHits != 0 {
		t.Fatalf("unauthorized SecretRef binding sent %d requests; want 0", deniedHits)
	}

	// 5. Downstream 503 -> isolated subscription-scoped DLQ entries without plaintext secrets, then authorized replay.
	statusCode.Store(http.StatusServiceUnavailable)
	outageEvtULID, err := env.ids.New()
	if err != nil {
		t.Fatal(err)
	}
	outageEvtID := "evt_" + outageEvtULID.String()
	if err := env.outbox.Append(ctx, domain.Event{
		Envelope: domain.Envelope{ID: outageEvtID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Type:     "attempt.completed",
		Shard:    3,
		Data:     map[string]any{"outage": true},
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.DrainOnce(ctx); err != nil {
		t.Fatalf("DrainOnce 503 outage: %v", err)
	}
	env.assertOutboxEmpty(t)

	// Confirm both subA and subB have distinct DLQ entries and Valkey stores zero plaintext secret material.
	dlqItems, err := env.dlq.List(ctx)
	if err != nil || len(dlqItems) != 2 {
		t.Fatalf("dlq items = %d err=%v; want 2", len(dlqItems), err)
	}
	rawDLQ, err := env.rdb.HGetAll(ctx, "{tenant:webhook-dlq}:deadletters").Result()
	if err != nil || len(rawDLQ) != 2 {
		t.Fatalf("raw Valkey DLQ hash = %d err=%v", len(rawDLQ), err)
	}
	for k, v := range rawDLQ {
		if strings.Contains(v, env.envSecret) || strings.Contains(v, env.fileSecret) {
			t.Fatalf("Valkey DLQ entry %q leaked plaintext secret material", k)
		}
	}

	// Unauthorized caller (write scope without approve scope) must receive 403.
	replayBody := []byte(`{"event_id":"` + outageEvtID + `"}`)
	unauthReq := httptest.NewRequest(http.MethodPost, "/v1/telemetry/dlq/"+subA.ID+"/replay", bytes.NewReader(replayBody))
	unauthReq.Header.Set("Authorization", "Bearer write-only-token")
	unauthReq.Header.Set("Content-Type", "application/json")
	unauthReq.Header.Set("Idempotency-Key", "replay-unauth-1")
	unauthRes := httptest.NewRecorder()
	env.telemetryH.ServeHTTP(unauthRes, unauthReq)
	if unauthRes.Code != http.StatusForbidden {
		t.Fatalf("unauthorized replay status = %d; want 403", unauthRes.Code)
	}

	// Downstream recovers -> authorized replay for subA returns 202, redelivers, and removes only subA's DLQ entry.
	mu.Lock()
	received = nil
	mu.Unlock()
	statusCode.Store(http.StatusNoContent)

	replayReq := httptest.NewRequest(http.MethodPost, "/v1/telemetry/dlq/"+subA.ID+"/replay", bytes.NewReader(replayBody))
	replayReq.Header.Set("Authorization", "Bearer approve-token")
	replayReq.Header.Set("Content-Type", "application/json")
	replayReq.Header.Set("Idempotency-Key", "replay-sub-a-1")
	replayRes := httptest.NewRecorder()
	env.telemetryH.ServeHTTP(replayRes, replayReq)
	if replayRes.Code != http.StatusAccepted {
		t.Fatalf("authorized replay status = %d body=%s; want 202", replayRes.Code, replayRes.Body.String())
	}
	mu.Lock()
	replayed := append([]capturedDelivery(nil), received...)
	mu.Unlock()
	if len(replayed) != 1 || replayed[0].Path != "/sub-a" || replayed[0].WebhookID != webhook.DeliveryID(subA.ID, outageEvtID) {
		t.Fatalf("unexpected replayed deliveries: %+v", replayed)
	}
	if _, err := env.dlq.Get(ctx, webhook.DeliveryID(subA.ID, outageEvtID)); err == nil {
		t.Fatal("subA DLQ entry was not deleted after 2xx replay")
	}
	if _, err := env.dlq.Get(ctx, webhook.DeliveryID(subB.ID, outageEvtID)); err != nil {
		t.Fatalf("subB DLQ entry should remain until replayed: %v", err)
	}
}

func TestConcurrentOutboxWorkersExclusiveLeaseNoDoubleDelivery(t *testing.T) {
	var mu sync.Mutex
	counts := map[string]int{}
	receiver := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		counts[r.Header.Get("webhook-id")]++
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(receiver.Close)

	env := setupWebhookValkeyEnv(t, receiver)
	ctx := t.Context()

	secRef, _, err := env.control.CreateSecretRef(ctx, controlsvc.MutateOptions{IdempotencyKey: "ha-sec"}, domain.SecretRef{
		Provider:        domain.SecretEnv,
		ExternalURI:     "CHEF_INT_WEBHOOK_ENV_SECRET",
		RotationVersion: 1,
		AllowedBindings: []string{"webhook:sign"},
	})
	if err != nil {
		t.Fatal(err)
	}
	sub, _, err := env.control.CreateWebhookDestination(ctx, controlsvc.MutateOptions{IdempotencyKey: "ha-sub"}, domain.WebhookDestination{
		Endpoint:   receiver.URL + "/ha",
		SecretRefs: []string{secRef.ID},
		EventTypes: []string{"job.queued"},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Start two concurrent workers against the same real Valkey instance.
	w1 := env.newWorker(t, "chef-server:replica-1", 25*time.Millisecond, 2*time.Second)
	w2 := env.newWorker(t, "chef-server:replica-2", 25*time.Millisecond, 2*time.Second)

	ctx1, cancel1 := context.WithCancel(ctx)
	ctx2, cancel2 := context.WithCancel(ctx)
	defer cancel2()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); w1.Run(ctx1) }()
	go func() { defer wg.Done(); w2.Run(ctx2) }()

	// Enqueue a batch of events across all shards.
	now := time.Now().UTC()
	wantIDs := make([]string, 0, 8)
	for i := 0; i < 8; i++ {
		u, err := env.ids.New()
		if err != nil {
			t.Fatal(err)
		}
		evID := "evt_" + u.String()
		wantIDs = append(wantIDs, webhook.DeliveryID(sub.ID, evID))
		if err := env.outbox.Append(ctx, domain.Event{
			Envelope: domain.Envelope{ID: evID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
			Type:     "job.queued",
			Shard:    int64(i % env.shardCount),
			Data:     map[string]any{"batch": i},
		}); err != nil {
			t.Fatal(err)
		}
	}

	deadline := time.Now().Add(5 * time.Second)
	for {
		mu.Lock()
		delivered := len(counts)
		mu.Unlock()
		if delivered == len(wantIDs) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for batch delivery: got %d/%d", delivered, len(wantIDs))
		}
		time.Sleep(25 * time.Millisecond)
	}
	// Give standby ticks a brief window to prove no duplicate deliveries happen.
	time.Sleep(100 * time.Millisecond)
	mu.Lock()
	for _, id := range wantIDs {
		if counts[id] != 1 {
			mu.Unlock()
			t.Fatalf("delivery %s count = %d; want 1 (no double delivery)", id, counts[id])
		}
	}
	mu.Unlock()

	// Stop replica 1; replica 2 must take over and deliver a new event.
	cancel1()
	failoverU, err := env.ids.New()
	if err != nil {
		t.Fatal(err)
	}
	failoverID := "evt_" + failoverU.String()
	failoverDelID := webhook.DeliveryID(sub.ID, failoverID)
	if err := env.outbox.Append(ctx, domain.Event{
		Envelope: domain.Envelope{ID: failoverID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC()},
		Type:     "job.queued",
		Shard:    0,
		Data:     map[string]any{"failover": true},
	}); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(5 * time.Second)
	for {
		mu.Lock()
		n := counts[failoverDelID]
		mu.Unlock()
		if n == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("standby replica did not take over after leader shutdown (count=%d)", n)
		}
		time.Sleep(25 * time.Millisecond)
	}
	cancel2()
	wg.Wait()
	env.assertOutboxEmpty(t)
}
