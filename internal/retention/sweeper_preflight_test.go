package retention

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redistest"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

type countingSlotProvider struct {
	redisstore.SlotClientProvider
	runCalls     atomic.Int64
	waitAOFCalle atomic.Int64
	hmgetCalls   atomic.Int64
}

func (p *countingSlotProvider) Run(ctx context.Context, script *redisstore.Script, keys []string, args []any, pin redisstore.Pin) (any, error) {
	p.runCalls.Add(1)
	if pin.Required() {
		p.waitAOFCalle.Add(1)
	}
	return p.SlotClientProvider.Run(ctx, script, keys, args, pin)
}

func (p *countingSlotProvider) Cmdable(ctx context.Context, key string) (redis.Cmdable, error) {
	c, err := p.SlotClientProvider.Cmdable(ctx, key)
	if err != nil {
		return nil, err
	}
	if strings.HasPrefix(key, "{tenant:ctl-event}") {
		return &eventHMGetCountingCmdable{Cmdable: c, hmgetCalls: &p.hmgetCalls}, nil
	}
	return c, nil
}

type eventHMGetCountingCmdable struct {
	redis.Cmdable
	hmgetCalls *atomic.Int64
}

func (c *eventHMGetCountingCmdable) HMGet(ctx context.Context, key string, fields ...string) *redis.SliceCmd {
	c.hmgetCalls.Add(1)
	return c.Cmdable.HMGet(ctx, key, fields...)
}

func (c *eventHMGetCountingCmdable) Pipeline() redis.Pipeliner {
	return &eventHMGetCountingPipeliner{Pipeliner: c.Cmdable.Pipeline(), hmgetCalls: c.hmgetCalls}
}

type eventHMGetCountingPipeliner struct {
	redis.Pipeliner
	hmgetCalls *atomic.Int64
}

func (p *eventHMGetCountingPipeliner) HMGet(ctx context.Context, key string, fields ...string) *redis.SliceCmd {
	p.hmgetCalls.Add(1)
	return p.Pipeliner.HMGet(ctx, key, fields...)
}

func newSteadyStateRetentionEnv(tb testing.TB) (*redistest.Server, *countingSlotProvider, *redisstore.EntityStore, *Sweeper) {
	tb.Helper()
	specs := make([]redistest.ScriptSpec, 0, len(redisstore.Scripts)+len(redisstore.ControlScripts))
	for _, s := range redisstore.Scripts {
		specs = append(specs, redistest.ScriptSpec{Name: s.Name, SHA: s.SHA})
	}
	for _, s := range redisstore.ControlScripts {
		specs = append(specs, redistest.ScriptSpec{Name: s.Name, SHA: s.SHA})
	}
	fake := redistest.NewServer(tb, specs...)
	client := redis.NewClient(&redis.Options{Addr: fake.Addr, PoolSize: 16})
	tb.Cleanup(func() { _ = client.Close() })

	pin := redisstore.NewStandalonePin(client)
	writePin := redisstore.Pin{Local: 1, Timeout: time.Second}
	clk := fixedClock{now: time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)}
	counted := &countingSlotProvider{SlotClientProvider: pin}
	entities, err := redisstore.NewEntityStore(counted, clk, writePin)
	if err != nil {
		tb.Fatalf("NewEntityStore: %v", err)
	}
	cfg := WorkerConfig{
		Interval:  30 * time.Second,
		BatchSize: 100,
		Events: redisstore.EventRetentionConfig{
			MaxAge:     time.Hour,
			MaxEntries: 1000,
		},
		DecisionTrace: redisstore.DecisionTraceRetentionConfig{
			MaxAge:       time.Hour,
			MaxEntries:   50000,
			MinRetention: 5 * time.Minute,
		},
		WebhookDLQ: webhook.DLQRetentionConfig{
			MaxAge:     time.Hour,
			MaxEntries: 1000,
		},
	}
	sweeper := NewSweeper(entities, counted, writePin, cfg, observability.NewRetentionMetrics(), clk)
	return fake, counted, entities, sweeper
}

func TestSweeperRunPassSteadyStateZeroWaitAOFAndZeroEventPayloadReads(t *testing.T) {
	ctx := context.Background()
	_, counted, entities, sweeper := newSteadyStateRetentionEnv(t)

	for i := range 100 {
		destID := fmt.Sprintf("whd_%026d", i+1)
		raw, _ := json.Marshal(map[string]any{"id": destID, "url": "https://example.invalid/hook"})
		if err := entities.Create(ctx, domain.KindWebhookDestination, raw); err != nil {
			t.Fatalf("Create(dest %d): %v", i, err)
		}
		evID := fmt.Sprintf("evt_%026d", i+1)
		evRaw, _ := json.Marshal(map[string]any{"id": evID, "type": "job.started", "data": map[string]any{"job_id": "job_1"}})
		if err := entities.Create(ctx, domain.KindEvent, evRaw); err != nil {
			t.Fatalf("Create(event %d): %v", i, err)
		}
		trcID := domain.DeterministicEntityID(domain.KindDecisionTrace, "dispatch", "trace", fmt.Sprintf("job_%d", i+1))
		trcRaw, _ := json.Marshal(map[string]any{"id": trcID, "job_id": fmt.Sprintf("job_%d", i+1)})
		if err := entities.Create(ctx, domain.KindDecisionTrace, trcRaw); err != nil {
			t.Fatalf("Create(trace %d): %v", i, err)
		}
	}
	if _, err := entities.BackfillDecisionTraceCreatedIndex(ctx, 100); err != nil {
		t.Fatalf("BackfillDecisionTraceCreatedIndex: %v", err)
	}

	counted.runCalls.Store(0)
	counted.waitAOFCalle.Store(0)
	counted.hmgetCalls.Store(0)

	sweeper.RunPass(ctx)

	if got := counted.waitAOFCalle.Load(); got != 0 {
		t.Fatalf("steady-state WAITAOF calls = %d, want 0", got)
	}
	if got := counted.runCalls.Load(); got != 0 {
		t.Fatalf("steady-state Lua Run calls = %d, want 0", got)
	}
	if got := counted.hmgetCalls.Load(); got != 0 {
		t.Fatalf("steady-state LoadEventsBatch HMGET calls = %d, want 0", got)
	}
}

func TestSweeperDLQRetryOverflowHoldsCursorUntilCapacityOpens(t *testing.T) {
	failAll := true
	reaper := &dlqWorkerTestReaper{
		scanFn: func(cursor string) ([]json.RawMessage, string, error) {
			if cursor == "page1" {
				return []json.RawMessage{
					json.RawMessage(`{"id":"sub_s1"}`),
					json.RawMessage(`{"id":"sub_s2"}`),
				}, "page2", nil
			}
			return nil, "", nil
		},
	}
	slots := &dlqWorkerTestSlots{
		runFn: func(_ context.Context, _ *redisstore.Script, keys []string, _ []any, _ redisstore.Pin) (any, error) {
			if failAll {
				return nil, context.DeadlineExceeded
			}
			if len(keys) > 0 && keys[0] == "{dlq:sub_s1}" {
				return nil, context.DeadlineExceeded
			}
			return int64(1), nil
		},
	}
	state := &Sweeper{
		reaper:   reaper,
		slots:    slots,
		writePin: redisstore.Pin{Local: 1, Timeout: time.Second},
		cfg: WorkerConfig{
			BatchSize:  2,
			WebhookDLQ: webhook.DLQRetentionConfig{MaxAge: time.Hour, MaxEntries: 10},
		},
		metrics:     observability.NewRetentionMetrics(),
		dlqCursor:   "page1",
		dlqRetryIDs: []string{"sub_r1", "sub_r2"},
	}

	// Pass 1: r1 and r2 fill BatchSize=2; scanned s1/s2 also fail and overflow nextRetry.
	// Cursor must stay on "page1" so s1/s2 are not silently dropped.
	if _, hadErr := state.runWebhookDLQPass(context.Background(), state.fenceGuard); !hadErr {
		t.Fatal("expected hadErr=true on overflow pass")
	}
	if state.dlqCursor != "page1" {
		t.Fatalf("dlqCursor = %q, want %q when retry queue overflows BatchSize", state.dlqCursor, "page1")
	}
	if len(state.dlqRetryIDs) != 2 || state.dlqRetryIDs[0] != "sub_r1" || state.dlqRetryIDs[1] != "sub_r2" {
		t.Fatalf("dlqRetryIDs = %v, want [sub_r1 sub_r2]", state.dlqRetryIDs)
	}

	// Pass 2: r1/r2 recover and only s1 fails -> s1 fits in nextRetry and cursor advances to "page2".
	failAll = false
	if _, hadErr := state.runWebhookDLQPass(context.Background(), state.fenceGuard); !hadErr {
		t.Fatal("expected hadErr=true when sub_s1 fails")
	}
	if state.dlqCursor != "page2" {
		t.Fatalf("dlqCursor = %q, want %q once retry capacity opens", state.dlqCursor, "page2")
	}
	if len(state.dlqRetryIDs) != 1 || state.dlqRetryIDs[0] != "sub_s1" {
		t.Fatalf("dlqRetryIDs = %v, want [sub_s1]", state.dlqRetryIDs)
	}
}

func TestSweeperDLQCancellationPreservedRetryCappedAtBatchSize(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	reaper := &dlqWorkerTestReaper{}
	slots := &dlqWorkerTestSlots{
		runFn: func(_ context.Context, _ *redisstore.Script, _ []string, _ []any, _ redisstore.Pin) (any, error) {
			cancel()
			return nil, context.DeadlineExceeded
		},
	}
	state := &Sweeper{
		reaper:   reaper,
		slots:    slots,
		writePin: redisstore.Pin{Local: 1, Timeout: time.Second},
		cfg: WorkerConfig{
			BatchSize:  2,
			WebhookDLQ: webhook.DLQRetentionConfig{MaxAge: time.Hour, MaxEntries: 10},
		},
		metrics:     observability.NewRetentionMetrics(),
		dlqRetryIDs: []string{"sub_r1", "sub_r2", "sub_r3"},
	}

	if _, hadErr := state.runWebhookDLQPass(ctx, state.fenceGuard); hadErr {
		t.Fatal("expected hadErr=false on graceful cancellation")
	}
	if len(state.dlqRetryIDs) != 2 || state.dlqRetryIDs[0] != "sub_r1" || state.dlqRetryIDs[1] != "sub_r2" {
		t.Fatalf("dlqRetryIDs = %v, want [sub_r1 sub_r2] capped at BatchSize=2", state.dlqRetryIDs)
	}
}

func BenchmarkSweeperSteadyStateRunPass(b *testing.B) {
	ctx := context.Background()
	_, counted, entities, sweeper := newSteadyStateRetentionEnv(b)

	for i := range 100 {
		destID := fmt.Sprintf("whd_%026d", i+1)
		raw, _ := json.Marshal(map[string]any{"id": destID, "url": "https://example.invalid/hook"})
		if err := entities.Create(ctx, domain.KindWebhookDestination, raw); err != nil {
			b.Fatalf("Create(dest %d): %v", i, err)
		}
		evID := fmt.Sprintf("evt_%026d", i+1)
		evRaw, _ := json.Marshal(map[string]any{"id": evID, "type": "job.started"})
		if err := entities.Create(ctx, domain.KindEvent, evRaw); err != nil {
			b.Fatalf("Create(event %d): %v", i, err)
		}
		trcID := domain.DeterministicEntityID(domain.KindDecisionTrace, "dispatch", "trace", fmt.Sprintf("job_%d", i+1))
		trcRaw, _ := json.Marshal(map[string]any{"id": trcID, "job_id": fmt.Sprintf("job_%d", i+1)})
		if err := entities.Create(ctx, domain.KindDecisionTrace, trcRaw); err != nil {
			b.Fatalf("Create(trace %d): %v", i, err)
		}
	}
	if _, err := entities.BackfillDecisionTraceCreatedIndex(ctx, 100); err != nil {
		b.Fatalf("BackfillDecisionTraceCreatedIndex: %v", err)
	}

	counted.waitAOFCalle.Store(0)
	counted.hmgetCalls.Store(0)
	b.ResetTimer()
	for b.Loop() {
		sweeper.RunPass(ctx)
	}
	b.StopTimer()
	if counted.waitAOFCalle.Load() != 0 || counted.hmgetCalls.Load() != 0 {
		b.Fatalf("unexpected steady-state mutations: waitAOF=%d hmget=%d", counted.waitAOFCalle.Load(), counted.hmgetCalls.Load())
	}
}
