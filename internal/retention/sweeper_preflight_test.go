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
