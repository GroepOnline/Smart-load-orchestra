package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type preflightSpySlotProvider struct {
	SlotClientProvider
	runCalls     atomic.Int64
	lastScript   string
	lastKeysLen  int
	hmgetCalls   atomic.Int64
	hmgetKeyList []string
}

func (p *preflightSpySlotProvider) Run(ctx context.Context, script *Script, keys []string, args []any, pin Pin) (any, error) {
	p.runCalls.Add(1)
	if script != nil {
		p.lastScript = script.Name
	}
	p.lastKeysLen = len(keys)
	return p.SlotClientProvider.Run(ctx, script, keys, args, pin)
}

func (p *preflightSpySlotProvider) Cmdable(ctx context.Context, key string) (redis.Cmdable, error) {
	c, err := p.SlotClientProvider.Cmdable(ctx, key)
	if err != nil {
		return nil, err
	}
	return &preflightSpyCmdable{Cmdable: c, spy: p}, nil
}

type preflightSpyCmdable struct {
	redis.Cmdable
	spy *preflightSpySlotProvider
}

func (c *preflightSpyCmdable) Pipeline() redis.Pipeliner {
	return &preflightSpyPipeliner{Pipeliner: c.Cmdable.Pipeline(), spy: c.spy}
}

type preflightSpyPipeliner struct {
	redis.Pipeliner
	spy *preflightSpySlotProvider
}

func (p *preflightSpyPipeliner) HMGet(ctx context.Context, key string, fields ...string) *redis.SliceCmd {
	p.spy.hmgetCalls.Add(1)
	p.spy.hmgetKeyList = append(p.spy.hmgetKeyList, key)
	return p.Pipeliner.HMGet(ctx, key, fields...)
}

func TestReapEventsPreflightZeroMutationsAndSubsetLoading(t *testing.T) {
	ctx := context.Background()
	env := newControlTestEnv(t, 1)
	spy := &preflightSpySlotProvider{SlotClientProvider: env.pin}
	store, err := NewEntityStore(spy, env.clock, Pin{Local: 1, Timeout: time.Second})
	if err != nil {
		t.Fatalf("NewEntityStore: %v", err)
	}

	const totalEvents = 20
	const expiredCount = 5
	for i := range totalEvents {
		if i == expiredCount {
			env.clock.Advance(30 * time.Minute)
		}
		id := fmt.Sprintf("evt_%026d", i+1)
		raw, _ := json.Marshal(map[string]any{"id": id, "type": "job.started", "data": map[string]any{"job_id": "job_subset"}})
		if err := store.Create(ctx, domain.KindEvent, raw); err != nil {
			t.Fatalf("Create(%s): %v", id, err)
		}
	}

	// Steady-state: all 20 events are within MaxAge=1h and MaxEntries=100.
	spy.runCalls.Store(0)
	spy.hmgetCalls.Store(0)
	spy.hmgetKeyList = nil
	res, err := store.ReapEvents(ctx, EventRetentionConfig{MaxAge: time.Hour, MaxEntries: 100}, 100)
	if err != nil {
		t.Fatalf("ReapEvents(steady): %v", err)
	}
	if res.Reaped != 0 {
		t.Fatalf("steady Reaped = %d, want 0", res.Reaped)
	}
	if spy.runCalls.Load() != 0 || spy.hmgetCalls.Load() != 0 {
		t.Fatalf("steady calls: run=%d hmget=%d, want 0, 0", spy.runCalls.Load(), spy.hmgetCalls.Load())
	}

	// Advance +35m (now at +65m): first 5 events are 65m old (>1h), remaining 15 are 35m old (<1h).
	env.clock.Advance(35 * time.Minute)
	res, err = store.ReapEvents(ctx, EventRetentionConfig{MaxAge: time.Hour, MaxEntries: 100}, 100)
	if err != nil {
		t.Fatalf("ReapEvents(subset): %v", err)
	}
	if res.Reaped != expiredCount {
		t.Fatalf("subset Reaped = %d, want %d", res.Reaped, expiredCount)
	}
	wantFloorID := fmt.Sprintf("evt_%026d", expiredCount)
	if res.FloorSeq != expiredCount || res.FloorID != wantFloorID {
		t.Fatalf("floor = (%d, %q), want (%d, %q)", res.FloorSeq, res.FloorID, expiredCount, wantFloorID)
	}
	if spy.runCalls.Load() != 1 || spy.lastScript != ControlEventReap.Name {
		t.Fatalf("runCalls=%d lastScript=%q, want 1 and %q", spy.runCalls.Load(), spy.lastScript, ControlEventReap.Name)
	}
	if spy.hmgetCalls.Load() != expiredCount {
		t.Fatalf("LoadEventsBatch HMGET calls = %d, want %d (only qualifying subset)", spy.hmgetCalls.Load(), expiredCount)
	}
	if wantKeys := 3 + expiredCount*4; spy.lastKeysLen != wantKeys {
		t.Fatalf("ControlEventReap keys len = %d, want %d", spy.lastKeysLen, wantKeys)
	}
}

func TestReapDecisionTracesIndexed50kEvicts50ExpiredInOnePass(t *testing.T) {
	ctx := context.Background()
	env := newControlTestEnv(t, 1)

	idxKey, err := EntityIndexKey(domain.KindDecisionTrace)
	if err != nil {
		t.Fatalf("EntityIndexKey: %v", err)
	}
	createdKey := DecisionTraceCreatedIndexKey()
	idxZ := env.fake.ZSet(idxKey)
	createdZ := env.fake.ZSet(createdKey)

	const totalTraces = 50_000
	const expiredTraces = 50
	nowMs := env.clock.Now().UnixMilli()
	expiredMs := nowMs - int64((2 * time.Hour).Milliseconds())
	freshMs := nowMs - int64((10 * time.Minute).Milliseconds())

	expiredIDs := make([]string, 0, expiredTraces)
	for i := range totalTraces {
		id := domain.DeterministicEntityID(domain.KindDecisionTrace, "dispatch", "trace", fmt.Sprintf("job_%d", i))
		entKey, _ := EntitySlotKey(domain.KindDecisionTrace, id)
		ts := freshMs
		if i < expiredTraces {
			ts = expiredMs + int64(i)
			expiredIDs = append(expiredIDs, id)
		}
		env.fake.Hash(entKey)["created_ms"] = strconv.FormatInt(ts, 10)
		idxZ[id] = 0
		createdZ[id] = ts
	}
	// Mark creation-time backfill complete.
	env.fake.Hash(DecisionTraceCreatedIndexBackfillCompleteKey())["__str__"] = "1"

	reaped, nextCursor, err := env.entities.ReapDecisionTraces(ctx, DecisionTraceRetentionConfig{
		MaxAge:       time.Hour,
		MaxEntries:   50_000,
		MinRetention: 5 * time.Minute,
	}, "", 100)
	if err != nil {
		t.Fatalf("ReapDecisionTraces(50k): %v", err)
	}
	if reaped != expiredTraces || nextCursor != "" {
		t.Fatalf("ReapDecisionTraces(50k) = (%d, %q), want (%d, \"\")", reaped, nextCursor, expiredTraces)
	}
	for _, id := range expiredIDs {
		if _, exists := idxZ[id]; exists {
			t.Fatalf("expired trace %s still in :idx", id)
		}
		if _, exists := createdZ[id]; exists {
			t.Fatalf("expired trace %s still in :idx:created", id)
		}
	}
	if got := len(idxZ); got != totalTraces-expiredTraces {
		t.Fatalf("remaining traces in :idx = %d, want %d", got, totalTraces-expiredTraces)
	}
}

func TestReapDecisionTracesIndexedProtectsMinRetentionOverMaxEntries(t *testing.T) {
	ctx := context.Background()
	env := newControlTestEnv(t, 1)
	spy := &preflightSpySlotProvider{SlotClientProvider: env.pin}
	store, err := NewEntityStore(spy, env.clock, Pin{Local: 1, Timeout: time.Second})
	if err != nil {
		t.Fatalf("NewEntityStore: %v", err)
	}

	for i := range 10 {
		id := domain.DeterministicEntityID(domain.KindDecisionTrace, "dispatch", "trace", fmt.Sprintf("fresh_%d", i))
		raw, _ := json.Marshal(map[string]any{"id": id, "job_id": fmt.Sprintf("fresh_%d", i)})
		if err := store.Create(ctx, domain.KindDecisionTrace, raw); err != nil {
			t.Fatalf("Create(%s): %v", id, err)
		}
	}
	if _, err := store.BackfillDecisionTraceCreatedIndex(ctx, 10); err != nil {
		t.Fatalf("BackfillDecisionTraceCreatedIndex: %v", err)
	}

	env.clock.Advance(30 * time.Second)
	spy.runCalls.Store(0)
	reaped, _, err := store.ReapDecisionTraces(ctx, DecisionTraceRetentionConfig{
		MaxAge:       time.Hour,
		MaxEntries:   2,
		MinRetention: 5 * time.Minute,
	}, "", 100)
	if err != nil {
		t.Fatalf("ReapDecisionTraces: %v", err)
	}
	if reaped != 0 {
		t.Fatalf("reaped = %d, want 0 (all traces inside MinRetention)", reaped)
	}
	if spy.runCalls.Load() != 0 {
		t.Fatalf("ControlDecisionTraceReap calls = %d, want 0", spy.runCalls.Load())
	}
}

func TestBackfillDecisionTraceCreatedIndexIdempotentAndRemoveSync(t *testing.T) {
	ctx := context.Background()
	env := newControlTestEnv(t, 1)

	if _, err := env.entities.BackfillDecisionTraceCreatedIndex(ctx, 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("BackfillDecisionTraceCreatedIndex(0) err = %v, want ErrBadInput", err)
	}

	ids := []string{
		domain.DeterministicEntityID(domain.KindDecisionTrace, "dispatch", "trace", "bf_1"),
		domain.DeterministicEntityID(domain.KindDecisionTrace, "dispatch", "trace", "bf_2"),
		domain.DeterministicEntityID(domain.KindDecisionTrace, "dispatch", "trace", "bf_3"),
	}
	for i, id := range ids {
		if i > 0 {
			env.clock.Advance(time.Second)
		}
		raw, _ := json.Marshal(map[string]any{"id": id, "job_id": fmt.Sprintf("bf_%d", i+1)})
		if err := env.entities.Create(ctx, domain.KindDecisionTrace, raw); err != nil {
			t.Fatalf("Create(%s): %v", id, err)
		}
	}
	// Simulate pre-existing legacy traces by clearing :idx:created before backfill.
	delete(env.fake.ZSets, DecisionTraceCreatedIndexKey())

	report1, err := env.entities.BackfillDecisionTraceCreatedIndex(ctx, 2)
	if err != nil {
		t.Fatalf("BackfillDecisionTraceCreatedIndex(1): %v", err)
	}
	if report1.AlreadyCompleted || report1.ScannedTraces != 3 || report1.IndexedTraces != 3 {
		t.Fatalf("report1 = %+v, want Scanned=3 Indexed=3 AlreadyCompleted=false", report1)
	}
	completed, err := env.entities.DecisionTraceCreatedIndexBackfillCompleted(ctx)
	if err != nil || !completed {
		t.Fatalf("BackfillCompleted = (%v, %v), want (true, nil)", completed, err)
	}

	// Second run must be idempotent and report AlreadyCompleted=true.
	report2, err := env.entities.BackfillDecisionTraceCreatedIndex(ctx, 2)
	if err != nil {
		t.Fatalf("BackfillDecisionTraceCreatedIndex(2): %v", err)
	}
	if !report2.AlreadyCompleted || report2.ScannedTraces != 0 || report2.IndexedTraces != 0 {
		t.Fatalf("report2 = %+v, want AlreadyCompleted=true", report2)
	}

	// Remove must atomically delete from :idx:created as well.
	if err := env.entities.Remove(ctx, domain.KindDecisionTrace, ids[0], 1); err != nil {
		t.Fatalf("Remove(%s): %v", ids[0], err)
	}
	if _, exists := env.fake.ZSet(DecisionTraceCreatedIndexKey())[ids[0]]; exists {
		t.Fatalf("removed trace %s still present in :idx:created", ids[0])
	}

	// Malformed completion marker returns ErrBadInput.
	env.fake.Hash(DecisionTraceCreatedIndexBackfillCompleteKey())["__str__"] = "corrupt"
	if _, err := env.entities.DecisionTraceCreatedIndexBackfillCompleted(ctx); !errors.Is(err, ErrBadInput) {
		t.Fatalf("malformed marker err = %v, want ErrBadInput", err)
	}
}

func TestReapDecisionTracesFallbackProtectsMissingCreatedMSUnderMinRetention(t *testing.T) {
	ctx := context.Background()
	env := newControlTestEnv(t, 1)

	idxKey, err := EntityIndexKey(domain.KindDecisionTrace)
	if err != nil {
		t.Fatalf("EntityIndexKey: %v", err)
	}
	idxZ := env.fake.ZSet(idxKey)

	// 1. Existing trace hash missing created_ms (must be protected when MinRetention > 0).
	missingFieldID := "trc_00000000000000000000000001"
	missingFieldKey, _ := EntitySlotKey(domain.KindDecisionTrace, missingFieldID)
	env.fake.Hash(missingFieldKey)["payload"] = `{"id":"` + missingFieldID + `"}`
	idxZ[missingFieldID] = 0

	// 2. Orphan index entry with no entity hash (must still be cleaned up even under MinRetention > 0).
	orphanID := "trc_00000000000000000000000002"
	idxZ[orphanID] = 0

	// 3. Expired trace with valid created_ms outside MinRetention (must be reaped).
	expiredID := "trc_00000000000000000000000003"
	expiredKey, _ := EntitySlotKey(domain.KindDecisionTrace, expiredID)
	env.fake.Hash(expiredKey)["created_ms"] = strconv.FormatInt(env.clock.Now().Add(-2*time.Hour).UnixMilli(), 10)
	idxZ[expiredID] = 0

	reaped, _, err := env.entities.ReapDecisionTraces(ctx, DecisionTraceRetentionConfig{
		MaxAge:       time.Hour,
		MaxEntries:   1,
		MinRetention: 5 * time.Minute,
	}, "", 10)
	if err != nil {
		t.Fatalf("ReapDecisionTraces(minRet>0): %v", err)
	}
	if reaped != 2 {
		t.Fatalf("reaped = %d, want 2 (orphan + expired)", reaped)
	}
	if _, exists := idxZ[missingFieldID]; !exists {
		t.Fatalf("existing trace missing created_ms was unexpectedly removed from :idx under MinRetention")
	}
	if _, exists := env.fake.DB[missingFieldKey]; !exists {
		t.Fatalf("existing trace hash missing created_ms was unexpectedly deleted under MinRetention")
	}
	if _, exists := idxZ[orphanID]; exists {
		t.Fatalf("orphan trace %s should have been cleaned up from :idx", orphanID)
	}
	if _, exists := idxZ[expiredID]; exists {
		t.Fatalf("expired trace %s should have been reaped", expiredID)
	}

	// With MinRetention disabled (0), the missing-created_ms entry becomes eligible.
	reaped, _, err = env.entities.ReapDecisionTraces(ctx, DecisionTraceRetentionConfig{
		MaxAge:       time.Hour,
		MaxEntries:   10,
		MinRetention: 0,
	}, "", 10)
	if err != nil {
		t.Fatalf("ReapDecisionTraces(minRet=0): %v", err)
	}
	if reaped != 1 {
		t.Fatalf("reaped(minRet=0) = %d, want 1", reaped)
	}
	if _, exists := idxZ[missingFieldID]; exists {
		t.Fatalf("missing-created_ms trace should have been cleaned up when MinRetention=0")
	}
}

func newRetentionBenchEnv(b *testing.B) (*fakeServer, *testClock, *EntityStore) {
	b.Helper()
	fake := newFakeServerTB(b)
	client := redis.NewClient(&redis.Options{Addr: fake.Addr, PoolSize: 8})
	b.Cleanup(func() { _ = client.Close() })
	clk := &testClock{now: time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)}
	store, err := NewEntityStore(NewStandalonePin(client), clk, Pin{Local: 1, Timeout: time.Second})
	if err != nil {
		b.Fatalf("NewEntityStore: %v", err)
	}
	return fake, clk, store
}

func BenchmarkReapEventsSteadyState100(b *testing.B) {
	ctx := context.Background()
	_, _, entities := newRetentionBenchEnv(b)
	for i := range 100 {
		id := fmt.Sprintf("evt_%026d", i+1)
		raw, _ := json.Marshal(map[string]any{"id": id, "type": "job.started", "data": map[string]any{"job_id": "job_bench"}})
		if err := entities.Create(ctx, domain.KindEvent, raw); err != nil {
			b.Fatalf("Create(%s): %v", id, err)
		}
	}
	cfg := EventRetentionConfig{MaxAge: time.Hour, MaxEntries: 1000}
	b.ResetTimer()
	for b.Loop() {
		res, err := entities.ReapEvents(ctx, cfg, 100)
		if err != nil || res.Reaped != 0 {
			b.Fatalf("ReapEvents = (%+v, %v)", res, err)
		}
	}
}

func BenchmarkReapDecisionTracesIndexed50kSteadyState(b *testing.B) {
	ctx := context.Background()
	fake, clk, entities := newRetentionBenchEnv(b)
	idxKey, _ := EntityIndexKey(domain.KindDecisionTrace)
	idxZ := fake.ZSet(idxKey)
	createdZ := fake.ZSet(DecisionTraceCreatedIndexKey())
	freshMs := clk.Now().UnixMilli()
	for i := range 50_000 {
		id := domain.DeterministicEntityID(domain.KindDecisionTrace, "dispatch", "trace", fmt.Sprintf("bench_%d", i))
		idxZ[id] = 0
		createdZ[id] = freshMs
	}
	fake.Hash(DecisionTraceCreatedIndexBackfillCompleteKey())["__str__"] = "1"
	cfg := DecisionTraceRetentionConfig{MaxAge: time.Hour, MaxEntries: 50_000, MinRetention: 5 * time.Minute}
	b.ResetTimer()
	for b.Loop() {
		reaped, _, err := entities.ReapDecisionTraces(ctx, cfg, "", 100)
		if err != nil || reaped != 0 {
			b.Fatalf("ReapDecisionTraces = (%d, %v)", reaped, err)
		}
	}
}
