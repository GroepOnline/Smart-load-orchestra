package redisstore

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestRecordPoolSystemOutcomeWithCachePersistsLearnState(t *testing.T) {
	ctx := context.Background()
	fake := newFakeServer(t)
	clock := newTestClock()
	pin := NewStandalonePin(newClient(t, fake.Addr))
	store, err := NewStore(pin, clock)
	if err != nil {
		t.Fatal(err)
	}
	entities, err := NewEntityStore(pin, clock, Pin{})
	if err != nil {
		t.Fatal(err)
	}

	const poolID = "pol_01JTESTCACHEPOOL0000000001"
	const sysID = "sys_01JTESTCACHESYS00000000001"
	res := domain.Resources{CPUMillis: 4000, MemoryBytes: 4096}
	if err := store.ProjectHeartbeat(ctx, poolID, sysID, domain.SystemOnline, 2, res, Pin{}); err != nil {
		t.Fatalf("ProjectHeartbeat: %v", err)
	}

	nowMs := clock.Now().UnixMilli()
	if err := RecordPoolSystemOutcomeWithCache(ctx, pin, poolID, sysID, "att_cache_1", 120, 1_000_000, false, 800_000, true, 0, 0, nowMs); err != nil {
		t.Fatalf("RecordPoolSystemOutcomeWithCache: %v", err)
	}
	tel, err := entities.LoadPoolSystemsTelemetryBatch(ctx, poolID, []string{sysID}, nowMs)
	if err != nil || len(tel) != 1 {
		t.Fatalf("LoadPoolSystemsTelemetryBatch: err=%v len=%d", err, len(tel))
	}
	got := tel[0].Learn
	if !got.HasCacheOutcome {
		t.Fatalf("expected HasCacheOutcome=true")
	}
	if got.CacheHitRatioMicro != 800_000 {
		t.Fatalf("expected CacheHitRatioMicro=800000, got %d", got.CacheHitRatioMicro)
	}

	if err := RecordPoolSystemOutcomeWithCache(ctx, pin, poolID, sysID, "att_cache_2", 120, 1_000_000, false, 400_000, true, 850_000, 950_000, nowMs+1000); err != nil {
		t.Fatalf("RecordPoolSystemOutcomeWithCache 2: %v", err)
	}
	tel2, err := entities.LoadPoolSystemsTelemetryBatch(ctx, poolID, []string{sysID}, nowMs+1000)
	if err != nil || len(tel2) != 1 {
		t.Fatalf("LoadPoolSystemsTelemetryBatch 2: err=%v len=%d", err, len(tel2))
	}
	got2 := tel2[0].Learn
	if got2.CacheHitRatioMicro >= 800_000 || got2.CacheHitRatioMicro <= 400_000 {
		t.Fatalf("expected blended EWMA between 400000 and 800000, got %d", got2.CacheHitRatioMicro)
	}
}

func TestRecordPoolSystemOutcomeWithCacheUpdatesWarmZeroDecaySamples(t *testing.T) {
	ctx := context.Background()
	fake := newFakeServer(t)
	clock := newTestClock()
	pin := NewStandalonePin(newClient(t, fake.Addr))
	store, err := NewStore(pin, clock)
	if err != nil {
		t.Fatal(err)
	}
	entities, err := NewEntityStore(pin, clock, Pin{})
	if err != nil {
		t.Fatal(err)
	}

	const poolID = "pol_01JTESTWARMCACHE0000000001"
	const sysID = "sys_01JTESTWARMCACHE0000000001"
	res := domain.Resources{CPUMillis: 4000, MemoryBytes: 4096}
	if err := store.ProjectHeartbeat(ctx, poolID, sysID, domain.SystemOnline, 2, res, Pin{}); err != nil {
		t.Fatalf("ProjectHeartbeat: %v", err)
	}

	nowMs := clock.Now().UnixMilli()
	if err := RecordPoolSystemOutcomeWithCache(ctx, pin, poolID, sysID, "att_warm_1", 100, 1_000_000, false, 800_000, true, 0, 0, nowMs); err != nil {
		t.Fatalf("outcome 1: %v", err)
	}
	if err := RecordPoolSystemOutcomeWithCache(ctx, pin, poolID, sysID, "att_warm_2", 100, 1_000_000, false, 250_000, true, 0, 0, nowMs+1000); err != nil {
		t.Fatalf("outcome 2: %v", err)
	}
	tel, err := entities.LoadPoolSystemsTelemetryBatch(ctx, poolID, []string{sysID}, nowMs+1000)
	if err != nil || len(tel) != 1 {
		t.Fatalf("LoadPoolSystemsTelemetryBatch: err=%v len=%d", err, len(tel))
	}
	if !tel[0].Learn.HasCacheOutcome || tel[0].Learn.CacheHitRatioMicro != 250_000 {
		t.Fatalf("expected warm zero-decay sample to update CacheHitRatioMicro to 250000, got %+v", tel[0].Learn)
	}

	// Outcome without a cache sample preserves the last recorded cache hit ratio.
	if err := RecordPoolSystemOutcomeWithCache(ctx, pin, poolID, sysID, "att_warm_3", 100, 1_000_000, false, 0, false, 0, 0, nowMs+2000); err != nil {
		t.Fatalf("outcome 3: %v", err)
	}
	tel2, err := entities.LoadPoolSystemsTelemetryBatch(ctx, poolID, []string{sysID}, nowMs+2000)
	if err != nil || len(tel2) != 1 || tel2[0].Learn.CacheHitRatioMicro != 250_000 {
		t.Fatalf("expected non-cache outcome to preserve CacheHitRatioMicro=250000, err=%v tel=%+v", err, tel2)
	}
}

func TestCompleteAttemptCacheTelemetryIsAtomicAndImmutable(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	env.seedSystem(t, "p1", "s1", "online")
	env.seedAttempt(t, "p1", "a_cache_tel", "offered", "jit_ephemeral")
	fence, _, err := env.claimWithTTL(ctx, "p1", "s1", "a_cache_tel", time.Second, "", Pin{})
	if err != nil {
		t.Fatal(err)
	}
	telJSON := `{"hits":8,"misses":2,"remote_hits":5}`
	if err := env.store.CompleteAttemptWithCacheTelemetry(ctx, "p1", "s1", "a_cache_tel", fence, OutcomeSucceeded, domain.OutcomeClassPassed, "0", "", 1, nil, nil, telJSON, "", Pin{}); err != nil {
		t.Fatalf("CompleteAttemptWithCacheTelemetry: %v", err)
	}
	if got, _ := env.attemptField(t, "p1", "a_cache_tel", "cache_telemetry"); got != telJSON {
		t.Fatalf("cache_telemetry=%q, want %q", got, telJSON)
	}
	// Exact replay succeeds.
	if err := env.store.CompleteAttemptWithCacheTelemetry(ctx, "p1", "s1", "a_cache_tel", fence, OutcomeSucceeded, domain.OutcomeClassPassed, "0", "", 1, nil, nil, telJSON, "", Pin{}); err != nil {
		t.Fatalf("exact replay err=%v, want nil", err)
	}
	// Empty compatibility replay preserves existing telemetry.
	if err := env.store.CompleteAttemptWithLegacyBudgetEvidence(ctx, "p1", "s1", "a_cache_tel", fence, OutcomeSucceeded, domain.OutcomeClassPassed, "0", "", 1, nil, nil, "", Pin{}); err != nil {
		t.Fatalf("empty replay err=%v, want nil", err)
	}
	// Conflicting cache telemetry on replay is rejected.
	if err := env.store.CompleteAttemptWithCacheTelemetry(ctx, "p1", "s1", "a_cache_tel", fence, OutcomeSucceeded, domain.OutcomeClassPassed, "0", "", 1, nil, nil, `{"hits":1,"misses":9}`, "", Pin{}); !errors.Is(err, ErrAttemptState) {
		t.Fatalf("conflicting replay err=%v, want ErrAttemptState", err)
	}
}
