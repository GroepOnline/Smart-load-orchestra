package redisstore

import (
	"context"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

func TestRecordPoolSystemOutcomeWithCachePersistsAndHydrates(t *testing.T) {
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

	const poolID = "pol_01JTESTCACHEWARMTH000001"
	const sysA = "sys_01JTESTCACHEWARMTH00000A"
	nowMs := clock.Now().UnixMilli()
	res := domain.Resources{CPUMillis: 4000, MemoryBytes: 4096}

	if err := store.ProjectHeartbeat(ctx, poolID, sysA, domain.SystemOnline, 4, res, Pin{}); err != nil {
		t.Fatalf("ProjectHeartbeat: %v", err)
	}

	gamma := ilb.Quantize(0.25)
	peakGamma := ilb.Quantize(0.10)
	if err := RecordPoolSystemOutcomeWithCache(ctx, pin, poolID, sysA, "att_cache_1", 200, 1_000_000, false, 850_000, true, gamma, peakGamma, nowMs); err != nil {
		t.Fatalf("RecordPoolSystemOutcomeWithCache 1: %v", err)
	}
	// Replay of same attempt must be idempotent.
	if err := RecordPoolSystemOutcomeWithCache(ctx, pin, poolID, sysA, "att_cache_1", 200, 1_000_000, false, 100_000, true, gamma, peakGamma, nowMs+10); err != nil {
		t.Fatalf("RecordPoolSystemOutcomeWithCache replay: %v", err)
	}

	telem, err := entities.LoadPoolSystemsTelemetryBatch(ctx, poolID, []string{sysA}, nowMs+100)
	if err != nil {
		t.Fatalf("LoadPoolSystemsTelemetryBatch: %v", err)
	}
	got := telem[0].Learn
	if !got.HasCacheOutcome || got.CacheHitRatioMicro != 850_000 {
		t.Fatalf("hydrated Learn cache state = (%d, %v), want (850000, true)", got.CacheHitRatioMicro, got.HasCacheOutcome)
	}

	// Second attempt updates EWMA: decay=0.25 -> 0.25*850_000 + 0.75*450_000 = 550_000.
	if err := RecordPoolSystemOutcomeWithCache(ctx, pin, poolID, sysA, "att_cache_2", 250, 1_000_000, false, 450_000, true, gamma, peakGamma, nowMs+200); err != nil {
		t.Fatalf("RecordPoolSystemOutcomeWithCache 2: %v", err)
	}
	telem2, err := entities.LoadPoolSystemsTelemetryBatch(ctx, poolID, []string{sysA}, nowMs+300)
	if err != nil {
		t.Fatalf("LoadPoolSystemsTelemetryBatch 2: %v", err)
	}
	if telem2[0].Learn.CacheHitRatioMicro != 550_000 {
		t.Fatalf("second hydrated CacheHitRatioMicro = %d, want 550000", telem2[0].Learn.CacheHitRatioMicro)
	}
}
