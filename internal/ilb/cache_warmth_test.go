package ilb

import (
	"testing"
)

func TestUpdateOnOutcomeWithCacheAndWarmthScoring(t *testing.T) {
	p := testPolicy()
	p.Weights.CacheWarmth = 0.25
	gamma := Quantize(p.EWMADecay)
	peakGamma := Quantize(p.PeakDecay)

	var warm, cold LearnState
	warm = UpdateOnOutcomeWithCache(warm, 100, 1_000_000, false, 900_000, true, gamma, peakGamma, 1000)
	cold = UpdateOnOutcomeWithCache(cold, 100, 1_000_000, false, 100_000, true, gamma, peakGamma, 1000)

	if !warm.HasCacheOutcome || !cold.HasCacheOutcome {
		t.Fatalf("expected HasCacheOutcome=true on both states")
	}
	if warm.CacheHitRatioMicro != 900_000 || cold.CacheHitRatioMicro != 100_000 {
		t.Fatalf("unexpected initial cache hit ratios: warm=%d cold=%d", warm.CacheHitRatioMicro, cold.CacheHitRatioMicro)
	}

	warm2 := UpdateOnOutcomeWithCache(warm, 100, 1_000_000, false, 1_000_000, true, gamma, peakGamma, 2000)
	if warm2.CacheHitRatioMicro <= warm.CacheHitRatioMicro {
		t.Fatalf("expected EWMA hit ratio to increase: before=%d after=%d", warm.CacheHitRatioMicro, warm2.CacheHitRatioMicro)
	}

	noCache := UpdateOnOutcomeWithCache(LearnState{}, 100, 1_000_000, false, 0, false, gamma, peakGamma, 1000)
	if noCache.HasCacheOutcome {
		t.Fatalf("expected HasCacheOutcome=false when no cache sample provided")
	}

	sysWarm := testSystem("sys-warm")
	sysWarm.Learn = warm
	sysCold := testSystem("sys-cold")
	sysCold.Learn = cold
	job := testJob()

	warmScored := ScorePool(Candidate{System: sysWarm, Job: job, PoolTotalMicro: 1_000_000}, p, 2000)
	coldScored := ScorePool(Candidate{System: sysCold, Job: job, PoolTotalMicro: 1_000_000}, p, 2000)
	if warmScored.ScoreMicro <= coldScored.ScoreMicro {
		t.Fatalf("expected warm-cache system to score higher: warm=%d cold=%d", warmScored.ScoreMicro, coldScored.ScoreMicro)
	}
	if warmScored.Subscores.CacheWarmth <= coldScored.Subscores.CacheWarmth {
		t.Fatalf("expected warm CacheWarmth subscore > cold: warm=%d cold=%d", warmScored.Subscores.CacheWarmth, coldScored.Subscores.CacheWarmth)
	}
	m := warmScored.Subscores.Map()
	if _, ok := m["cache_warmth"]; !ok {
		t.Fatalf("expected cache_warmth in Subscores.Map() when Weights.CacheWarmth > 0")
	}
}
