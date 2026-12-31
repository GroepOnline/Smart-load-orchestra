package ilb

import "testing"

func TestUpdateOnOutcomeWithCacheAndWarmthScoring(t *testing.T) {
	t.Parallel()
	nowMs := int64(1_700_000_000_000)
	gamma := Quantize(0.25)
	peakGamma := Quantize(0.10)

	// Fold cache hit ratios into LearnState via EWMA.
	warm := UpdateOnOutcomeWithCache(LearnState{}, 500, 1_000_000, false, 900_000, true, gamma, peakGamma, nowMs)
	if !warm.HasCacheOutcome || warm.CacheHitRatioMicro != 900_000 {
		t.Fatalf("first cache outcome: got (%d, %v), want (900000, true)", warm.CacheHitRatioMicro, warm.HasCacheOutcome)
	}
	warm = UpdateOnOutcomeWithCache(warm, 500, 1_000_000, false, 500_000, true, gamma, peakGamma, nowMs+1000)
	// EWMA with decay=0.25: 0.25*900_000 + 0.75*500_000 = 600_000.
	if warm.CacheHitRatioMicro != 600_000 {
		t.Fatalf("second cache outcome: got %d, want 600000", warm.CacheHitRatioMicro)
	}

	cold := UpdateOnOutcomeWithCache(LearnState{}, 500, 1_000_000, false, 100_000, true, gamma, peakGamma, nowMs)

	makeCand := func(id string, learn LearnState, policy PolicyConfig) Candidate {
		sys := testSystem(id)
		sys.Learn = learn
		return testCandidate(sys, policy)
	}

	// When CacheWarmth weight is zero, scores must be bit-identical regardless of cache telemetry.
	basePolicy := testPolicy()
	basePolicy.Weights.CacheWarmth = 0
	sWarmBase := ScorePool(makeCand("sys-warm", warm, basePolicy), basePolicy, nowMs)
	sColdBase := ScorePool(makeCand("sys-cold", cold, basePolicy), basePolicy, nowMs)
	if sWarmBase.ScoreMicro != sColdBase.ScoreMicro {
		t.Fatalf("zero CacheWarmth weight altered score: warm=%d cold=%d", sWarmBase.ScoreMicro, sColdBase.ScoreMicro)
	}

	// With positive CacheWarmth weight, warm system must outscore cold system.
	warmPolicy := testPolicy()
	warmPolicy.Weights.CacheWarmth = 0.50
	if err := warmPolicy.Validate(); err != nil {
		t.Fatalf("PolicyConfig.Validate with CacheWarmth=0.50: %v", err)
	}
	warmScore := ScorePool(makeCand("sys-warm", warm, warmPolicy), warmPolicy, nowMs)
	coldScore := ScorePool(makeCand("sys-cold", cold, warmPolicy), warmPolicy, nowMs)
	if warmScore.ScoreMicro <= coldScore.ScoreMicro {
		t.Fatalf("expected warm system (%d) to outscore cold system (%d)", warmScore.ScoreMicro, coldScore.ScoreMicro)
	}

	// System with no cache outcome receives 0.0 warmth (below cold 0.1 and warm 0.6).
	noCacheLearn := UpdateOnOutcome(LearnState{}, 500, 1_000_000, false, gamma, peakGamma, nowMs)
	noCacheScore := ScorePool(makeCand("sys-nocache", noCacheLearn, warmPolicy), warmPolicy, nowMs)
	if !(noCacheScore.ScoreMicro < coldScore.ScoreMicro && coldScore.ScoreMicro < warmScore.ScoreMicro) {
		t.Fatalf("expected noCache (%d) < cold (%d) < warm (%d)", noCacheScore.ScoreMicro, coldScore.ScoreMicro, warmScore.ScoreMicro)
	}
}
