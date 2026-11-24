package ilb

import (
	"math"
	"testing"
)

func testPolicy() PolicyConfig {
	return PolicyConfig{
		EWMADecay:     0.85,
		PeakDecay:     0.95,
		UCB1Mu:        0.7,
		DiscountGamma: 0.97,
		Weights: Weights{
			Fit: 0.5, Load: 1, Pressure: 1.5, Latency: 2, Health: 1, Cost: 0.5,
		},
		PSILimits:               PSILimits{CPUAvg10: 80_000_000, MemoryAvg10: 85_000_000, IOAvg10: 90_000_000},
		MaxErrorStreak:          3,
		LatencySaturationMs:     500,
		CostSaturationUnits:     1000,
		FitSaturation:           2,
		TierHysteresis:          0.05,
		TopKPerBudget:           2,
		MaxBurstStartsPerMinute: 60,
		SourceClassCaps:         map[string]int64{"cron": 4},
		MinEstimatedUnits:       1,
	}
}

func testJob() JobInput {
	return JobInput{
		ID:                "job_1",
		PoolID:            "polp_a",
		SourceClass:       "webhook",
		HandoffMode:       HandoffJITEphemeral,
		RequiredIsolation: "container",
		Resources:         Resources{CPUMillis: 1000, MemoryBytes: 1 << 30},
		BudgetRef:         "bud_x",
		EstimatedUnits:    100,
	}
}

func testSystem(id string) SystemInput {
	return SystemInput{
		ID:                 id,
		PoolID:             "polp_a",
		Tier:               1,
		Status:             StatusOnline,
		Resources:          Resources{CPUMillis: 4000, MemoryBytes: 8 << 30, DiskBytes: 100 << 30},
		MaxConcurrency:     4,
		SupportedIsolation: []string{"container", "vm"},
		HandoffModes:       []string{HandoffJITEphemeral, HandoffExternalCI, HandoffBurst, HandoffCD},
		Capabilities:       []string{"docker", "kvm"},
		BudgetRef:          "bud_x",
		PSI:                PSI{CPUAvg10: 30_000_000, MemoryAvg10: 40_000_000, IOAvg10: 10_000_000, AsOfMs: 1_000},
	}
}

func testCandidate(sys SystemInput, policy PolicyConfig) Candidate {
	return Candidate{
		System:         sys,
		Job:            testJob(),
		PoolTotalMicro: 10 * microScale,
		Placement:      PlacementSpread,
	}
}

func TestScorePoolEligible(t *testing.T) {
	policy := testPolicy()
	out := ScorePool(testCandidate(testSystem("sys_a1"), policy), policy, 10_000)
	if len(out.RejectionReasons) != 0 {
		t.Fatalf("unexpected rejections: %v", out.RejectionReasons)
	}
	if out.ScoreMicro <= 0 {
		t.Fatalf("score = %d", out.ScoreMicro)
	}
	for _, factor := range []string{"fit", "load", "pressure", "latency", "health", "cost", "exploration", "tier_penalty", "base"} {
		if _, ok := out.Subscores[factor]; !ok {
			t.Errorf("missing subscore %q", factor)
		}
	}
}

func TestScorePoolLatentSystemScoresLower(t *testing.T) {
	policy := testPolicy()
	fast := testSystem("sys_a1")
	slow := testSystem("sys_a2")
	slow.Learn = LearnState{
		AssignmentsMicro: 5 * microScale,
		LatencyMicro:     400 * microScale,
		LatencyPeakMicro: 480 * microScale,
		CostMicro:        500 * microScale,
		LastOutcomeMs:    9_000,
	}
	fast.Learn = LearnState{
		AssignmentsMicro: 5 * microScale,
		LatencyMicro:     40 * microScale,
		LatencyPeakMicro: 55 * microScale,
		CostMicro:        500 * microScale,
		LastOutcomeMs:    9_000,
	}
	fastOut := ScorePool(testCandidate(fast, policy), policy, 10_000)
	slowOut := ScorePool(testCandidate(slow, policy), policy, 10_000)
	if slowOut.ScoreMicro >= fastOut.ScoreMicro {
		t.Fatalf("slow %d >= fast %d", slowOut.ScoreMicro, fastOut.ScoreMicro)
	}
	if slowOut.Subscores["latency"] >= fastOut.Subscores["latency"] {
		t.Fatal("latency subscore did not discriminate")
	}
}

func TestScorePoolRejected(t *testing.T) {
	policy := testPolicy()
	sys := testSystem("sys_a1")
	sys.Status = "draining"
	out := ScorePool(testCandidate(sys, policy), policy, 10_000)
	if out.ScoreMicro != rejectedScoreMicro {
		t.Fatalf("rejected score = %d", out.ScoreMicro)
	}
	if len(out.RejectionReasons) == 0 || out.RejectionReasons[0] != "system_not_online" {
		t.Fatalf("reasons = %v", out.RejectionReasons)
	}
	// Subscores remain populated for the trace even when rejected.
	if _, ok := out.Subscores["fit"]; !ok {
		t.Fatal("rejected candidate lost its subscores")
	}
}

func TestScorePoolZeroWeightsStillExplores(t *testing.T) {
	policy := testPolicy()
	policy.Weights = Weights{}
	sys := testSystem("sys_a1")
	sys.Learn.AssignmentsMicro = microScale
	out := ScorePool(testCandidate(sys, policy), policy, 10_000)
	if len(out.RejectionReasons) != 0 {
		t.Fatalf("rejected: %v", out.RejectionReasons)
	}
	if out.Subscores["base"] != 0 {
		t.Fatalf("base = %d", out.Subscores["base"])
	}
	if out.ScoreMicro != out.Subscores["exploration"] {
		t.Fatalf("score %d should equal the exploration bonus %d", out.ScoreMicro, out.Subscores["exploration"])
	}
}

func TestScorePoolDeterministicRepeat(t *testing.T) {
	policy := testPolicy()
	cand := testCandidate(testSystem("sys_a1"), policy)
	first := ScorePool(cand, policy, 10_000)
	for range 5 {
		again := ScorePool(cand, policy, 10_000)
		if again.ScoreMicro != first.ScoreMicro {
			t.Fatalf("score drifted: %d != %d", again.ScoreMicro, first.ScoreMicro)
		}
	}
}

func TestLessRankedTieBreak(t *testing.T) {
	a := ScoredCandidate{SystemID: "sys_a", ScoreMicro: 100}
	b := ScoredCandidate{SystemID: "sys_b", ScoreMicro: 100}
	if !lessRanked(a, b) || lessRanked(b, a) {
		t.Fatal("lexicographic tie-break failed")
	}
	hi := ScoredCandidate{SystemID: "sys_z", ScoreMicro: 200}
	if !lessRanked(hi, a) {
		t.Fatal("score ordering failed")
	}
}

func TestSubscoreHelpers(t *testing.T) {
	policy := testPolicy()
	sys := testSystem("sys_a1")
	if v := clamp01(1.5); v != 1 {
		t.Fatalf("clamp01(1.5) = %v", v)
	}
	if v := clamp01(-0.5); v != 0 {
		t.Fatalf("clamp01(-0.5) = %v", v)
	}
	// Fit: job is a quarter of the machine in both dims -> saturated.
	if got := fitScore(sys, testJob(), policy.FitSaturation); got != 1 {
		t.Fatalf("fit = %v, want 1", got)
	}
	// Tight fit: req == cap -> ratio 0.5 of saturation.
	tightJob := testJob()
	tightJob.Resources = Resources{CPUMillis: 4000, MemoryBytes: 8 << 30}
	if got := fitScore(sys, tightJob, policy.FitSaturation); got != 0.5 {
		t.Fatalf("tight fit = %v, want 0.5", got)
	}
	// Disabled saturation -> neutral.
	if got := fitScore(sys, testJob(), 0); got != 1 {
		t.Fatalf("disabled fit = %v", got)
	}
	// Load: empty system spreads at 1.0; binpack flips to 0.
	if got := loadScore(sys, PlacementSpread); got != 1 {
		t.Fatalf("spread empty load = %v", got)
	}
	if got := loadScore(sys, PlacementBinpack); got != 0 {
		t.Fatalf("binpack empty load = %v", got)
	}
	half := sys
	half.InFlight = 2
	if got := loadScore(half, PlacementBinpack); got != 0.5 {
		t.Fatalf("binpack half load = %v", got)
	}
	unbounded := sys
	unbounded.MaxConcurrency = 0
	unbounded.InFlight = 2
	if got := loadScore(unbounded, PlacementSpread); got != 0 {
		t.Fatalf("unbounded load = %v", got)
	}
	// Pressure under all limits -> positive headroom.
	if got := pressureScore(sys.PSI, policy.PSILimits); got <= 0 || got > 1 {
		t.Fatalf("pressure = %v", got)
	}
	if got := pressureScore(PSI{}, policy.PSILimits); got != 1 {
		t.Fatalf("idle pressure = %v", got)
	}
	if got := pressureScore(sys.PSI, PSILimits{}); got != 1 {
		t.Fatalf("unlimited pressure = %v", got)
	}
	// Latency: cold tracker optimistic, saturated tracker zero.
	if got := latencyScore(LearnState{}, 500); got != 1 {
		t.Fatalf("cold latency = %v", got)
	}
	hot := LearnState{LatencyPeakMicro: 600 * microScale, LastOutcomeMs: 1}
	if got := latencyScore(hot, 500); got != 0 {
		t.Fatalf("saturated latency = %v", got)
	}
	if got := latencyScore(hot, 0); got != 1 {
		t.Fatalf("disabled latency = %v", got)
	}
	// Health and cost.
	if got := healthScore(LearnState{ErrStreak: 1}); got != 0.5 {
		t.Fatalf("health = %v", got)
	}
	if got := costScore(LearnState{CostMicro: 500 * microScale, LastOutcomeMs: 1}, 1000); got != 0.5 {
		t.Fatalf("cost = %v", got)
	}
	if got := costScore(LearnState{}, 1000); got != 1 {
		t.Fatalf("cold cost = %v", got)
	}
	if got := costScore(LearnState{CostMicro: 1, LastOutcomeMs: 1}, 0); got != 1 {
		t.Fatalf("disabled cost = %v", got)
	}
}

// TestScorePoolSingleRoundingBoundary pins the AGENTS.md §4.1 rounding
// contract: score_micro = int64(math.Round(score * 1_000_000)) over the final
// float score base+bonus-penalty, rounded exactly once. The regressed form
// rounded base-penalty first and then added the integer bonus, which at the
// int64 floor lifted a saturated score back out by the bonus (MinInt64+bonus
// instead of MinInt64+1).
func TestScorePoolSingleRoundingBoundary(t *testing.T) {
	policy := testPolicy()
	policy.Weights = Weights{}   // base = 0
	policy.TierHysteresis = 1e13 // pushes base-penalty past the int64 floor
	policy.UCB1Mu = 1e-6
	cand := testCandidate(testSystem("sys_a1"), policy)
	cand.TierOffset = 1
	cand.System.Learn.AssignmentsMicro = 1
	cand.PoolTotalMicro = 2 * microScale
	out := ScorePool(cand, policy, 10_000)
	if len(out.RejectionReasons) != 0 {
		t.Fatalf("unexpected rejections: %v", out.RejectionReasons)
	}
	if out.ScoreMicro != rejectedScoreMicro+1 {
		t.Fatalf("saturated score = %d, want scored floor %d", out.ScoreMicro, rejectedScoreMicro+1)
	}
	// The regressed integer-addition-after-rounding form returns
	// rejectedScoreMicro + exploration bonus at this exact boundary.
	if regressed := rejectedScoreMicro + out.Subscores["exploration"]; out.ScoreMicro == regressed {
		t.Fatalf("score %d still comes from integer addition after rounding", out.ScoreMicro)
	}
}

// TestScorePoolSaturatedBonus pins the retained upper range protection: a
// bonus at the top of the micro range saturates the final score at MaxInt64
// through the same single rounding boundary.
func TestScorePoolSaturatedBonus(t *testing.T) {
	policy := testPolicy()
	policy.Weights = Weights{}
	policy.UCB1Mu = 1e12
	cand := testCandidate(testSystem("sys_a1"), policy)
	cand.System.Learn.AssignmentsMicro = 1
	cand.PoolTotalMicro = 2 * microScale
	out := ScorePool(cand, policy, 10_000)
	if len(out.RejectionReasons) != 0 {
		t.Fatalf("unexpected rejections: %v", out.RejectionReasons)
	}
	if out.ScoreMicro != math.MaxInt64 {
		t.Fatalf("saturated bonus score = %d, want MaxInt64", out.ScoreMicro)
	}
}
