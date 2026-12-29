package ilb

import (
	"cmp"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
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
	if out.Subscores.Fit <= 0 || out.Subscores.Base <= 0 {
		t.Fatalf("expected populated positive subscores, got %+v", out.Subscores)
	}
	subMap := out.Subscores.Map()
	for _, factor := range []string{"fit", "load", "pressure", "latency", "health", "cost", "exploration", "tier_penalty", "base"} {
		if _, ok := subMap[factor]; !ok {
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
	if slowOut.Subscores.Latency >= fastOut.Subscores.Latency {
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
	if out.Subscores.Fit <= 0 {
		t.Fatalf("rejected candidate lost its fit subscore: %+v", out.Subscores)
	}
	if _, ok := out.Subscores.Map()["fit"]; !ok {
		t.Fatal("rejected candidate lost its subscores map entry")
	}
}

func TestSubscoresMapExactKeysAndValues(t *testing.T) {
	policy := testPolicy()
	cases := []struct {
		name     string
		mutate   func(*Candidate)
		rejected bool
	}{
		{
			name: "eligible_escalated",
			mutate: func(c *Candidate) {
				c.TierOffset = 1
				c.System.Learn = LearnState{
					AssignmentsMicro: 2 * microScale,
					LatencyMicro:     120 * microScale,
					LatencyPeakMicro: 150 * microScale,
					CostMicro:        250 * microScale,
					ErrStreak:        1,
					LastOutcomeMs:    9_000,
				}
			},
		},
		{
			name: "rejected_offline",
			mutate: func(c *Candidate) {
				c.System.Status = "draining"
				c.TierOffset = 2
			},
			rejected: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cand := testCandidate(testSystem("sys_a1"), policy)
			tc.mutate(&cand)
			out := ScorePool(cand, policy, 10_000)
			if tc.rejected && len(out.RejectionReasons) == 0 {
				t.Fatal("expected rejected candidate")
			}
			got := out.Subscores.Map()
			want := map[string]int64{
				"fit":          out.Subscores.Fit,
				"load":         out.Subscores.Load,
				"pressure":     out.Subscores.Pressure,
				"latency":      out.Subscores.Latency,
				"health":       out.Subscores.Health,
				"cost":         out.Subscores.Cost,
				"exploration":  out.Subscores.Exploration,
				"tier_penalty": out.Subscores.TierPenalty,
				"base":         out.Subscores.Base,
			}
			if len(got) != len(want) {
				t.Fatalf("len(Map()) = %d, want %d", len(got), len(want))
			}
			for k, w := range want {
				v, ok := got[k]
				if !ok {
					t.Errorf("missing key %q in Subscores.Map()", k)
				}
				if v != w {
					t.Errorf("Subscores.Map()[%q] = %d, want %d", k, v, w)
				}
			}
		})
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
	if out.Subscores.Base != 0 {
		t.Fatalf("base = %d", out.Subscores.Base)
	}
	if out.ScoreMicro != out.Subscores.Exploration {
		t.Fatalf("score %d should equal the exploration bonus %d", out.ScoreMicro, out.Subscores.Exploration)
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
	evaluated := []ScoredCandidate{
		{SystemID: "sys_a", ScoreMicro: 100},
		{SystemID: "sys_b", ScoreMicro: 100},
		{SystemID: "sys_z", ScoreMicro: 200},
	}
	ka := rankKey{scoreMicro: evaluated[0].ScoreMicro, index: 0}
	kb := rankKey{scoreMicro: evaluated[1].ScoreMicro, index: 1}
	khi := rankKey{scoreMicro: evaluated[2].ScoreMicro, index: 2}
	if !rankKeyLess(ka, kb, evaluated) || rankKeyLess(kb, ka, evaluated) {
		t.Fatal("lexicographic tie-break failed")
	}
	if !rankKeyLess(khi, ka, evaluated) {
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
	job := testJob()
	if got := fitScoreWithDenominators(&sys, &job, policy.FitSaturation, newFitDenominators(job, policy.FitSaturation)); got != 1 {
		t.Fatalf("fit = %v, want 1", got)
	}
	// Tight fit: req == cap -> ratio 0.5 of saturation.
	tightJob := testJob()
	tightJob.Resources = Resources{CPUMillis: 4000, MemoryBytes: 8 << 30}
	if got := fitScoreWithDenominators(&sys, &tightJob, policy.FitSaturation, newFitDenominators(tightJob, policy.FitSaturation)); got != 0.5 {
		t.Fatalf("tight fit = %v, want 0.5", got)
	}
	// Disabled saturation -> neutral.
	if got := fitScoreWithDenominators(&sys, &job, 0, newFitDenominators(job, 0)); got != 1 {
		t.Fatalf("disabled fit = %v", got)
	}
	// Load: empty system spreads at 1.0; binpack flips to 0.
	if got := loadScorePtr(&sys, PlacementSpread); got != 1 {
		t.Fatalf("spread empty load = %v", got)
	}
	if got := loadScorePtr(&sys, PlacementBinpack); got != 0 {
		t.Fatalf("binpack empty load = %v", got)
	}
	half := sys
	half.InFlight = 2
	if got := loadScorePtr(&half, PlacementBinpack); got != 0.5 {
		t.Fatalf("binpack half load = %v", got)
	}
	unbounded := sys
	unbounded.MaxConcurrency = 0
	unbounded.InFlight = 2
	if got := loadScorePtr(&unbounded, PlacementSpread); got != 0 {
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
	if regressed := rejectedScoreMicro + out.Subscores.Exploration; out.ScoreMicro == regressed {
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

func refSortEvaluated(evaluated []ScoredCandidate) {
	slices.SortFunc(evaluated, func(a, b ScoredCandidate) int {
		if c := cmp.Compare(b.ScoreMicro, a.ScoreMicro); c != 0 {
			return c
		}
		if c := cmp.Compare(a.SystemID, b.SystemID); c != 0 {
			return c
		}
		return cmp.Compare(a.Tier, b.Tier)
	})
}

func assertSortEvaluatedParity(t *testing.T, name string, input []ScoredCandidate) {
	t.Helper()
	got := append([]ScoredCandidate(nil), input...)
	want := append([]ScoredCandidate(nil), input...)
	sortEvaluated(got)
	refSortEvaluated(want)
	if len(got) != len(want) {
		t.Fatalf("%s: len = %d, want %d", name, len(got), len(want))
	}
	for i := range got {
		if got[i].ScoreMicro != want[i].ScoreMicro ||
			got[i].SystemID != want[i].SystemID ||
			got[i].Tier != want[i].Tier {
			t.Fatalf("%s[%d] = {%s tier=%d score=%d}, want {%s tier=%d score=%d}",
				name, i,
				got[i].SystemID, got[i].Tier, got[i].ScoreMicro,
				want[i].SystemID, want[i].Tier, want[i].ScoreMicro)
		}
	}
}

func TestSortEvaluatedParityAndEdgeCases(t *testing.T) {
	assertSortEvaluatedParity(t, "empty", nil)
	assertSortEvaluatedParity(t, "single", []ScoredCandidate{{SystemID: "sys_0", ScoreMicro: 100}})
	assertSortEvaluatedParity(t, "tie_break_id_and_tier", []ScoredCandidate{
		{SystemID: "sys_b", Tier: 2, ScoreMicro: 500},
		{SystemID: "sys_a", Tier: 3, ScoreMicro: 500},
		{SystemID: "sys_a", Tier: 1, ScoreMicro: 500},
		{SystemID: "sys_c", Tier: 1, ScoreMicro: rejectedScoreMicro},
		{SystemID: "sys_a", Tier: 2, ScoreMicro: rejectedScoreMicro},
		{SystemID: "sys_z", Tier: 1, ScoreMicro: 900},
	})

	allEqual := make([]ScoredCandidate, 40)
	for i := range allEqual {
		allEqual[i] = ScoredCandidate{SystemID: "sys_same", Tier: 1, ScoreMicro: 42}
	}
	assertSortEvaluatedParity(t, "all_equal", allEqual)

	// Exercise insertion sort (n <= 16), stack introsort (n = 128), and heap
	// backing (> stackRankLimit = 128) across random, sorted, and reverse inputs.
	rng := rand.New(rand.NewPCG(0x2618, 0x517cc1b727220a95))
	for _, n := range []int{2, 15, 16, 17, 64, 128, 200} {
		items := make([]ScoredCandidate, n)
		for i := range items {
			score := rng.Int64N(25) * 1000
			if i%9 == 0 {
				score = rejectedScoreMicro
			}
			items[i] = ScoredCandidate{
				SystemID:   fmt.Sprintf("sys_%03d", rng.IntN(n/2+1)),
				BudgetRef:  fmt.Sprintf("bud_%d", i%5),
				Tier:       1 + rng.IntN(3),
				ScoreMicro: score,
			}
		}
		assertSortEvaluatedParity(t, fmt.Sprintf("random_%d", n), items)

		sorted := append([]ScoredCandidate(nil), items...)
		refSortEvaluated(sorted)
		assertSortEvaluatedParity(t, fmt.Sprintf("sorted_%d", n), sorted)

		reversed := append([]ScoredCandidate(nil), sorted...)
		slices.Reverse(reversed)
		assertSortEvaluatedParity(t, fmt.Sprintf("reversed_%d", n), reversed)
	}

	// Directly exercise the heapsort fallback path (maxDepth == 0).
	heapItems := make([]ScoredCandidate, 48)
	for i := range heapItems {
		heapItems[i] = ScoredCandidate{
			SystemID:   fmt.Sprintf("sys_%02d", (i*7)%16),
			Tier:       1 + (i % 3),
			ScoreMicro: int64((i * 13) % 11),
		}
	}
	wantHeap := append([]ScoredCandidate(nil), heapItems...)
	refSortEvaluated(wantHeap)
	keys := make([]rankKey, len(heapItems))
	for i := range heapItems {
		keys[i] = rankKey{scoreMicro: heapItems[i].ScoreMicro, index: i}
	}
	introSortRankKeys(keys, heapItems, 0)
	permuteEvaluated(heapItems, keys)
	for i := range heapItems {
		if heapItems[i].ScoreMicro != wantHeap[i].ScoreMicro ||
			heapItems[i].SystemID != wantHeap[i].SystemID ||
			heapItems[i].Tier != wantHeap[i].Tier {
			t.Fatalf("heapsort fallback[%d] = %+v, want %+v", i, heapItems[i], wantHeap[i])
		}
	}
}
