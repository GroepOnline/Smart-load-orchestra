package ilbopt_test

import (
	"encoding/json"
	"errors"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbopt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilboptcore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbsim"
)

func TestScoreMonotonicityAndConfigValidation(t *testing.T) {
	obj := ilbopt.DefaultObjectiveConfig()
	if err := obj.Validate(); err != nil {
		t.Fatalf("DefaultObjectiveConfig invalid: %v", err)
	}
	if err := (ilbopt.ObjectiveWeights{}).Validate(); err == nil {
		t.Fatal("expected zero weights to fail validation")
	}
	badW := obj.Weights
	badW.Cost = -1
	if err := badW.Validate(); err == nil {
		t.Fatal("expected negative weight to fail validation")
	}
	badScale := obj.Scaling
	badScale.RefMeanLatencyMs = 0
	if err := badScale.Validate(); err == nil {
		t.Fatal("expected zero scaling reference to fail validation")
	}

	base := ilbopt.Metrics{
		MeanLatencyMs: 60,
		P95LatencyMs:  100,
		FailureRate:   0.02,
		DegradedRatio: 0.10,
		TotalCost:     500_000_000,
		Decisions:     1000,
	}
	baseScore := ilbopt.ScoreWithConfig(base, obj)
	if got := ilbopt.Score(base, obj.Weights); got != baseScore {
		t.Fatalf("Score=%v != ScoreWithConfig=%v", got, baseScore)
	}

	worseLat := base
	worseLat.MeanLatencyMs = 80
	if ilbopt.ScoreWithConfig(worseLat, obj) <= baseScore {
		t.Fatal("expected higher mean latency to produce worse (higher) score")
	}

	worseFail := base
	worseFail.FailureRate = 0.05
	if ilbopt.ScoreWithConfig(worseFail, obj) <= baseScore {
		t.Fatal("expected higher failure rate to produce worse (higher) score")
	}

	worseDeg := base
	worseDeg.DegradedRatio = 0.25
	if ilbopt.ScoreWithConfig(worseDeg, obj) <= baseScore {
		t.Fatal("expected higher degraded ratio to produce worse (higher) score")
	}

	worseCost := base
	worseCost.TotalCost = 700_000_000
	if ilbopt.ScoreWithConfig(worseCost, obj) <= baseScore {
		t.Fatal("expected higher total cost to produce worse (higher) score")
	}

	// Changing reference scaling constants changes the composite score.
	scaledObj := obj
	scaledObj.Scaling.RefMeanLatencyMs = 50
	if ilbopt.ScoreWithConfig(base, scaledObj) <= baseScore {
		t.Fatal("expected smaller RefMeanLatencyMs to increase latency term score")
	}
}

func TestLoadAndParseConfig(t *testing.T) {
	cfgPath := filepath.Join("..", "..", "configs", "ilb-optimizer.json")
	cfg, err := ilbopt.LoadConfig(cfgPath)
	if err != nil {
		t.Fatalf("LoadConfig(%s) failed: %v", cfgPath, err)
	}
	if cfg.Iterations != ilbopt.DefaultConfig().Iterations || cfg.Objective != ilbopt.DefaultObjectiveConfig() {
		t.Fatalf("loaded config %+v differs from embedded default %+v", cfg, ilbopt.DefaultConfig())
	}

	if _, err := ilbopt.LoadConfig(filepath.Join(t.TempDir(), "missing.json")); err == nil {
		t.Fatal("expected error for missing config file")
	}
	if _, err := ilboptcore.ParseSettings([]byte(`{"schema_version": 2}`)); err == nil {
		t.Fatal("expected error for unsupported schema_version")
	}
	if _, err := ilboptcore.ParseSettings([]byte(`{"schema_version": 1, "unknown_field": true}`)); err == nil {
		t.Fatal("expected error for unknown field")
	}
	if _, err := ilboptcore.ParseSettings([]byte(`{"schema_version": 1}{}`)); err == nil {
		t.Fatal("expected error for trailing data")
	}

	// Config.Validate must enforce step_scale in (0, 1] matching CLI flags.
	rawDefault, err := os.ReadFile(cfgPath)
	if err != nil {
		t.Fatalf("read default config failed: %v", err)
	}
	var doc map[string]any
	if err := json.Unmarshal(rawDefault, &doc); err != nil {
		t.Fatalf("unmarshal default config failed: %v", err)
	}
	for _, badScale := range []float64{0, -0.25, 1.5} {
		doc["step_scale"] = badScale
		encoded, mErr := json.Marshal(doc)
		if mErr != nil {
			t.Fatalf("marshal config failed: %v", mErr)
		}
		if _, pErr := ilboptcore.ParseSettings(encoded); pErr == nil {
			t.Fatalf("expected ParseSettings to reject step_scale=%v", badScale)
		}
	}
}

func TestMutateRespectsBoundsAndPreservesSafetyLimits(t *testing.T) {
	base := ilbsim.DefaultPolicy()
	bounds := ilbopt.DefaultSearchBounds()
	if err := bounds.Validate(); err != nil {
		t.Fatalf("DefaultSearchBounds invalid: %v", err)
	}
	if err := bounds.ValidatePolicy(base); err != nil {
		t.Fatalf("DefaultPolicy outside DefaultSearchBounds: %v", err)
	}

	var key [32]byte
	key[0] = 7
	rng := rand.New(rand.NewChaCha8(key))

	for range 100 {
		cand, desc, err := ilboptcore.Mutate(base, rng, bounds, 0.5)
		if err != nil {
			t.Fatalf("Mutate failed: %v", err)
		}
		if desc == "" {
			t.Fatal("expected non-empty mutation description")
		}
		if cand.PeakDecay < cand.EWMADecay {
			t.Fatalf("mutation violated peak_decay >= ewma_decay: %v < %v", cand.PeakDecay, cand.EWMADecay)
		}
		if cand.PSILimits != base.PSILimits {
			t.Fatalf("mutation altered PSILimits: got %+v want %+v", cand.PSILimits, base.PSILimits)
		}
		if cand.MaxErrorStreak != base.MaxErrorStreak || cand.MinEstimatedUnits != base.MinEstimatedUnits {
			t.Fatal("mutation altered safety boundary fields")
		}
		if err := bounds.ValidatePolicy(cand); err != nil {
			t.Fatalf("mutated policy violated bounds: %v", err)
		}
	}
	equalDecay := base
	equalDecay.PeakDecay = equalDecay.EWMADecay
	for range 50 {
		cand, _, err := ilboptcore.Mutate(equalDecay, rng, bounds, 1.0)
		if err != nil {
			t.Fatalf("Mutate with equal decays failed: %v", err)
		}
		if cand.PeakDecay < cand.EWMADecay {
			t.Fatalf("mutation violated peak_decay >= ewma_decay from equal base: %v < %v", cand.PeakDecay, cand.EWMADecay)
		}
	}

	// Mutate must reject invalid stepScale values rather than silently falling back.
	for _, badScale := range []float64{0, -0.1, 1.5, math.NaN(), math.Inf(1)} {
		if _, _, err := ilboptcore.Mutate(base, rng, bounds, badScale); err == nil {
			t.Fatalf("expected Mutate to reject invalid stepScale=%v", badScale)
		}
	}
}

func TestMutateAndOptimizeNon1e4BoundsStayWithinBounds(t *testing.T) {
	bounds := ilbopt.DefaultSearchBounds()
	bounds.EWMADecay = ilbopt.FloatRange{Min: 0.12341, Max: 0.12346}
	bounds.PeakDecay = ilbopt.FloatRange{Min: 0.12346, Max: 0.98764}
	bounds.UCB1Mu = ilbopt.FloatRange{Min: 0.12341, Max: 0.12346}
	bounds.TierHysteresis = ilbopt.FloatRange{Min: 0.00001, Max: 0.00004}

	base := ilbsim.DefaultPolicy()
	base.EWMADecay = 0.12344
	base.PeakDecay = 0.98762
	base.UCB1Mu = 0.12344
	base.TierHysteresis = 0.00002

	var key [32]byte
	key[0] = 99
	rng := rand.New(rand.NewChaCha8(key))

	for i := range 200 {
		cand, _, err := ilboptcore.Mutate(base, rng, bounds, 1.0)
		if err != nil {
			t.Fatalf("iteration %d Mutate failed: %v", i, err)
		}
		if err := bounds.ValidatePolicy(cand); err != nil {
			t.Fatalf("iteration %d candidate escaped non-1e-4 bounds: %v", i, err)
		}
	}

	cfg := ilbopt.DefaultConfig()
	cfg.Iterations = 3
	cfg.Seed = 7
	cfg.StepScale = 1.0
	cfg.Bounds = bounds
	res, err := ilbopt.Optimize(base, cfg)
	if err != nil {
		t.Fatalf("Optimize with non-1e-4 bounds failed: %v", err)
	}
	if err := bounds.ValidatePolicy(res.Best.Policy); err != nil {
		t.Fatalf("best policy escaped non-1e-4 bounds: %v", err)
	}
}

func TestSearchBoundsValidationAndInitialPolicyCheck(t *testing.T) {
	badBounds := ilbopt.DefaultSearchBounds()
	badBounds.EWMADecay = ilbopt.FloatRange{Min: 0.9, Max: 0.2}
	if err := badBounds.Validate(); err == nil {
		t.Fatal("expected error when Min > Max")
	}

	badDecay := ilbopt.DefaultSearchBounds()
	badDecay.DiscountGamma = ilbopt.FloatRange{Min: 0.0, Max: 0.95}
	if err := badDecay.Validate(); err == nil {
		t.Fatal("expected error when decay Min == 0")
	}

	badNaN := ilbopt.DefaultSearchBounds()
	badNaN.Weight = ilbopt.FloatRange{Min: math.NaN(), Max: 2.0}
	if err := badNaN.Validate(); err == nil {
		t.Fatal("expected error for NaN bound")
	}

	badOrder := ilbopt.DefaultSearchBounds()
	badOrder.EWMADecay = ilbopt.FloatRange{Min: 0.8, Max: 0.9}
	badOrder.PeakDecay = ilbopt.FloatRange{Min: 0.5, Max: 0.7}
	if err := badOrder.Validate(); err == nil {
		t.Fatal("expected error when peak_decay max < ewma_decay min")
	}

	badLat := ilbopt.DefaultSearchBounds()
	badLat.LatencySaturationMs = ilbopt.Int64Range{Min: -1, Max: 500}
	if err := badLat.Validate(); err == nil {
		t.Fatal("expected error for negative latency saturation bound")
	}

	// Out-of-bounds initial policy must be rejected before baseline evaluation.
	oobPol := ilbsim.DefaultPolicy()
	oobPol.FitSaturation = 10.0
	if _, err := ilbopt.Optimize(oobPol, ilbopt.DefaultConfig()); err == nil {
		t.Fatal("expected Optimize to reject initial policy with FitSaturation outside bounds")
	}
}

func TestOptimizeDeterministicPrecomputedBaselineAndGates(t *testing.T) {
	cfg := ilbopt.DefaultConfig()
	cfg.Iterations = 6
	cfg.Seed = 42

	r1, err := ilbopt.Optimize(ilbsim.DefaultPolicy(), cfg)
	if err != nil {
		t.Fatalf("Optimize run 1 failed: %v", err)
	}
	baseEval, err := ilbopt.Evaluate(ilbsim.DefaultPolicy(), cfg.Objective)
	if err != nil {
		t.Fatalf("Evaluate baseline failed: %v", err)
	}
	cfgPre := cfg
	cfgPre.Baseline = &baseEval
	r2, err := ilbopt.Optimize(ilbsim.DefaultPolicy(), cfgPre)
	if err != nil {
		t.Fatalf("Optimize with precomputed baseline failed: %v", err)
	}
	if len(r1.History) != cfg.Iterations+1 {
		t.Fatalf("got %d history entries, want %d", len(r1.History), cfg.Iterations+1)
	}
	if r1.Best.ObjectiveScore != r2.Best.ObjectiveScore || r1.KeptCount != r2.KeptCount {
		t.Fatalf("optimizer is non-deterministic: run1=(%.6f, %d) run2=(%.6f, %d)",
			r1.Best.ObjectiveScore, r1.KeptCount, r2.Best.ObjectiveScore, r2.KeptCount)
	}
	if r1.Best.ObjectiveScore > r1.Baseline.ObjectiveScore {
		t.Fatalf("best score %.6f worse than baseline %.6f", r1.Best.ObjectiveScore, r1.Baseline.ObjectiveScore)
	}
	if len(r1.Best.Violations) != 0 {
		t.Fatalf("best policy has violations: %v", r1.Best.Violations)
	}

	// VerifyCandidate rejection prevents promotion.
	rejectCfg := cfg
	rejectCfg.VerifyCandidate = func(_ ilb.PolicyConfig, _ ilbsim.SuiteResult, _ []ilbsim.ScenarioResult) error {
		return errors.New("benchmark regressed")
	}
	rReject, err := ilbopt.Optimize(ilbsim.DefaultPolicy(), rejectCfg)
	if err != nil {
		t.Fatalf("Optimize with rejecting verifier failed: %v", err)
	}
	if rReject.KeptCount != 0 {
		t.Fatalf("expected 0 kept candidates when verifier rejects all, got %d", rReject.KeptCount)
	}
	if rReject.Best.Iteration != 0 {
		t.Fatalf("expected best to remain baseline (iter 0), got iter %d", rReject.Best.Iteration)
	}
}

func TestOptimizeRejectsBaselineWithInvariantOrScenarioViolations(t *testing.T) {
	cfg := ilbopt.DefaultConfig()
	cfg.Iterations = 0

	// Precomputed baseline with non-safety invariant/scenario violation must fail.
	baseEval, err := ilbopt.Evaluate(ilbsim.DefaultPolicy(), cfg.Objective)
	if err != nil {
		t.Fatalf("Evaluate failed: %v", err)
	}
	baseEval.Violations = []string{"scenario psi_staleness: step 0 fresh window rejected"}
	cfg.Baseline = &baseEval
	if _, err := ilbopt.Optimize(ilbsim.DefaultPolicy(), cfg); err == nil {
		t.Fatal("expected Optimize to reject baseline with invariant/scenario violations")
	}
}

func TestOptimizeValidationErrors(t *testing.T) {
	badPol := ilbsim.DefaultPolicy()
	badPol.EWMADecay = 1.5
	if _, err := ilbopt.Optimize(badPol, ilbopt.DefaultConfig()); err == nil {
		t.Fatal("expected error for invalid initial policy")
	}

	unsafePol := ilbsim.DefaultPolicy()
	unsafePol.PSILimits = ilb.PSILimits{}
	if _, err := ilbopt.Optimize(unsafePol, ilbopt.DefaultConfig()); err == nil {
		t.Fatal("expected error for unsafe baseline policy")
	}

	badCfg := ilbopt.DefaultConfig()
	badCfg.Iterations = -1
	if _, err := ilbopt.Optimize(ilbsim.DefaultPolicy(), badCfg); err == nil {
		t.Fatal("expected error for negative iterations")
	}

	badScale := ilbopt.DefaultConfig()
	badScale.StepScale = 0
	if _, err := ilbopt.Optimize(ilbsim.DefaultPolicy(), badScale); err == nil {
		t.Fatal("expected error for zero step scale")
	}

	tooLargeScale := ilbopt.DefaultConfig()
	tooLargeScale.StepScale = 1.5
	if _, err := ilbopt.Optimize(ilbsim.DefaultPolicy(), tooLargeScale); err == nil {
		t.Fatal("expected error for step scale > 1")
	}
}

func TestOptimizeRejectsInvalidOrMismatchedPrecomputedBaseline(t *testing.T) {
	initial := ilbsim.DefaultPolicy()
	cfg := ilbopt.DefaultConfig()
	cfg.Iterations = 0

	t.Run("empty_baseline_rejected", func(t *testing.T) {
		c := cfg
		empty := ilbopt.Evaluation{}
		c.Baseline = &empty
		if _, err := ilbopt.Optimize(initial, c); err == nil {
			t.Fatal("expected Optimize to reject empty precomputed baseline")
		}
	})

	t.Run("different_policy_baseline_rejected", func(t *testing.T) {
		other := initial
		other.UCB1Mu += 0.1
		otherEval, err := ilbopt.Evaluate(other, cfg.Objective)
		if err != nil {
			t.Fatalf("Evaluate failed: %v", err)
		}
		c := cfg
		c.Baseline = &otherEval
		if _, err := ilbopt.Optimize(initial, c); err == nil {
			t.Fatal("expected Optimize to reject precomputed baseline from different policy")
		}
	})

	t.Run("different_objective_baseline_rejected", func(t *testing.T) {
		otherObj := cfg.Objective
		otherObj.Scaling.RefMeanLatencyMs = 50
		otherEval, err := ilbopt.Evaluate(initial, otherObj)
		if err != nil {
			t.Fatalf("Evaluate failed: %v", err)
		}
		c := cfg
		c.Baseline = &otherEval
		if _, err := ilbopt.Optimize(initial, c); err == nil {
			t.Fatal("expected Optimize to reject precomputed baseline from different objective")
		}
	})

	t.Run("missing_scenarios_baseline_rejected", func(t *testing.T) {
		baseEval, err := ilbopt.Evaluate(initial, cfg.Objective)
		if err != nil {
			t.Fatalf("Evaluate failed: %v", err)
		}
		baseEval.Scenarios = nil
		c := cfg
		c.Baseline = &baseEval
		if _, err := ilbopt.Optimize(initial, c); err == nil {
			t.Fatal("expected Optimize to reject precomputed baseline without scenarios")
		}
	})

	t.Run("tampered_score_recomputed", func(t *testing.T) {
		baseEval, err := ilbopt.Evaluate(initial, cfg.Objective)
		if err != nil {
			t.Fatalf("Evaluate failed: %v", err)
		}
		expected := baseEval.ObjectiveScore
		baseEval.ObjectiveScore = 0
		c := cfg
		c.Baseline = &baseEval
		res, err := ilbopt.Optimize(initial, c)
		if err != nil {
			t.Fatalf("Optimize with recomputable baseline failed: %v", err)
		}
		if res.Baseline.ObjectiveScore != expected {
			t.Fatalf("got baseline score %v, want recomputed %v", res.Baseline.ObjectiveScore, expected)
		}
	})
}
