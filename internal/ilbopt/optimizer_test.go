package ilbopt_test

import (
	"errors"
	"math/rand/v2"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbopt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbsim"
)

func TestScoreMonotonicityAndWeightsValidation(t *testing.T) {
	w := ilbopt.DefaultObjectiveWeights()
	if err := w.Validate(); err != nil {
		t.Fatalf("DefaultObjectiveWeights invalid: %v", err)
	}
	if err := (ilbopt.ObjectiveWeights{}).Validate(); err == nil {
		t.Fatal("expected zero weights to fail validation")
	}
	bad := w
	bad.Cost = -1
	if err := bad.Validate(); err == nil {
		t.Fatal("expected negative weight to fail validation")
	}

	base := ilbopt.Metrics{
		MeanLatencyMs: 60,
		P95LatencyMs:  100,
		FailureRate:   0.02,
		DegradedRatio: 0.10,
		TotalCost:     500_000_000,
		Decisions:     1000,
	}
	baseScore := ilbopt.Score(base, w)

	worseLat := base
	worseLat.MeanLatencyMs = 80
	if ilbopt.Score(worseLat, w) <= baseScore {
		t.Fatal("expected higher mean latency to produce worse (higher) score")
	}

	worseFail := base
	worseFail.FailureRate = 0.05
	if ilbopt.Score(worseFail, w) <= baseScore {
		t.Fatal("expected higher failure rate to produce worse (higher) score")
	}

	worseDeg := base
	worseDeg.DegradedRatio = 0.25
	if ilbopt.Score(worseDeg, w) <= baseScore {
		t.Fatal("expected higher degraded ratio to produce worse (higher) score")
	}

	worseCost := base
	worseCost.TotalCost = 700_000_000
	if ilbopt.Score(worseCost, w) <= baseScore {
		t.Fatal("expected higher total cost to produce worse (higher) score")
	}
}

func TestMutateRespectsBoundsAndPreservesSafetyLimits(t *testing.T) {
	base := ilbsim.DefaultPolicy()
	bounds := ilbopt.DefaultSearchBounds()
	var key [32]byte
	key[0] = 7
	rng := rand.New(rand.NewChaCha8(key))

	for range 30 {
		cand, desc, err := ilbopt.Mutate(base, rng, bounds, 0.5)
		if err != nil {
			t.Fatalf("Mutate failed: %v", err)
		}
		if desc == "" {
			t.Fatal("expected non-empty mutation description")
		}
		if cand.PSILimits != base.PSILimits {
			t.Fatalf("mutation altered PSILimits: got %+v want %+v", cand.PSILimits, base.PSILimits)
		}
		if cand.MaxErrorStreak != base.MaxErrorStreak || cand.MinEstimatedUnits != base.MinEstimatedUnits {
			t.Fatal("mutation altered safety boundary fields")
		}
		if cand.EWMADecay < bounds.EWMADecay.Min || cand.EWMADecay > bounds.EWMADecay.Max {
			t.Fatalf("EWMADecay out of bounds: %v", cand.EWMADecay)
		}
		if cand.LatencySaturationMs < bounds.LatencySaturationMs.Min || cand.LatencySaturationMs > bounds.LatencySaturationMs.Max {
			t.Fatalf("LatencySaturationMs out of bounds: %d", cand.LatencySaturationMs)
		}
	}
}

func TestOptimizeDeterministicAndGatesPromotions(t *testing.T) {
	cfg := ilbopt.DefaultConfig()
	cfg.Iterations = 6
	cfg.Seed = 42

	r1, err := ilbopt.Optimize(ilbsim.DefaultPolicy(), cfg)
	if err != nil {
		t.Fatalf("Optimize run 1 failed: %v", err)
	}
	r2, err := ilbopt.Optimize(ilbsim.DefaultPolicy(), cfg)
	if err != nil {
		t.Fatalf("Optimize run 2 failed: %v", err)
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
	rejectCfg.VerifyCandidate = func(_ ilb.PolicyConfig, _ ilbsim.SuiteResult, _ ilbsim.ExtendedScenarioResult) error {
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
}
