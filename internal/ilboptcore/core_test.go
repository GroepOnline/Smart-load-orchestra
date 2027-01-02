package ilboptcore_test

import (
	"context"
	"errors"
	"math"
	"path/filepath"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilboptcore"
)

func basePolicy() ilb.PolicyConfig {
	return ilb.PolicyConfig{
		EWMADecay:               0.85,
		PeakDecay:               0.95,
		UCB1Mu:                  0.7,
		DiscountGamma:           0.97,
		Weights:                 ilb.Weights{Fit: 0.5, Load: 0.5, Pressure: 1.2, Latency: 0.5, Health: 0.5, Cost: 1.2},
		PSILimits:               ilb.PSILimits{CPUAvg10: 80_000_000, MemoryAvg10: 85_000_000, IOAvg10: 90_000_000},
		MaxErrorStreak:          3,
		ErrorStreakCooldownMs:   3_000,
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

func TestSettingsAndScoring(t *testing.T) {
	cfgPath := filepath.Join("..", "..", "configs", "ilb-optimizer.json")
	loaded, err := ilboptcore.LoadSettings(cfgPath)
	if err != nil {
		t.Fatalf("LoadSettings: %v", err)
	}
	if loaded != ilboptcore.DefaultSettings() {
		t.Fatalf("loaded settings differ from embedded default")
	}
	if _, err := ilboptcore.LoadSettings(filepath.Join(t.TempDir(), "missing.json")); err == nil {
		t.Fatal("expected error for missing file")
	}
	if _, err := ilboptcore.ParseSettings([]byte(`{"schema_version":2}`)); err == nil {
		t.Fatal("expected error for bad schema_version")
	}
	if _, err := ilboptcore.ParseSettings([]byte(`{"schema_version":1}{}`)); err == nil {
		t.Fatal("expected error for trailing JSON")
	}

	m := ilboptcore.Metrics{
		MeanLatencyMs: 50,
		P95LatencyMs:  100,
		FailureRate:   0.05,
		DegradedRatio: 0.1,
		TotalCost:     200,
		Decisions:     10,
	}
	obj := ilboptcore.DefaultObjectiveConfig()
	if got, want := ilboptcore.Score(m, obj.Weights), ilboptcore.ScoreWithConfig(m, obj); got != want {
		t.Fatalf("Score=%v != ScoreWithConfig=%v", got, want)
	}
	if got := ilboptcore.BlendObjectiveScore(2.0, 4.0, 0); got != 2.0 {
		t.Fatalf("Blend(0)=%v, want 2.0", got)
	}
	if got := ilboptcore.BlendObjectiveScore(2.0, 4.0, 1); got != 4.0 {
		t.Fatalf("Blend(1)=%v, want 4.0", got)
	}
	if got := ilboptcore.BlendObjectiveScore(2.0, 4.0, 0.5); got != 3.0 {
		t.Fatalf("Blend(0.5)=%v, want 3.0", got)
	}
}

func TestMutateAndHillClimb(t *testing.T) {
	pol := basePolicy()
	bounds := ilboptcore.DefaultSearchBounds()
	cp := ilboptcore.ClonePolicy(pol)
	cp.SourceClassCaps["cron"] = 99
	if pol.SourceClassCaps["cron"] != 4 {
		t.Fatal("ClonePolicy aliased SourceClassCaps")
	}

	rng := ilboptcore.NewSearchRNG(7)
	cand, desc, err := ilboptcore.Mutate(pol, rng, bounds, 0.5)
	if err != nil || desc == "" {
		t.Fatalf("Mutate failed: err=%v desc=%q", err, desc)
	}
	if err := bounds.ValidatePolicy(cand); err != nil {
		t.Fatalf("mutated policy out of bounds: %v", err)
	}
	if _, _, err := ilboptcore.Mutate(pol, rng, bounds, math.NaN()); err == nil {
		t.Fatal("expected error for NaN stepScale")
	}

	scoreFn := func(p ilb.PolicyConfig) (ilboptcore.EvalOutcome[int], error) {
		return ilboptcore.EvalOutcome[int]{Score: p.Weights.Cost + p.UCB1Mu, Data: 1}, nil
	}
	cfg := ilboptcore.ClimbConfig[int]{
		Iterations:    10,
		Seed:          42,
		StepScale:     0.4,
		Bounds:        bounds,
		Evaluate:      scoreFn,
		RecordHistory: true,
	}
	r1, err := ilboptcore.HillClimb(context.Background(), pol, cfg)
	if err != nil {
		t.Fatalf("HillClimb 1: %v", err)
	}
	r2, err := ilboptcore.HillClimb(context.Background(), pol, cfg)
	if err != nil {
		t.Fatalf("HillClimb 2: %v", err)
	}
	if r1.Best.Score != r2.Best.Score || r1.KeptCount != r2.KeptCount || len(r1.History) != 11 {
		t.Fatalf("non-deterministic HillClimb: r1=%+v r2=%+v", r1, r2)
	}
	if r1.Best.Score >= r1.Baseline.Score {
		t.Fatalf("expected improvement, got baseline=%v best=%v", r1.Baseline.Score, r1.Best.Score)
	}

	// Verify rejection blocks promotion.
	cfg.Verify = func(_ ilb.PolicyConfig, _ ilboptcore.EvalOutcome[int]) error {
		return errors.New("rejected")
	}
	rej, err := ilboptcore.HillClimb(context.Background(), pol, cfg)
	if err != nil {
		t.Fatalf("HillClimb reject: %v", err)
	}
	if rej.KeptCount != 0 || rej.RevertedCount != 10 {
		t.Fatalf("expected all candidates reverted, got kept=%d reverted=%d", rej.KeptCount, rej.RevertedCount)
	}

	// Canceled context fails cleanly.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := ilboptcore.HillClimb(ctx, pol, cfg); err == nil {
		t.Fatal("expected error for canceled context")
	}

	// Cover additional Settings, SearchBounds, Objective, and HillClimb error branches.
	if err := (ilboptcore.ObjectiveWeights{}).Validate(); err == nil {
		t.Fatal("expected error for zero weights")
	}
	if err := (ilboptcore.ObjectiveWeights{MeanLatency: -1}).Validate(); err == nil {
		t.Fatal("expected error for negative weight")
	}
	if err := (ilboptcore.ObjectiveScaling{}).Validate(); err == nil {
		t.Fatal("expected error for zero scaling")
	}
	if err := ilboptcore.ValidateSearchParams(-1, 0.5, 0); err == nil {
		t.Fatal("expected error for negative iterations")
	}
	if err := ilboptcore.ValidateSearchParams(1, 0, 0); err == nil {
		t.Fatal("expected error for zero step_scale")
	}
	if err := ilboptcore.ValidateSearchParams(1, 0.5, -1); err == nil {
		t.Fatal("expected error for negative min_improvement")
	}
	badBounds := bounds
	badBounds.EWMADecay = ilboptcore.FloatRange{Min: 0.9, Max: 0.2}
	if err := badBounds.Validate(); err == nil {
		t.Fatal("expected error for inverted EWMADecay")
	}
	badBounds = bounds
	badBounds.EWMADecay = ilboptcore.FloatRange{Min: 0, Max: 0.9}
	if err := badBounds.Validate(); err == nil {
		t.Fatal("expected error for EWMADecay.Min == 0")
	}
	badBounds = bounds
	badBounds.Weight = ilboptcore.FloatRange{Min: -1, Max: 1}
	if err := badBounds.Validate(); err == nil {
		t.Fatal("expected error for negative Weight.Min")
	}
	badBounds = bounds
	badBounds.EWMADecay = ilboptcore.FloatRange{Min: 0.8, Max: 0.9}
	badBounds.PeakDecay = ilboptcore.FloatRange{Min: 0.5, Max: 0.7}
	if err := badBounds.Validate(); err == nil {
		t.Fatal("expected error for peak_decay.max < ewma_decay.min")
	}
	badBounds = bounds
	badBounds.LatencySaturationMs = ilboptcore.Int64Range{Min: 500, Max: 100}
	if err := badBounds.Validate(); err == nil {
		t.Fatal("expected error for inverted latency_saturation_ms")
	}
	oob := pol
	oob.LatencySaturationMs = bounds.LatencySaturationMs.Max + 1
	if err := bounds.ValidatePolicy(oob); err == nil {
		t.Fatal("expected error for out-of-bounds latency_saturation_ms")
	}
	if _, err := ilboptcore.HillClimb(context.Background(), pol, ilboptcore.ClimbConfig[int]{
		Iterations: 1, StepScale: 0.5, Bounds: bounds,
	}); err == nil {
		t.Fatal("expected error for nil Evaluate callback")
	}
	if _, err := ilboptcore.HillClimb(context.Background(), pol, ilboptcore.ClimbConfig[int]{
		Iterations: 1, StepScale: 0.5, Bounds: bounds,
		Baseline: &ilboptcore.EvalOutcome[int]{Violations: []string{"baseline failed"}},
		Evaluate: scoreFn,
	}); err == nil {
		t.Fatal("expected error for baseline with violations")
	}
}
