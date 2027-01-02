// Package ilbreplayopt provides a thin production control.ILBPolicyOptimizer
// adapter over internal/ilboptcore and internal/ilbreplay with zero dependency
// on the offline simulator (internal/ilbsim).
package ilbreplayopt

import (
	"bytes"
	"context"
	"io"

	"github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilboptcore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbreplay"
)

// Type aliases forwarding shared simulator-free configuration and replay types.
type (
	FloatBound       = ilboptcore.FloatRange
	Int64Bound       = ilboptcore.Int64Range
	Bounds           = ilboptcore.SearchBounds
	ObjectiveWeights = ilboptcore.ObjectiveWeights
	ObjectiveScaling = ilboptcore.ObjectiveScaling
	Objective        = ilboptcore.ObjectiveConfig
	Settings         = ilboptcore.Settings
	ReplayBundle     = ilbreplay.Bundle
)

// DefaultSettings returns the validated Class-C settings from configs/ilb-optimizer.json.
func DefaultSettings() Settings { return ilboptcore.DefaultSettings() }

// ParseSettings decodes and validates a JSON optimizer configuration document.
func ParseSettings(raw []byte) (Settings, error) { return ilboptcore.ParseSettings(raw) }

// LoadReplayBundle parses, validates, and deterministically sorts a JSONL replay bundle.
func LoadReplayBundle(r io.Reader) (ReplayBundle, error) { return ilbreplay.LoadBundle(r) }

// ReplayEvaluation summarizes one deterministic policy replay over a ReplayBundle.
type ReplayEvaluation struct {
	Decisions, Admissions, DeadSelectors, OfflineAssigns, PSIAssigns        int
	MeanLatencyMs, P95LatencyMs, FailureRate, DegradedRatio, ObjectiveScore float64
	TotalCost                                                               int64
	Violations                                                              []string
}

// OptimizeRequest configures one bounded replay-only policy optimization pass.
type OptimizeRequest struct {
	BasePolicy    ilb.PolicyConfig
	ReplayJSONL   []byte
	MaxIterations int
	Seed          uint64
	Settings      *Settings
}

// OptimizeResult summarizes the outcome of one bounded replay optimization pass.
type OptimizeResult struct {
	IterationsRun, KeptCount int
	BaselineScore, BestScore float64
	BestPolicy               ilb.PolicyConfig
	SafetyViolations         []string
}

// NewControlOptimizer returns a production control.ILBPolicyOptimizer backed by
// the pure replay-only optimizer (with zero dependency on internal/ilbsim).
func NewControlOptimizer() control.ILBPolicyOptimizer {
	return control.ILBPolicyOptimizerFunc(func(ctx context.Context, req control.ILBOptimizeRequest) (control.ILBOptimizeResult, error) {
		res, err := OptimizeContext(ctx, OptimizeRequest{
			BasePolicy: req.BasePolicy, ReplayJSONL: req.ReplayJSONL, MaxIterations: req.MaxIterations, Seed: req.Seed,
		})
		return control.ILBOptimizeResult{
			IterationsRun: res.IterationsRun, KeptCount: res.KeptCount, BaselineScore: res.BaselineScore,
			BestScore: res.BestScore, BestPolicy: res.BestPolicy, SafetyViolations: res.SafetyViolations,
		}, err
	})
}

// EvaluateReplay deterministically replays bundle under policy and computes composite score.
func EvaluateReplay(policy ilb.PolicyConfig, bundle ReplayBundle, obj Objective) (ReplayEvaluation, error) {
	res, err := ilbreplay.Run(policy, bundle, ilbreplay.RunOptions{})
	if err != nil {
		return ReplayEvaluation{}, err
	}
	decisions := res.Outcomes.Count
	if decisions <= 0 {
		decisions = res.Decisions
	}
	score := ilboptcore.ScoreWithConfig(ilboptcore.Metrics{
		MeanLatencyMs: res.Outcomes.MeanLatencyMs, P95LatencyMs: float64(res.Outcomes.P95LatencyMs),
		FailureRate: res.Outcomes.FailureRate, DegradedRatio: res.DegradedRatio,
		TotalCost: res.Outcomes.TotalCost, Decisions: decisions,
	}, obj)
	return ReplayEvaluation{
		Decisions: res.Decisions, Admissions: res.Admissions, DeadSelectors: res.DeadSelectors,
		OfflineAssigns: res.OfflineAssigns, PSIAssigns: res.PSIAssigns,
		MeanLatencyMs: res.Outcomes.MeanLatencyMs, P95LatencyMs: float64(res.Outcomes.P95LatencyMs),
		FailureRate: res.Outcomes.FailureRate, DegradedRatio: res.DegradedRatio,
		TotalCost: res.Outcomes.TotalCost, ObjectiveScore: score, Violations: res.Violations,
	}, nil
}

// OptimizeContext executes a deterministic, context-bounded hill-climbing pass over replay.
func OptimizeContext(ctx context.Context, req OptimizeRequest) (OptimizeResult, error) {
	settings := DefaultSettings()
	if req.Settings != nil {
		settings = *req.Settings
	}
	if err := settings.Validate(); err != nil {
		return OptimizeResult{}, err
	}
	bundle, err := LoadReplayBundle(bytes.NewReader(req.ReplayJSONL))
	if err != nil {
		return OptimizeResult{}, err
	}
	iterations, seed := req.MaxIterations, req.Seed
	if iterations <= 0 {
		iterations = settings.Iterations
	}
	if seed == 0 {
		seed = settings.Seed
	}
	climbRes, err := ilboptcore.HillClimb(ctx, req.BasePolicy, ilboptcore.ClimbConfig[struct{}]{
		Iterations: iterations, Seed: seed, StepScale: settings.StepScale, MinImprovement: settings.MinImprovement, Bounds: settings.Bounds,
		Evaluate: func(pol ilb.PolicyConfig) (ilboptcore.EvalOutcome[struct{}], error) {
			eval, evalErr := EvaluateReplay(pol, bundle, settings.Objective)
			if evalErr != nil {
				return ilboptcore.EvalOutcome[struct{}]{}, evalErr
			}
			return ilboptcore.EvalOutcome[struct{}]{Score: eval.ObjectiveScore, Violations: eval.Violations}, nil
		},
	})
	return OptimizeResult{
		IterationsRun: climbRes.IterationsRun, KeptCount: climbRes.KeptCount,
		BaselineScore: climbRes.Baseline.Score, BestScore: climbRes.Best.Score, BestPolicy: climbRes.Best.Policy,
	}, err
}
