package ilboptcore

import (
	"context"
	"errors"
	"fmt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

// Decision constants recorded for each optimization iteration.
const (
	DecisionBaseline = "baseline"
	DecisionKeep     = "keep"
	DecisionRevert   = "revert"
)

// EvalOutcome captures score, violations, and caller payload for one policy.
type EvalOutcome[T any] struct {
	Score      float64
	Violations []string
	Data       T
}

// ClimbStep captures one iteration's decision and evaluation details.
type ClimbStep[T any] struct {
	Iteration                  int
	Decision, Mutation, Reason string
	Policy                     ilb.PolicyConfig
	Score, BestScore           float64
	Violations                 []string
	Data                       T
}

// ClimbConfig configures a deterministic bounded hill-climbing search.
type ClimbConfig[T any] struct {
	Iterations     int
	Seed           uint64
	StepScale      float64
	MinImprovement float64
	Bounds         SearchBounds
	Evaluate       func(pol ilb.PolicyConfig) (EvalOutcome[T], error)
	Verify         func(pol ilb.PolicyConfig, eval EvalOutcome[T]) error
	Baseline       *EvalOutcome[T]
	RecordHistory  bool
}

// ClimbResult summarizes a completed deterministic hill-climbing search.
type ClimbResult[T any] struct {
	Baseline, Best                          ClimbStep[T]
	History                                 []ClimbStep[T]
	IterationsRun, KeptCount, RevertedCount int
}

// HillClimb executes a deterministic, context-bounded hill-climbing pass over
// tunable ILB policy parameters using ChaCha8 mutation and caller evaluation.
func HillClimb[T any](ctx context.Context, initial ilb.PolicyConfig, cfg ClimbConfig[T]) (ClimbResult[T], error) {
	if err := validateClimbInputs(ctx, initial, cfg); err != nil {
		return ClimbResult[T]{}, err
	}
	baseEval, err := resolveClimbBaseline(initial, cfg)
	if err != nil {
		return ClimbResult[T]{}, err
	}
	baseline := ClimbStep[T]{
		Iteration: 0, Decision: DecisionBaseline, Mutation: "initial", Reason: "baseline verified",
		Policy: ClonePolicy(initial), Score: baseEval.Score, BestScore: baseEval.Score,
		Violations: baseEval.Violations, Data: baseEval.Data,
	}
	res := ClimbResult[T]{Baseline: baseline, Best: baseline}
	if cfg.RecordHistory {
		res.History = append(make([]ClimbStep[T], 0, cfg.Iterations+1), baseline)
	}
	rng := NewSearchRNG(cfg.Seed)
	for iter := 1; iter <= cfg.Iterations; iter++ {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		candPol, mutation, mutErr := Mutate(res.Best.Policy, rng, cfg.Bounds, cfg.StepScale)
		if mutErr != nil {
			return ClimbResult[T]{}, fmt.Errorf("iteration %d mutation: %w", iter, mutErr)
		}
		eval, evalErr := cfg.Evaluate(candPol)
		if evalErr != nil {
			return ClimbResult[T]{}, fmt.Errorf("iteration %d evaluation: %w", iter, evalErr)
		}
		res.IterationsRun = iter
		step, kept := decideStep(iter, mutation, candPol, eval, res.Best.Score, len(res.Best.Violations), cfg)
		if kept {
			res.Best = step
			res.KeptCount++
		} else {
			res.RevertedCount++
		}
		if cfg.RecordHistory {
			res.History = append(res.History, step)
		}
	}
	return res, nil
}

func validateClimbInputs[T any](ctx context.Context, initial ilb.PolicyConfig, cfg ClimbConfig[T]) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if cfg.Evaluate == nil {
		return errors.New("ilboptcore: evaluate callback is required")
	}
	if err := initial.Validate(); err != nil {
		return fmt.Errorf("invalid initial policy: %w", err)
	}
	if err := ValidateSearchParams(cfg.Iterations, cfg.StepScale, cfg.MinImprovement); err != nil {
		return fmt.Errorf("invalid optimizer config: %w", err)
	}
	if err := cfg.Bounds.Validate(); err != nil {
		return fmt.Errorf("invalid optimizer config: %w", err)
	}
	if err := cfg.Bounds.ValidatePolicy(initial); err != nil {
		return fmt.Errorf("initial policy outside search bounds: %w", err)
	}
	return nil
}

func resolveClimbBaseline[T any](initial ilb.PolicyConfig, cfg ClimbConfig[T]) (EvalOutcome[T], error) {
	eval := EvalOutcome[T]{}
	if cfg.Baseline != nil {
		eval = *cfg.Baseline
	} else {
		var err error
		if eval, err = cfg.Evaluate(initial); err != nil {
			return EvalOutcome[T]{}, fmt.Errorf("evaluate baseline: %w", err)
		}
	}
	if len(eval.Violations) > 0 {
		return EvalOutcome[T]{}, fmt.Errorf("baseline policy failed safety gate (%d violation(s)): %s", len(eval.Violations), eval.Violations[0])
	}
	return eval, nil
}

func decideStep[T any](iter int, mutation string, candPol ilb.PolicyConfig, eval EvalOutcome[T], bestScore float64, bestViolations int, cfg ClimbConfig[T]) (ClimbStep[T], bool) {
	step := ClimbStep[T]{
		Iteration: iter, Decision: DecisionRevert, Mutation: mutation, Policy: candPol,
		Score: eval.Score, BestScore: bestScore, Violations: eval.Violations, Data: eval.Data,
	}
	if len(eval.Violations) > 0 {
		step.Reason = fmt.Sprintf("gate failed (%d violation(s)): %s", len(eval.Violations), eval.Violations[0])
		return step, false
	}
	if len(eval.Violations) > bestViolations || eval.Score >= bestScore-cfg.MinImprovement {
		step.Reason = fmt.Sprintf("no improvement (%.6f vs best %.6f)", eval.Score, bestScore)
		return step, false
	}
	if cfg.Verify != nil {
		if verifyErr := cfg.Verify(candPol, eval); verifyErr != nil {
			step.Reason = fmt.Sprintf("verification rejected: %v", verifyErr)
			return step, false
		}
	}
	step.Decision = DecisionKeep
	step.Reason = fmt.Sprintf("improved objective %.6f -> %.6f", bestScore, eval.Score)
	step.BestScore = eval.Score
	return step, true
}
