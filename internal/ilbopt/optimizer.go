package ilbopt

import (
	"context"
	"fmt"
	"maps"
	"reflect"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilboptcore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbsim"
)

// Decision constants recorded for each optimization iteration.
const (
	DecisionBaseline = ilboptcore.DecisionBaseline
	DecisionKeep     = ilboptcore.DecisionKeep
	DecisionRevert   = ilboptcore.DecisionRevert
)

// Evaluation holds simulation, scenario, replay, violation, and score results.
type Evaluation struct {
	Policy         ilb.PolicyConfig
	Objective      ObjectiveConfig
	Suite          ilbsim.SuiteResult
	Scenarios      []ilbsim.ScenarioResult
	Replay         *ilbsim.ReplayResult
	ObjectiveScore float64
	Violations     []string
}

// Config controls the native Go policy optimization sweep.
type Config struct {
	Iterations      int
	Seed            uint64
	StepScale       float64
	MinImprovement  float64
	Objective       ObjectiveConfig
	Bounds          SearchBounds
	Baseline        *Evaluation
	ReplayBundle    *ilbsim.ReplayBundle
	ReplayWeight    float64
	VerifyCandidate func(pol ilb.PolicyConfig, suite ilbsim.SuiteResult, scenarios []ilbsim.ScenarioResult) error
}

// DefaultConfig returns the Class-C default configuration from configs/ilb-optimizer.json.
func DefaultConfig() Config { return mustDefaultConfig() }

// IterationResult captures the full evaluation and keep/revert decision for one iteration.
type IterationResult struct {
	Iteration                  int
	Decision, Mutation, Reason string
	Policy                     ilb.PolicyConfig
	Suite                      ilbsim.SuiteResult
	Scenarios                  []ilbsim.ScenarioResult
	Replay                     *ilbsim.ReplayResult
	ObjectiveScore, BestScore  float64
	Violations                 []string
}

// Result summarizes a completed policy optimization sweep.
type Result struct {
	Baseline, Best           IterationResult
	History                  []IterationResult
	KeptCount, RevertedCount int
}

// Validate checks optimizer configuration before running a sweep.
func (c Config) Validate() error {
	if err := ilboptcore.ValidateSearchParams(c.Iterations, c.StepScale, c.MinImprovement); err != nil {
		return err
	}
	if err := validateReplayWeight(c.ReplayWeight); err != nil {
		return err
	}
	if err := c.Objective.Validate(); err != nil {
		return err
	}
	return c.Bounds.Validate()
}

func suiteSafetyViolations(suite ilbsim.SuiteResult) int {
	total := 0
	for _, s := range suite.Seeds {
		total += s.Stats.SafetyViolations()
	}
	return total
}

func scenarioViolations(scenarios []ilbsim.ScenarioResult) []string {
	var violations []string
	for _, sc := range scenarios {
		for _, v := range sc.Violations {
			violations = append(violations, fmt.Sprintf("scenario %s: %s", sc.Name, v))
		}
	}
	return violations
}

// Evaluate runs the 10-seed simulator suite and extended scenarios for pol.
func Evaluate(pol ilb.PolicyConfig, obj ObjectiveConfig) (Evaluation, error) {
	suite, err := ilbsim.RunAll(pol)
	if err != nil {
		return Evaluation{}, fmt.Errorf("run simulation: %w", err)
	}
	scenarios, err := ilbsim.RunScenarios(pol)
	if err != nil {
		return Evaluation{}, fmt.Errorf("run scenarios: %w", err)
	}
	violations := append(ilbsim.CheckSuite(suite), scenarioViolations(scenarios)...)
	return Evaluation{
		Policy: ClonePolicy(pol), Objective: obj, Suite: suite, Scenarios: scenarios,
		ObjectiveScore: ScoreWithConfig(MetricsFromSuite(suite), obj), Violations: violations,
	}, nil
}

func policiesEqual(a, b ilb.PolicyConfig) bool {
	if !maps.Equal(a.SourceClassCaps, b.SourceClassCaps) {
		return false
	}
	a.SourceClassCaps, b.SourceClassCaps = nil, nil
	return reflect.DeepEqual(a, b)
}

func validatePrecomputedBaseline(initial ilb.PolicyConfig, cfg Config, eval Evaluation) (Evaluation, error) {
	if len(eval.Suite.Seeds) != ilbsim.SeedCount {
		return Evaluation{}, fmt.Errorf("precomputed baseline has %d seed(s), want %d", len(eval.Suite.Seeds), ilbsim.SeedCount)
	}
	if len(eval.Scenarios) == 0 {
		return Evaluation{}, fmt.Errorf("precomputed baseline has no scenario results")
	}
	if !policiesEqual(eval.Policy, initial) {
		return Evaluation{}, fmt.Errorf("precomputed baseline policy does not match initial policy")
	}
	if eval.Objective != cfg.Objective {
		return Evaluation{}, fmt.Errorf("precomputed baseline objective does not match optimizer objective")
	}
	eval.ObjectiveScore = ScoreWithConfig(MetricsFromSuite(eval.Suite), cfg.Objective)
	if cfg.ReplayBundle != nil && eval.Replay != nil {
		replayScore := ScoreWithConfig(MetricsFromReplay(*eval.Replay), cfg.Objective)
		eval.ObjectiveScore = BlendObjectiveScore(eval.ObjectiveScore, replayScore, effectiveReplayWeight(cfg.ReplayBundle, cfg.ReplayWeight))
	}
	if len(eval.Violations) == 0 {
		eval.Violations = append(ilbsim.CheckSuite(eval.Suite), scenarioViolations(eval.Scenarios)...)
		if eval.Replay != nil {
			for _, v := range eval.Replay.Violations {
				eval.Violations = append(eval.Violations, "replay: "+v)
			}
		}
	}
	return eval, nil
}

func resolveBaseline(initial ilb.PolicyConfig, cfg Config) (Evaluation, error) {
	var (
		eval Evaluation
		err  error
	)
	if cfg.Baseline != nil {
		eval, err = validatePrecomputedBaseline(initial, cfg, *cfg.Baseline)
	} else {
		eval, err = EvaluateWithReplay(initial, cfg.Objective, cfg.ReplayBundle, cfg.ReplayWeight)
		if err != nil {
			err = fmt.Errorf("evaluate baseline: %w", err)
		}
	}
	if err != nil {
		return Evaluation{}, err
	}
	if safety := suiteSafetyViolations(eval.Suite); safety > 0 {
		msg := "safety violation"
		if len(eval.Violations) > 0 {
			msg = eval.Violations[0]
		}
		return Evaluation{}, fmt.Errorf("baseline policy failed safety gate (%d violation(s)): %s", safety, msg)
	}
	if len(eval.Violations) > 0 {
		return Evaluation{}, fmt.Errorf("baseline policy failed invariant/scenario gate (%d violation(s)): %s", len(eval.Violations), eval.Violations[0])
	}
	return eval, nil
}

func stepToIterationResult(step ilboptcore.ClimbStep[Evaluation]) IterationResult {
	return IterationResult{
		Iteration: step.Iteration, Decision: step.Decision, Mutation: step.Mutation, Reason: step.Reason,
		Policy: step.Policy, Suite: step.Data.Suite, Scenarios: step.Data.Scenarios, Replay: step.Data.Replay,
		ObjectiveScore: step.Score, BestScore: step.BestScore, Violations: step.Violations,
	}
}

// Optimize executes a deterministic bounded search over ILB policy parameters.
func Optimize(initial ilb.PolicyConfig, cfg Config) (Result, error) {
	return OptimizeContext(context.Background(), initial, cfg)
}

// OptimizeContext executes Optimize while honoring ctx cancellation between iterations.
func OptimizeContext(ctx context.Context, initial ilb.PolicyConfig, cfg Config) (Result, error) {
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	if err := initial.Validate(); err != nil {
		return Result{}, fmt.Errorf("invalid initial policy: %w", err)
	}
	if err := cfg.Validate(); err != nil {
		return Result{}, fmt.Errorf("invalid optimizer config: %w", err)
	}
	if err := cfg.Bounds.ValidatePolicy(initial); err != nil {
		return Result{}, fmt.Errorf("initial policy outside search bounds: %w", err)
	}
	baseEval, err := resolveBaseline(initial, cfg)
	if err != nil {
		return Result{}, err
	}
	var verify func(ilb.PolicyConfig, ilboptcore.EvalOutcome[Evaluation]) error
	if cfg.VerifyCandidate != nil {
		verify = func(pol ilb.PolicyConfig, eval ilboptcore.EvalOutcome[Evaluation]) error {
			return cfg.VerifyCandidate(pol, eval.Data.Suite, eval.Data.Scenarios)
		}
	}
	climbRes, err := ilboptcore.HillClimb(ctx, initial, ilboptcore.ClimbConfig[Evaluation]{
		Iterations: cfg.Iterations, Seed: cfg.Seed, StepScale: cfg.StepScale, MinImprovement: cfg.MinImprovement,
		Bounds: cfg.Bounds, RecordHistory: true, Verify: verify,
		Baseline: &ilboptcore.EvalOutcome[Evaluation]{Score: baseEval.ObjectiveScore, Violations: baseEval.Violations, Data: baseEval},
		Evaluate: func(pol ilb.PolicyConfig) (ilboptcore.EvalOutcome[Evaluation], error) {
			eval, evalErr := EvaluateWithReplay(pol, cfg.Objective, cfg.ReplayBundle, cfg.ReplayWeight)
			if evalErr != nil {
				return ilboptcore.EvalOutcome[Evaluation]{}, evalErr
			}
			return ilboptcore.EvalOutcome[Evaluation]{Score: eval.ObjectiveScore, Violations: eval.Violations, Data: eval}, nil
		},
	})
	out := Result{
		Baseline: stepToIterationResult(climbRes.Baseline), Best: stepToIterationResult(climbRes.Best),
		History: make([]IterationResult, len(climbRes.History)), KeptCount: climbRes.KeptCount, RevertedCount: climbRes.RevertedCount,
	}
	for i, step := range climbRes.History {
		out.History[i] = stepToIterationResult(step)
	}
	return out, err
}
