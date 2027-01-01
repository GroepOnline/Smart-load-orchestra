package ilbopt

import (
	"context"
	"encoding/binary"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"reflect"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbsim"
)

// Decision constants recorded for each optimization iteration.
const (
	DecisionBaseline = "baseline"
	DecisionKeep     = "keep"
	DecisionRevert   = "revert"
)

// Evaluation holds the simulation, scenario, violation, and objective score
// results for a single policy evaluation.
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

// DefaultConfig returns the Class-C default configuration for a deterministic
// policy sweep, loaded from configs/ilb-optimizer.json.
func DefaultConfig() Config {
	return mustDefaultConfig()
}

// IterationResult captures the full evaluation and keep/revert decision for
// one iteration (iteration 0 is the baseline policy).
type IterationResult struct {
	Iteration      int
	Decision       string
	Mutation       string
	Reason         string
	Policy         ilb.PolicyConfig
	Suite          ilbsim.SuiteResult
	Scenarios      []ilbsim.ScenarioResult
	Replay         *ilbsim.ReplayResult
	ObjectiveScore float64
	BestScore      float64
	Violations     []string
}

// Result summarizes a completed policy optimization sweep.
type Result struct {
	Baseline      IterationResult
	Best          IterationResult
	History       []IterationResult
	KeptCount     int
	RevertedCount int
}

// Validate checks optimizer configuration before running a sweep.
func (c Config) Validate() error {
	if c.Iterations < 0 {
		return fmt.Errorf("iterations must be >= 0, got %d", c.Iterations)
	}
	if c.StepScale <= 0 || c.StepScale > 1 || math.IsNaN(c.StepScale) || math.IsInf(c.StepScale, 0) {
		return fmt.Errorf("step_scale must be finite and in (0, 1], got %v", c.StepScale)
	}
	if c.MinImprovement < 0 || math.IsNaN(c.MinImprovement) || math.IsInf(c.MinImprovement, 0) {
		return fmt.Errorf("min_improvement must be finite and >= 0, got %v", c.MinImprovement)
	}
	if err := validateReplayWeight(c.ReplayWeight); err != nil {
		return err
	}
	if err := c.Objective.Validate(); err != nil {
		return err
	}
	return c.Bounds.Validate()
}

func newOptimizerRNG(seed uint64) *rand.Rand {
	var key [32]byte
	binary.LittleEndian.PutUint64(key[0:8], seed)
	key[31] = 0x5d
	return rand.New(rand.NewChaCha8(key)) //nolint:gosec // deterministic non-cryptographic simulation PRNG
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

// Evaluate runs the 10-seed simulator suite and extended scenarios for pol,
// collecting all invariant/scenario violations and computing the composite
// objective score under obj.
func Evaluate(pol ilb.PolicyConfig, obj ObjectiveConfig) (Evaluation, error) {
	suite, err := ilbsim.RunAll(pol)
	if err != nil {
		return Evaluation{}, fmt.Errorf("run simulation: %w", err)
	}
	scenarios, err := ilbsim.RunScenarios(pol)
	if err != nil {
		return Evaluation{}, fmt.Errorf("run scenarios: %w", err)
	}
	var violations []string
	violations = append(violations, ilbsim.CheckSuite(suite)...)
	violations = append(violations, scenarioViolations(scenarios)...)
	return Evaluation{
		Policy:         ClonePolicy(pol),
		Objective:      obj,
		Suite:          suite,
		Scenarios:      scenarios,
		ObjectiveScore: ScoreWithConfig(MetricsFromSuite(suite), obj),
		Violations:     violations,
	}, nil
}

func policiesEqual(a, b ilb.PolicyConfig) bool {
	if !maps.Equal(a.SourceClassCaps, b.SourceClassCaps) {
		return false
	}
	a.SourceClassCaps = nil
	b.SourceClassCaps = nil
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
		var violations []string
		violations = append(violations, ilbsim.CheckSuite(eval.Suite)...)
		violations = append(violations, scenarioViolations(eval.Scenarios)...)
		if eval.Replay != nil {
			for _, v := range eval.Replay.Violations {
				violations = append(violations, "replay: "+v)
			}
		}
		eval.Violations = violations
	}
	return eval, nil
}

func resolveBaseline(initial ilb.PolicyConfig, cfg Config) (Evaluation, error) {
	var eval Evaluation
	if cfg.Baseline != nil {
		var err error
		eval, err = validatePrecomputedBaseline(initial, cfg, *cfg.Baseline)
		if err != nil {
			return Evaluation{}, err
		}
	} else {
		var err error
		eval, err = EvaluateWithReplay(initial, cfg.Objective, cfg.ReplayBundle, cfg.ReplayWeight)
		if err != nil {
			return Evaluation{}, fmt.Errorf("evaluate baseline: %w", err)
		}
	}
	if safety := suiteSafetyViolations(eval.Suite); safety > 0 {
		msg := "safety violation"
		if len(eval.Violations) > 0 {
			msg = eval.Violations[0]
		}
		return Evaluation{}, fmt.Errorf("baseline policy failed safety gate (%d violation(s)): %s", safety, msg)
	}
	if len(eval.Violations) > 0 {
		return Evaluation{}, fmt.Errorf("baseline policy failed invariant/scenario gate (%d violation(s)): %s",
			len(eval.Violations), eval.Violations[0])
	}
	return eval, nil
}

func decideCandidate(
	iter int,
	mutation string,
	candPol ilb.PolicyConfig,
	eval Evaluation,
	bestScore float64,
	bestViolations int,
	cfg Config,
) (IterationResult, bool) {
	item := IterationResult{
		Iteration:      iter,
		Decision:       DecisionRevert,
		Mutation:       mutation,
		Policy:         candPol,
		Suite:          eval.Suite,
		Scenarios:      eval.Scenarios,
		Replay:         eval.Replay,
		ObjectiveScore: eval.ObjectiveScore,
		BestScore:      bestScore,
		Violations:     eval.Violations,
	}
	if len(eval.Violations) > 0 {
		item.Reason = fmt.Sprintf("gate failed (%d violation(s)): %s", len(eval.Violations), eval.Violations[0])
		return item, false
	}
	if len(eval.Violations) > bestViolations || eval.ObjectiveScore >= bestScore-cfg.MinImprovement {
		item.Reason = fmt.Sprintf("no improvement (%.6f vs best %.6f)", eval.ObjectiveScore, bestScore)
		return item, false
	}
	if cfg.VerifyCandidate != nil {
		if verifyErr := cfg.VerifyCandidate(candPol, eval.Suite, eval.Scenarios); verifyErr != nil {
			item.Reason = fmt.Sprintf("verification rejected: %v", verifyErr)
			return item, false
		}
	}
	item.Decision = DecisionKeep
	item.Reason = fmt.Sprintf("improved objective %.6f -> %.6f", bestScore, eval.ObjectiveScore)
	item.BestScore = eval.ObjectiveScore
	return item, true
}

// Optimize executes a deterministic bounded search over ILB policy parameters,
// enforcing safety, invariant, extended scenario, and optional external gates
// before promoting any candidate.
func Optimize(initial ilb.PolicyConfig, cfg Config) (Result, error) {
	return OptimizeContext(context.Background(), initial, cfg)
}

// OptimizeContext executes Optimize while honoring ctx cancellation or deadline
// between baseline and candidate iterations so background workers can enforce
// strict wall-clock CPU budgets.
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

	baseline := IterationResult{
		Iteration:      0,
		Decision:       DecisionBaseline,
		Mutation:       "initial",
		Reason:         "baseline verified",
		Policy:         ClonePolicy(initial),
		Suite:          baseEval.Suite,
		Scenarios:      baseEval.Scenarios,
		Replay:         baseEval.Replay,
		ObjectiveScore: baseEval.ObjectiveScore,
		BestScore:      baseEval.ObjectiveScore,
		Violations:     baseEval.Violations,
	}

	res := Result{
		Baseline: baseline,
		Best:     baseline,
		History:  make([]IterationResult, 0, cfg.Iterations+1),
	}
	res.History = append(res.History, baseline)

	bestScore := baseline.ObjectiveScore
	bestViolations := len(baseline.Violations)
	rng := newOptimizerRNG(cfg.Seed)

	for iter := 1; iter <= cfg.Iterations; iter++ {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		candPol, mutation, mutErr := Mutate(res.Best.Policy, rng, cfg.Bounds, cfg.StepScale)
		if mutErr != nil {
			return Result{}, fmt.Errorf("iteration %d mutation: %w", iter, mutErr)
		}
		eval, evalErr := EvaluateWithReplay(candPol, cfg.Objective, cfg.ReplayBundle, cfg.ReplayWeight)
		if evalErr != nil {
			return Result{}, fmt.Errorf("iteration %d evaluation: %w", iter, evalErr)
		}
		item, kept := decideCandidate(iter, mutation, candPol, eval, bestScore, bestViolations, cfg)
		if kept {
			bestScore = item.ObjectiveScore
			bestViolations = len(item.Violations)
			res.Best = item
			res.KeptCount++
		} else {
			res.RevertedCount++
		}
		res.History = append(res.History, item)
	}

	return res, nil
}
