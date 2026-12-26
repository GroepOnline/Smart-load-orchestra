package ilbopt

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/rand/v2"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbsim"
)

// Decision constants recorded for each optimization iteration.
const (
	DecisionBaseline = "baseline"
	DecisionKeep     = "keep"
	DecisionRevert   = "revert"
)

// Config controls the native Go policy optimization sweep.
type Config struct {
	Iterations      int
	Seed            uint64
	StepScale       float64
	MinImprovement  float64
	Weights         ObjectiveWeights
	Bounds          SearchBounds
	VerifyCandidate func(pol ilb.PolicyConfig, suite ilbsim.SuiteResult, scenarios []ilbsim.ScenarioResult) error
}

// DefaultConfig returns sensible defaults for a deterministic policy sweep.
func DefaultConfig() Config {
	return Config{
		Iterations:     20,
		Seed:           1,
		StepScale:      0.25,
		MinImprovement: 1e-6,
		Weights:        DefaultObjectiveWeights(),
		Bounds:         DefaultSearchBounds(),
	}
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
	if c.StepScale <= 0 || math.IsNaN(c.StepScale) || math.IsInf(c.StepScale, 0) {
		return fmt.Errorf("step_scale must be finite and > 0, got %v", c.StepScale)
	}
	if c.MinImprovement < 0 || math.IsNaN(c.MinImprovement) || math.IsInf(c.MinImprovement, 0) {
		return fmt.Errorf("min_improvement must be finite and >= 0, got %v", c.MinImprovement)
	}
	return c.Weights.Validate()
}

func newOptimizerRNG(seed uint64) *rand.Rand {
	var key [32]byte
	binary.LittleEndian.PutUint64(key[0:8], seed)
	key[31] = 0x5d
	return rand.New(rand.NewChaCha8(key))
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

func evaluateCandidate(pol ilb.PolicyConfig, w ObjectiveWeights) (ilbsim.SuiteResult, []ilbsim.ScenarioResult, float64, []string, error) {
	suite, err := ilbsim.RunAll(pol)
	if err != nil {
		return ilbsim.SuiteResult{}, nil, 0, nil, fmt.Errorf("run simulation: %w", err)
	}
	scenarios, err := ilbsim.RunScenarios(pol)
	if err != nil {
		return ilbsim.SuiteResult{}, nil, 0, nil, fmt.Errorf("run scenarios: %w", err)
	}
	var violations []string
	violations = append(violations, ilbsim.CheckSuite(suite)...)
	violations = append(violations, scenarioViolations(scenarios)...)
	score := Score(MetricsFromSuite(suite), w)
	return suite, scenarios, score, violations, nil
}

// Optimize executes a deterministic bounded search over ILB policy parameters,
// enforcing safety, invariant, extended scenario, and optional external gates
// before promoting any candidate.
func Optimize(initial ilb.PolicyConfig, cfg Config) (Result, error) {
	if err := initial.Validate(); err != nil {
		return Result{}, fmt.Errorf("invalid initial policy: %w", err)
	}
	if err := cfg.Validate(); err != nil {
		return Result{}, fmt.Errorf("invalid optimizer config: %w", err)
	}

	baseSuite, baseScenarios, baseScore, baseViolations, err := evaluateCandidate(initial, cfg.Weights)
	if err != nil {
		return Result{}, fmt.Errorf("evaluate baseline: %w", err)
	}
	if safety := suiteSafetyViolations(baseSuite); safety > 0 {
		return Result{}, fmt.Errorf("baseline policy failed safety gate (%d violation(s)): %s", safety, baseViolations[0])
	}

	baseReason := "baseline verified"
	if len(baseViolations) > 0 {
		baseReason = fmt.Sprintf("baseline has %d invariant warning(s)", len(baseViolations))
	}
	baseline := IterationResult{
		Iteration:      0,
		Decision:       DecisionBaseline,
		Mutation:       "initial",
		Reason:         baseReason,
		Policy:         ClonePolicy(initial),
		Suite:          baseSuite,
		Scenarios:      baseScenarios,
		ObjectiveScore: baseScore,
		BestScore:      baseScore,
		Violations:     baseViolations,
	}

	res := Result{
		Baseline: baseline,
		Best:     baseline,
		History:  make([]IterationResult, 0, cfg.Iterations+1),
	}
	res.History = append(res.History, baseline)

	rng := newOptimizerRNG(cfg.Seed)
	for iter := 1; iter <= cfg.Iterations; iter++ {
		candPol, mutation, mutErr := Mutate(res.Best.Policy, rng, cfg.Bounds, cfg.StepScale)
		if mutErr != nil {
			return Result{}, fmt.Errorf("iteration %d mutation: %w", iter, mutErr)
		}
		suite, scenarios, score, violations, evalErr := evaluateCandidate(candPol, cfg.Weights)
		if evalErr != nil {
			return Result{}, fmt.Errorf("iteration %d evaluation: %w", iter, evalErr)
		}

		item := IterationResult{
			Iteration:      iter,
			Decision:       DecisionRevert,
			Mutation:       mutation,
			Policy:         candPol,
			Suite:          suite,
			Scenarios:      scenarios,
			ObjectiveScore: score,
			BestScore:      res.Best.ObjectiveScore,
			Violations:     violations,
		}

		improves := len(res.Best.Violations) > 0 || score < res.Best.ObjectiveScore-cfg.MinImprovement
		switch {
		case len(violations) > 0:
			item.Reason = fmt.Sprintf("gate failed (%d violation(s)): %s", len(violations), violations[0])
			res.RevertedCount++
		case !improves:
			item.Reason = fmt.Sprintf("no improvement (%.6f vs best %.6f)", score, res.Best.ObjectiveScore)
			res.RevertedCount++
		case cfg.VerifyCandidate != nil:
			if verifyErr := cfg.VerifyCandidate(candPol, suite, scenarios); verifyErr != nil {
				item.Reason = fmt.Sprintf("verification rejected: %v", verifyErr)
				res.RevertedCount++
			} else {
				item.Decision = DecisionKeep
				item.Reason = fmt.Sprintf("improved objective %.6f -> %.6f", res.Best.ObjectiveScore, score)
				item.BestScore = score
				res.Best = item
				res.KeptCount++
			}
		default:
			item.Decision = DecisionKeep
			item.Reason = fmt.Sprintf("improved objective %.6f -> %.6f", res.Best.ObjectiveScore, score)
			item.BestScore = score
			res.Best = item
			res.KeptCount++
		}

		res.History = append(res.History, item)
	}

	return res, nil
}
