package ilbopt

import (
	"fmt"
	"io"
	"math"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilboptcore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbreplay"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbsim"
)

const defaultReplayWeight = 0.5

// LoadReplayBundle parses and validates an anonymized JSONL replay bundle from r.
func LoadReplayBundle(r io.Reader) (*ilbsim.ReplayBundle, error) {
	bundle, err := ilbreplay.LoadBundle(r)
	if err != nil {
		return nil, err
	}
	return &bundle, nil
}

// HasSafetyViolations reports whether an optimization iteration recorded any violation.
func HasSafetyViolations(item IterationResult) bool {
	if len(item.Violations) > 0 || suiteSafetyViolations(item.Suite) > 0 {
		return true
	}
	return item.Replay != nil && len(item.Replay.Violations) > 0
}

// MetricsFromReplay builds objective Metrics from a ReplayResult, propagating computed DegradedRatio.
func MetricsFromReplay(res ilbsim.ReplayResult) Metrics {
	o, decisions := res.Outcomes, res.Outcomes.Count
	if decisions <= 0 {
		decisions = res.Decisions
	}
	degradedRatio := res.DegradedRatio
	if degradedRatio == 0 {
		if total := res.Decisions + res.Admissions + res.DeadSelectors; total > 0 {
			degradedRatio = float64(res.Admissions+res.DeadSelectors) / float64(total)
		}
	}
	return Metrics{
		MeanLatencyMs: o.MeanLatencyMs, P95LatencyMs: float64(o.P95LatencyMs), FailureRate: o.FailureRate,
		DegradedRatio: degradedRatio, TotalCost: o.TotalCost, Decisions: decisions,
	}
}

// BlendObjectiveScore combines synthetic suite score and replay bundle score FMA-safely.
func BlendObjectiveScore(suiteScore, replayScore, replayWeight float64) float64 {
	return ilboptcore.BlendObjectiveScore(suiteScore, replayScore, replayWeight)
}

func validateReplayWeight(w float64) error {
	if math.IsNaN(w) || math.IsInf(w, 0) || w < 0 || w > 1 {
		return fmt.Errorf("replay_weight must be finite and in [0, 1], got %v", w)
	}
	return nil
}

func effectiveReplayWeight(bundle *ilbsim.ReplayBundle, configured float64) float64 {
	if bundle == nil {
		return 0
	}
	if configured <= 0 {
		return defaultReplayWeight
	}
	return configured
}

// EvaluateWithReplay runs the 10-seed simulator suite, extended scenarios, and optional replay.
func EvaluateWithReplay(pol ilb.PolicyConfig, obj ObjectiveConfig, bundle *ilbsim.ReplayBundle, replayWeight float64) (Evaluation, error) {
	if err := validateReplayWeight(replayWeight); err != nil {
		return Evaluation{}, err
	}
	eval, err := Evaluate(pol, obj)
	if err != nil || bundle == nil {
		return eval, err
	}
	replayRes, err := ilbsim.RunReplay(pol, *bundle)
	if err != nil {
		return Evaluation{}, fmt.Errorf("run replay: %w", err)
	}
	for _, v := range replayRes.Violations {
		eval.Violations = append(eval.Violations, "replay: "+v)
	}
	replayScore := ScoreWithConfig(MetricsFromReplay(replayRes), obj)
	eval.Replay = &replayRes
	eval.ObjectiveScore = BlendObjectiveScore(eval.ObjectiveScore, replayScore, effectiveReplayWeight(bundle, replayWeight))
	return eval, nil
}
