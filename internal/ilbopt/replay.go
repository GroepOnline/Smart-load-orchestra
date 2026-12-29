package ilbopt

import (
	"fmt"
	"math"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbsim"
)

const defaultReplayWeight = 0.5

// MetricsFromReplay builds objective Metrics from a ReplayResult's outcome
// telemetry so production replay traces use the same normalization as synthetic suites.
func MetricsFromReplay(res ilbsim.ReplayResult) Metrics {
	o := res.Outcomes
	decisions := o.Count
	if decisions <= 0 {
		decisions = res.Decisions
	}
	return Metrics{
		MeanLatencyMs: o.MeanLatencyMs,
		P95LatencyMs:  float64(o.P95LatencyMs),
		FailureRate:   o.FailureRate,
		DegradedRatio: 0,
		TotalCost:     o.TotalCost,
		Decisions:     decisions,
	}
}

// BlendObjectiveScore combines synthetic suite score and replay bundle score
// using FMA-safe rounding so cross-architecture (amd64/arm64) results are bit-exact.
func BlendObjectiveScore(suiteScore, replayScore, replayWeight float64) float64 {
	if replayWeight <= 0 {
		return suiteScore
	}
	if replayWeight >= 1 {
		return replayScore
	}
	synthWeight := 1.0 - replayWeight
	synthPart := float64(synthWeight * suiteScore)
	replayPart := float64(replayWeight * replayScore)
	return synthPart + replayPart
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

// EvaluateWithReplay runs the 10-seed simulator suite, extended scenarios, and
// (when bundle != nil) production telemetry replay for pol, blending the
// composite objective score deterministically and collecting all violations.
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
	weight := effectiveReplayWeight(bundle, replayWeight)
	eval.Replay = &replayRes
	eval.ObjectiveScore = BlendObjectiveScore(eval.ObjectiveScore, replayScore, weight)
	return eval, nil
}
