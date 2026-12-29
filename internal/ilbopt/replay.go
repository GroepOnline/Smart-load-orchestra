package ilbopt

import (
	"fmt"
	"math"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbsim"
)

const defaultReplayWeight = 0.5

func validateReplayWeight(weight float64) error {
	if math.IsNaN(weight) || math.IsInf(weight, 0) || weight < 0 || weight > 1 {
		return fmt.Errorf("replay_weight must be finite and in [0, 1], got %v", weight)
	}
	return nil
}

func effectiveReplayWeight(weight float64, hasReplay bool) float64 {
	if !hasReplay {
		return 0
	}
	if weight == 0 {
		return defaultReplayWeight
	}
	return weight
}

// BlendObjectiveScore combines synthetic and replay objective scores using
// FMA-safe multiplication boundaries for cross-architecture determinism.
func BlendObjectiveScore(syntheticScore, replayScore, replayWeight float64) float64 {
	if replayWeight <= 0 {
		return syntheticScore
	}
	if replayWeight >= 1 {
		return replayScore
	}
	synPart := float64((1.0 - replayWeight) * syntheticScore)
	repPart := float64(replayWeight * replayScore)
	return synPart + repPart
}

// EvaluateWithReplay runs the 10-seed simulator suite, extended scenarios, and
// optional production telemetry replay bundle for pol, collecting all safety
// and invariant violations and computing a deterministic blended score.
func EvaluateWithReplay(pol ilb.PolicyConfig, obj ObjectiveConfig, bundle *ilbsim.ReplayBundle, replayWeight float64) (Evaluation, error) {
	if err := validateReplayWeight(replayWeight); err != nil {
		return Evaluation{}, err
	}
	eval, err := Evaluate(pol, obj)
	if err != nil {
		return Evaluation{}, err
	}
	if bundle == nil {
		return eval, nil
	}
	replayRes, err := ilbsim.RunReplay(*bundle, pol)
	if err != nil {
		return Evaluation{}, fmt.Errorf("run replay: %w", err)
	}
	eval.Replay = &replayRes
	for _, v := range replayRes.Violations {
		eval.Violations = append(eval.Violations, fmt.Sprintf("replay %s: %s", replayRes.Name, v))
	}
	replayScore := ScoreWithConfig(MetricsFromStats(replayRes.Stats), obj)
	w := effectiveReplayWeight(replayWeight, true)
	eval.ObjectiveScore = BlendObjectiveScore(eval.ObjectiveScore, replayScore, w)
	return eval, nil
}
