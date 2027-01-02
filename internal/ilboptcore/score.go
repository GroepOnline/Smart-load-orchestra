package ilboptcore

// Metrics holds the quality inputs used to compute a composite objective score.
type Metrics struct {
	MeanLatencyMs float64
	P95LatencyMs  float64
	FailureRate   float64
	DegradedRatio float64
	TotalCost     int64
	Decisions     int
}

// ScoreWithConfig computes a deterministic, lower-is-better composite objective
// score from scheduling quality metrics, weights, and reference scaling.
// Explicit float64(...) conversions preserve FMA-safe boundaries so amd64 and
// arm64 builds produce bit-identical scores.
func ScoreWithConfig(m Metrics, obj ObjectiveConfig) float64 {
	var costPerDecision float64
	if m.Decisions > 0 {
		costPerDecision = float64(m.TotalCost) / float64(m.Decisions)
	}
	w := obj.Weights
	s := obj.Scaling
	latTerm := float64(w.MeanLatency * (m.MeanLatencyMs / s.RefMeanLatencyMs))
	p95Term := float64(w.P95Latency * (m.P95LatencyMs / s.RefP95LatencyMs))
	failTerm := float64(w.FailureRate * (m.FailureRate * s.FailureRateScale))
	degTerm := float64(w.DegradedRatio * (m.DegradedRatio * s.DegradedRatioScale))
	costTerm := float64(w.Cost * (costPerDecision / s.RefCostPerDecision))
	return latTerm + p95Term + failTerm + degTerm + costTerm
}

// Score computes a deterministic, lower-is-better composite objective score
// using w and the default Class-C reference scaling from configs/ilb-optimizer.json.
func Score(m Metrics, w ObjectiveWeights) float64 {
	return ScoreWithConfig(m, ObjectiveConfig{
		Weights: w,
		Scaling: DefaultObjectiveScaling(),
	})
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
