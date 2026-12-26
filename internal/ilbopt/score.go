package ilbopt

import (
	"fmt"
	"math"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbsim"
)

// ObjectiveWeights controls the relative contribution of each scheduling
// quality metric to the composite objective score (lower is better).
type ObjectiveWeights struct {
	MeanLatency   float64 `json:"mean_latency"`
	P95Latency    float64 `json:"p95_latency"`
	FailureRate   float64 `json:"failure_rate"`
	DegradedRatio float64 `json:"degraded_ratio"`
	Cost          float64 `json:"cost"`
}

// ObjectiveScaling holds the normalization reference constants used to place
// latency, failure rate, degraded ratio, and cost on a comparable scale.
type ObjectiveScaling struct {
	RefMeanLatencyMs   float64 `json:"ref_mean_latency_ms"`
	RefP95LatencyMs    float64 `json:"ref_p95_latency_ms"`
	RefCostPerDecision float64 `json:"ref_cost_per_decision"`
	FailureRateScale   float64 `json:"failure_rate_scale"`
	DegradedRatioScale float64 `json:"degraded_ratio_scale"`
}

// ObjectiveConfig pairs the weights and reference scaling constants so an
// objective score is fully reproducible from configuration or ledger records.
type ObjectiveConfig struct {
	Weights ObjectiveWeights `json:"weights"`
	Scaling ObjectiveScaling `json:"scaling"`
}

// DefaultObjectiveWeights returns the Class-C default multi-objective weights
// loaded from configs/ilb-optimizer.json.
func DefaultObjectiveWeights() ObjectiveWeights {
	return mustDefaultConfig().Objective.Weights
}

// DefaultObjectiveScaling returns the Class-C default objective normalization
// constants loaded from configs/ilb-optimizer.json.
func DefaultObjectiveScaling() ObjectiveScaling {
	return mustDefaultConfig().Objective.Scaling
}

// DefaultObjectiveConfig returns the Class-C default objective weights and
// scaling constants loaded from configs/ilb-optimizer.json.
func DefaultObjectiveConfig() ObjectiveConfig {
	return mustDefaultConfig().Objective
}

// Validate checks that all objective weights are finite, non-negative, and have
// a strictly positive total.
func (w ObjectiveWeights) Validate() error {
	values := []struct {
		name string
		val  float64
	}{
		{"mean_latency", w.MeanLatency},
		{"p95_latency", w.P95Latency},
		{"failure_rate", w.FailureRate},
		{"degraded_ratio", w.DegradedRatio},
		{"cost", w.Cost},
	}
	var sum float64
	for _, item := range values {
		if math.IsNaN(item.val) || math.IsInf(item.val, 0) || item.val < 0 {
			return fmt.Errorf("objective weight %s must be finite and >= 0, got %v", item.name, item.val)
		}
		sum += item.val
	}
	if sum <= 0 {
		return fmt.Errorf("objective weights must sum to > 0")
	}
	return nil
}

// Validate checks that all reference scaling constants are finite and > 0.
func (s ObjectiveScaling) Validate() error {
	values := []struct {
		name string
		val  float64
	}{
		{"ref_mean_latency_ms", s.RefMeanLatencyMs},
		{"ref_p95_latency_ms", s.RefP95LatencyMs},
		{"ref_cost_per_decision", s.RefCostPerDecision},
		{"failure_rate_scale", s.FailureRateScale},
		{"degraded_ratio_scale", s.DegradedRatioScale},
	}
	for _, item := range values {
		if math.IsNaN(item.val) || math.IsInf(item.val, 0) || item.val <= 0 {
			return fmt.Errorf("objective scaling %s must be finite and > 0, got %v", item.name, item.val)
		}
	}
	return nil
}

// Validate checks both weights and reference scaling constants.
func (o ObjectiveConfig) Validate() error {
	if err := o.Weights.Validate(); err != nil {
		return err
	}
	return o.Scaling.Validate()
}

// Metrics holds the quality inputs used to compute a composite objective score.
type Metrics struct {
	MeanLatencyMs float64
	P95LatencyMs  float64
	FailureRate   float64
	DegradedRatio float64
	TotalCost     int64
	Decisions     int
}

// MetricsFromStats builds objective Metrics from a single seed's Stats.
func MetricsFromStats(st ilbsim.Stats) Metrics {
	o := st.Outcomes
	decisions := o.Count
	if decisions <= 0 {
		decisions = st.Decisions
	}
	return Metrics{
		MeanLatencyMs: o.MeanLatencyMs,
		P95LatencyMs:  float64(o.P95LatencyMs),
		FailureRate:   o.FailureRate,
		DegradedRatio: st.DegradedRatio(),
		TotalCost:     o.TotalCost,
		Decisions:     decisions,
	}
}

// MetricsFromSuite builds objective Metrics from a SuiteResult's aggregated telemetry.
func MetricsFromSuite(suite ilbsim.SuiteResult) Metrics {
	tel := suite.Telemetry()
	decisions := tel.TotalOutcomes
	if decisions <= 0 {
		for _, s := range suite.Seeds {
			decisions += s.Stats.Decisions
		}
	}
	return Metrics{
		MeanLatencyMs: tel.MeanLatencyMs,
		P95LatencyMs:  tel.P95LatencyMs,
		FailureRate:   tel.FailureRate,
		DegradedRatio: tel.MeanDegradedRatio,
		TotalCost:     tel.TotalCost,
		Decisions:     decisions,
	}
}

// ScoreWithConfig computes a deterministic, lower-is-better composite objective
// score from scheduling quality metrics, weights, and reference scaling.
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
