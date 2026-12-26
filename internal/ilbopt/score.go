package ilbopt

import (
	"fmt"
	"math"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbsim"
)

const (
	refMeanLatencyMs   = 100.0
	refP95LatencyMs    = 200.0
	refCostPerDecision = 1_000_000.0
	failureRateScale   = 100.0
	degradedRatioScale = 10.0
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

// DefaultObjectiveWeights returns balanced multi-objective weights favoring
// low latency, low failure rate, low degraded-node traffic, and low cost.
func DefaultObjectiveWeights() ObjectiveWeights {
	return ObjectiveWeights{
		MeanLatency:   0.30,
		P95Latency:    0.20,
		FailureRate:   0.25,
		DegradedRatio: 0.15,
		Cost:          0.10,
	}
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

// Score computes a deterministic, lower-is-better composite objective score
// from scheduling quality metrics and weights.
func Score(m Metrics, w ObjectiveWeights) float64 {
	var costPerDecision float64
	if m.Decisions > 0 {
		costPerDecision = float64(m.TotalCost) / float64(m.Decisions)
	}
	latTerm := float64(w.MeanLatency * (m.MeanLatencyMs / refMeanLatencyMs))
	p95Term := float64(w.P95Latency * (m.P95LatencyMs / refP95LatencyMs))
	failTerm := float64(w.FailureRate * (m.FailureRate * failureRateScale))
	degTerm := float64(w.DegradedRatio * (m.DegradedRatio * degradedRatioScale))
	costTerm := float64(w.Cost * (costPerDecision / refCostPerDecision))
	return latTerm + p95Term + failTerm + degTerm + costTerm
}
