package ilbsim

import (
	"math"
	"slices"
)

// OutcomeStats aggregates simulated job outcome telemetry for a single seed.
// It is embedded in Stats so callers can read MeanLatencyMs, P95LatencyMs,
// FailureRate, and TotalCost directly without perturbing the RNG stream.
type OutcomeStats struct {
	OutcomeCount   int
	FailedOutcomes int
	TotalLatencyMs int64
	TotalCost      int64
	MeanLatencyMs  float64
	P95LatencyMs   float64
	FailureRate    float64
	latencies      []int64
}

func (o *OutcomeStats) recordOutcomeTelemetry(latMs, cost int64, failed bool) {
	o.OutcomeCount++
	if failed {
		o.FailedOutcomes++
	}
	o.TotalLatencyMs += latMs
	o.TotalCost += cost
	o.latencies = append(o.latencies, latMs)
}

func (o *OutcomeStats) finalizeTelemetry() {
	if o.OutcomeCount == 0 {
		o.MeanLatencyMs = 0
		o.P95LatencyMs = 0
		o.FailureRate = 0
		return
	}
	n := float64(o.OutcomeCount)
	o.MeanLatencyMs = float64(o.TotalLatencyMs) / n
	o.FailureRate = float64(o.FailedOutcomes) / n
	o.P95LatencyMs = percentile95(o.latencies)
}

// SuiteTelemetry aggregates outcome telemetry and scheduling quality metrics
// across all seeds in a SuiteResult.
type SuiteTelemetry struct {
	TotalOutcomes        int
	TotalFailedOutcomes  int
	TotalCost            int64
	MeanLatencyMs        float64
	P95LatencyMs         float64
	FailureRate          float64
	MeanDegradedRatio    float64
	MinRecoveryReentries int
}

// Telemetry computes aggregated latency, failure rate, total cost, degraded
// ratio, and recovery re-entry metrics across all seeds in the suite.
func (s SuiteResult) Telemetry() SuiteTelemetry {
	var out SuiteTelemetry
	if len(s.Seeds) == 0 {
		return out
	}

	var (
		totalLatencyMs   int64
		sumDegradedRatio float64
		sumSeedMeanLat   float64
		sumSeedP95Lat    float64
		sumSeedFailRate  float64
		allLatencies     []int64
	)

	for i, res := range s.Seeds {
		st := res.Stats
		out.TotalOutcomes += st.OutcomeCount
		out.TotalFailedOutcomes += st.FailedOutcomes
		out.TotalCost += st.TotalCost
		totalLatencyMs += st.TotalLatencyMs
		sumDegradedRatio += st.DegradedRatio()
		sumSeedMeanLat += st.MeanLatencyMs
		sumSeedP95Lat += st.P95LatencyMs
		sumSeedFailRate += st.FailureRate
		if len(st.latencies) > 0 {
			allLatencies = append(allLatencies, st.latencies...)
		}
		reentries := st.RecoveryReentries()
		if i == 0 || reentries < out.MinRecoveryReentries {
			out.MinRecoveryReentries = reentries
		}
	}

	seedCount := float64(len(s.Seeds))
	out.MeanDegradedRatio = sumDegradedRatio / seedCount

	if out.TotalOutcomes > 0 {
		totalN := float64(out.TotalOutcomes)
		out.MeanLatencyMs = float64(totalLatencyMs) / totalN
		out.FailureRate = float64(out.TotalFailedOutcomes) / totalN
	} else {
		out.MeanLatencyMs = sumSeedMeanLat / seedCount
		out.FailureRate = sumSeedFailRate / seedCount
	}

	if len(allLatencies) > 0 {
		out.P95LatencyMs = percentile95(allLatencies)
	} else {
		out.P95LatencyMs = sumSeedP95Lat / seedCount
	}

	return out
}

func percentile95(samples []int64) float64 {
	n := len(samples)
	if n == 0 {
		return 0
	}
	sorted := slices.Clone(samples)
	slices.Sort(sorted)
	idx := int(math.Ceil(0.95*float64(n))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= n {
		idx = n - 1
	}
	return float64(sorted[idx])
}
