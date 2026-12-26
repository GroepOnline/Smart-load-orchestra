package ilbsim

import "slices"

// OutcomeTelemetry aggregates simulated execution latency, failure rate, and
// billing cost across all scheduled outcomes in a simulation seed.
type OutcomeTelemetry struct {
	Count          int
	Failures       int
	TotalLatencyMs int64
	TotalCost      int64
	MeanLatencyMs  float64
	P95LatencyMs   int64
	FailureRate    float64
	latencies      []int64
}

func (o *OutcomeTelemetry) record(latMs, cost int64, failed bool) {
	if o.latencies == nil {
		o.latencies = make([]int64, 0, Steps)
	}
	o.Count++
	if failed {
		o.Failures++
	}
	o.TotalLatencyMs += latMs
	o.TotalCost += cost
	o.latencies = append(o.latencies, latMs)
}

func (o *OutcomeTelemetry) finalize() {
	_ = o.finalizeWithSamples()
}

func (o *OutcomeTelemetry) finalizeWithSamples() []int64 {
	if o.Count == 0 {
		o.MeanLatencyMs = 0
		o.P95LatencyMs = 0
		o.FailureRate = 0
		o.latencies = nil
		return nil
	}
	o.MeanLatencyMs = float64(o.TotalLatencyMs) / float64(o.Count)
	o.FailureRate = float64(o.Failures) / float64(o.Count)
	samples := o.latencies
	o.P95LatencyMs = percentileNearestRank(samples, 95)
	o.latencies = nil
	return samples
}

func computePooledP95(perSeed [][]int64) (int64, bool) {
	total := 0
	for _, s := range perSeed {
		total += len(s)
	}
	if total == 0 {
		return 0, false
	}
	pooled := make([]int64, 0, total)
	for _, s := range perSeed {
		pooled = append(pooled, s...)
	}
	return percentileNearestRank(pooled, 95), true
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
		sumSeedP95Lat    int64
		sumSeedFailRate  float64
	)

	for i, res := range s.Seeds {
		st := res.Stats
		o := st.Outcomes
		out.TotalOutcomes += o.Count
		out.TotalFailedOutcomes += o.Failures
		out.TotalCost += o.TotalCost
		totalLatencyMs += o.TotalLatencyMs
		sumDegradedRatio += st.DegradedRatio()
		sumSeedMeanLat += o.MeanLatencyMs
		sumSeedP95Lat += o.P95LatencyMs
		sumSeedFailRate += o.FailureRate
		reentries := st.RecoveryReentries()
		if i == 0 || reentries < out.MinRecoveryReentries {
			out.MinRecoveryReentries = reentries
		}
	}

	seedCount := float64(len(s.Seeds))
	out.MeanDegradedRatio = sumDegradedRatio / seedCount
	if s.hasPooledP95 {
		out.P95LatencyMs = float64(s.pooledP95LatencyMs)
	} else {
		out.P95LatencyMs = float64(sumSeedP95Lat) / seedCount
	}

	if out.TotalOutcomes > 0 {
		totalN := float64(out.TotalOutcomes)
		out.MeanLatencyMs = float64(totalLatencyMs) / totalN
		out.FailureRate = float64(out.TotalFailedOutcomes) / totalN
	} else {
		out.MeanLatencyMs = sumSeedMeanLat / seedCount
		out.FailureRate = sumSeedFailRate / seedCount
	}

	return out
}

// percentileNearestRank computes the p-th percentile (1..100) using integer
// nearest-rank indexing on a sorted copy-in-place slice for cross-arch
// determinism.
func percentileNearestRank(samples []int64, p int) int64 {
	if len(samples) == 0 {
		return 0
	}
	slices.Sort(samples)
	idx := (p*len(samples)+99)/100 - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(samples) {
		idx = len(samples) - 1
	}
	return samples[idx]
}
