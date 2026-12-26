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
	if o.Count == 0 {
		o.MeanLatencyMs = 0
		o.P95LatencyMs = 0
		o.FailureRate = 0
		o.latencies = nil
		return
	}
	o.MeanLatencyMs = float64(o.TotalLatencyMs) / float64(o.Count)
	o.FailureRate = float64(o.Failures) / float64(o.Count)
	o.P95LatencyMs = percentileNearestRank(o.latencies, 95)
	o.latencies = nil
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
