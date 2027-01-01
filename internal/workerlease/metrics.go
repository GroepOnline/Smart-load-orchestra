package workerlease

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"sync"
)

const (
	metricLeaseRenewals            = "chef_orchestrator_worker_lease_renewals_total"
	metricLeaseSelfFences          = "chef_orchestrator_worker_lease_self_fences_total"
	metricLeaseFenceRejections     = "chef_orchestrator_worker_lease_fence_rejections_total"
	metricLeaseFailoverTransitions = "chef_orchestrator_worker_lease_failover_transitions_total"
)

type metricPair struct {
	leaseKey string
	label    string
}

// Metrics tracks Prometheus counters for worker lease renewals, self-fencing
// cancellations, fencing token rejections, and failover transitions.
type Metrics struct {
	mu          sync.Mutex
	renewals    map[metricPair]uint64
	selfFences  map[metricPair]uint64
	rejections  map[metricPair]uint64
	transitions map[metricPair]uint64
}

// NewMetrics returns an initialized worker lease Metrics collector.
func NewMetrics() *Metrics {
	return &Metrics{
		renewals:    make(map[metricPair]uint64),
		selfFences:  make(map[metricPair]uint64),
		rejections:  make(map[metricPair]uint64),
		transitions: make(map[metricPair]uint64),
	}
}

// RecordRenewal increments the renewal counter for leaseKey and result
// ("ok", "transient_error", or "lost").
func (m *Metrics) RecordRenewal(leaseKey, result string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.renewals[metricPair{leaseKey: leaseKey, label: result}]++
	m.mu.Unlock()
}

// RecordSelfFence increments the self-fence cancellation counter for leaseKey
// and reason ("authoritative_loss" or "deadline_margin").
func (m *Metrics) RecordSelfFence(leaseKey, reason string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.selfFences[metricPair{leaseKey: leaseKey, label: reason}]++
	m.mu.Unlock()
}

// RecordFenceRejection increments the fencing rejection counter for leaseKey
// and boundary (for example "maintenance_write" or "snapshot_push").
func (m *Metrics) RecordFenceRejection(leaseKey, boundary string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.rejections[metricPair{leaseKey: leaseKey, label: boundary}]++
	m.mu.Unlock()
}

// RecordFailoverTransition increments the failover transition counter for
// leaseKey and transition ("acquired", "lost", or "released").
func (m *Metrics) RecordFailoverTransition(leaseKey, transition string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.transitions[metricPair{leaseKey: leaseKey, label: transition}]++
	m.mu.Unlock()
}

// WritePrometheus appends worker lease counters in Prometheus 0.0.4 text format.
func (m *Metrics) WritePrometheus(_ context.Context, out *strings.Builder) {
	if m == nil || out == nil {
		return
	}
	m.mu.Lock()
	renewals := snapshotMetricMap(m.renewals)
	selfFences := snapshotMetricMap(m.selfFences)
	rejections := snapshotMetricMap(m.rejections)
	transitions := snapshotMetricMap(m.transitions)
	m.mu.Unlock()

	writeCounterSeries(out, metricLeaseRenewals, "Total worker lease heartbeat renewals by lease key and result.", "result", renewals)
	writeCounterSeries(out, metricLeaseSelfFences, "Total worker lease self-fencing cancellations by lease key and reason.", "reason", selfFences)
	writeCounterSeries(out, metricLeaseFenceRejections, "Total stale worker fencing token rejections by lease key and boundary.", "boundary", rejections)
	writeCounterSeries(out, metricLeaseFailoverTransitions, "Total worker lease leadership transitions by lease key and transition.", "transition", transitions)
}

type metricSample struct {
	key   metricPair
	value uint64
}

func snapshotMetricMap(src map[metricPair]uint64) []metricSample {
	if len(src) == 0 {
		return nil
	}
	samples := make([]metricSample, 0, len(src))
	for k, v := range src {
		samples = append(samples, metricSample{key: k, value: v})
	}
	slices.SortFunc(samples, func(a, b metricSample) int {
		if a.key.leaseKey != b.key.leaseKey {
			return strings.Compare(a.key.leaseKey, b.key.leaseKey)
		}
		return strings.Compare(a.key.label, b.key.label)
	})
	return samples
}

func writeCounterSeries(out *strings.Builder, name, help, labelName string, samples []metricSample) {
	out.WriteString("# HELP ")
	out.WriteString(name)
	out.WriteByte(' ')
	out.WriteString(help)
	out.WriteByte('\n')
	out.WriteString("# TYPE ")
	out.WriteString(name)
	out.WriteString(" counter\n")
	var numBuf [32]byte
	for _, s := range samples {
		out.WriteString(name)
		out.WriteString(`{lease_key=`)
		out.WriteString(strconv.Quote(s.key.leaseKey))
		out.WriteByte(',')
		out.WriteString(labelName)
		out.WriteByte('=')
		out.WriteString(strconv.Quote(s.key.label))
		out.WriteString("} ")
		out.Write(strconv.AppendUint(numBuf[:0], s.value, 10))
		out.WriteByte('\n')
	}
}
