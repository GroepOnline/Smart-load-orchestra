package observability

import (
	"context"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

const (
	metricRetentionEventsPruned    = "chef_orchestrator_retention_events_pruned_total"
	metricRetentionTracesPruned    = "chef_orchestrator_retention_decision_traces_pruned_total"
	metricRetentionDLQEvicted      = "chef_orchestrator_retention_webhook_dlq_evicted_total"
	metricRetentionSweeperPasses   = "chef_orchestrator_retention_sweeper_passes_total"
	metricRetentionSweeperDuration = "chef_orchestrator_retention_sweeper_duration_seconds_total"
	metricRetentionSweeperLastDur  = "chef_orchestrator_retention_sweeper_last_duration_seconds"
)

type retentionPruneCounters struct {
	events atomic.Uint64
	traces atomic.Uint64
}

type retentionDLQEvictionCounters struct {
	put     atomic.Uint64
	sweeper atomic.Uint64
}

type retentionPassCounters struct {
	ok  atomic.Uint64
	err atomic.Uint64
}

type retentionDurationStats struct {
	totalNanos atomic.Uint64
	lastNanos  atomic.Uint64
}

// RetentionMetrics tracks Prometheus counters and durations for Valkey
// retention sweeping and write-time webhook DLQ eviction.
type RetentionMetrics struct {
	pruned   retentionPruneCounters
	dlq      retentionDLQEvictionCounters
	passes   retentionPassCounters
	duration retentionDurationStats
}

// NewRetentionMetrics creates a zeroed RetentionMetrics collector.
func NewRetentionMetrics() *RetentionMetrics {
	return &RetentionMetrics{}
}

// RecordEventsPruned adds n pruned KindEvent records to the counter.
func (m *RetentionMetrics) RecordEventsPruned(n int64) {
	if m == nil || n <= 0 {
		return
	}
	m.pruned.events.Add(uint64(n))
}

// RecordDecisionTracesPruned adds n pruned KindDecisionTrace records to the counter.
func (m *RetentionMetrics) RecordDecisionTracesPruned(n int64) {
	if m == nil || n <= 0 {
		return
	}
	m.pruned.traces.Add(uint64(n))
}

// RecordDLQEvicted adds n evicted webhook dead-letter records for the given
// source ("put" or "sweeper").
func (m *RetentionMetrics) RecordDLQEvicted(source string, n int64) {
	if m == nil || n <= 0 {
		return
	}
	switch source {
	case "put":
		m.dlq.put.Add(uint64(n))
	default:
		m.dlq.sweeper.Add(uint64(n))
	}
}

// RecordSweeperPass records one completed retention sweeper pass and its duration.
func (m *RetentionMetrics) RecordSweeperPass(d time.Duration, hadErr bool) {
	if m == nil {
		return
	}
	if hadErr {
		m.passes.err.Add(1)
	} else {
		m.passes.ok.Add(1)
	}
	if d > 0 {
		nanos := uint64(d.Nanoseconds()) //nolint:gosec // non-negative duration nanoseconds
		m.duration.totalNanos.Add(nanos)
		m.duration.lastNanos.Store(nanos)
	} else {
		m.duration.lastNanos.Store(0)
	}
}

// WritePrometheus appends retention counters and sweeper pass durations in
// Prometheus 0.0.4 text exposition format.
func (m *RetentionMetrics) WritePrometheus(_ context.Context, out *strings.Builder) {
	if m == nil || out == nil {
		return
	}
	var numBuf [32]byte

	writeMetricHead(out, metricRetentionEventsPruned, "Total KindEvent records pruned by Valkey retention.", "counter")
	out.WriteString(metricRetentionEventsPruned)
	out.WriteByte(' ')
	out.Write(strconv.AppendUint(numBuf[:0], m.pruned.events.Load(), 10))
	out.WriteByte('\n')

	writeMetricHead(out, metricRetentionTracesPruned, "Total KindDecisionTrace records pruned by Valkey retention.", "counter")
	out.WriteString(metricRetentionTracesPruned)
	out.WriteByte(' ')
	out.Write(strconv.AppendUint(numBuf[:0], m.pruned.traces.Load(), 10))
	out.WriteByte('\n')

	writeMetricHead(out, metricRetentionDLQEvicted, "Total webhook dead-letter entries evicted by retention bounds.", "counter")
	out.WriteString(metricRetentionDLQEvicted)
	out.WriteString(`{source="put"} `)
	out.Write(strconv.AppendUint(numBuf[:0], m.dlq.put.Load(), 10))
	out.WriteByte('\n')
	out.WriteString(metricRetentionDLQEvicted)
	out.WriteString(`{source="sweeper"} `)
	out.Write(strconv.AppendUint(numBuf[:0], m.dlq.sweeper.Load(), 10))
	out.WriteByte('\n')

	writeMetricHead(out, metricRetentionSweeperPasses, "Total retention sweeper passes by result.", "counter")
	out.WriteString(metricRetentionSweeperPasses)
	out.WriteString(`{result="ok"} `)
	out.Write(strconv.AppendUint(numBuf[:0], m.passes.ok.Load(), 10))
	out.WriteByte('\n')
	out.WriteString(metricRetentionSweeperPasses)
	out.WriteString(`{result="error"} `)
	out.Write(strconv.AppendUint(numBuf[:0], m.passes.err.Load(), 10))
	out.WriteByte('\n')

	totalSec := float64(m.duration.totalNanos.Load()) / float64(time.Second)
	writeMetricHead(out, metricRetentionSweeperDuration, "Cumulative retention sweeper pass duration in seconds.", "counter")
	out.WriteString(metricRetentionSweeperDuration)
	out.WriteByte(' ')
	out.Write(strconv.AppendFloat(numBuf[:0], totalSec, 'g', -1, 64))
	out.WriteByte('\n')

	lastSec := float64(m.duration.lastNanos.Load()) / float64(time.Second)
	writeMetricHead(out, metricRetentionSweeperLastDur, "Duration of the most recent retention sweeper pass in seconds.", "gauge")
	out.WriteString(metricRetentionSweeperLastDur)
	out.WriteByte(' ')
	out.Write(strconv.AppendFloat(numBuf[:0], lastSec, 'g', -1, 64))
	out.WriteByte('\n')
}
