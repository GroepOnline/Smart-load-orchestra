package observability

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"
)

const (
	metricRetentionEventsPruned        = "chef_orchestrator_retention_events_pruned_total"
	metricRetentionTracesPruned        = "chef_orchestrator_retention_decision_traces_pruned_total"
	metricRetentionWebhookDLQEvicted   = "chef_orchestrator_retention_webhook_dlq_evicted_total"
	metricRetentionSweeperPasses       = "chef_orchestrator_retention_sweeper_passes_total"
	metricRetentionSweeperErrors       = "chef_orchestrator_retention_sweeper_errors_total"
	metricRetentionSweeperDurationSum  = "chef_orchestrator_retention_sweeper_duration_seconds_sum"
	metricRetentionSweeperDurationCnt  = "chef_orchestrator_retention_sweeper_duration_seconds_count"
	metricRetentionSweeperLastDuration = "chef_orchestrator_retention_sweeper_last_duration_seconds"
)

// RetentionMetrics tracks Valkey retention sweeper and write-time DLQ eviction
// counters and pass durations, rendering them in Prometheus 0.0.4 text format.
type RetentionMetrics struct {
	mu                 sync.Mutex
	eventsPruned       uint64
	tracesPruned       uint64
	webhookDLQEvicted  uint64
	sweeperPasses      uint64
	sweeperErrors      uint64
	sweeperDurationSum float64
	sweeperLastDurSec  float64
}

// NewRetentionMetrics constructs a zero-initialized RetentionMetrics registry.
func NewRetentionMetrics() *RetentionMetrics {
	return &RetentionMetrics{}
}

// RecordEventsPruned adds n pruned KindEvent records to the counter.
func (m *RetentionMetrics) RecordEventsPruned(n int64) {
	if m == nil || n <= 0 {
		return
	}
	m.mu.Lock()
	m.eventsPruned += uint64(n)
	m.mu.Unlock()
}

// RecordDecisionTracesPruned adds n pruned KindDecisionTrace records to the counter.
func (m *RetentionMetrics) RecordDecisionTracesPruned(n int64) {
	if m == nil || n <= 0 {
		return
	}
	m.mu.Lock()
	m.tracesPruned += uint64(n)
	m.mu.Unlock()
}

// RecordWebhookDLQEvicted adds n evicted webhook dead-letter records to the counter.
func (m *RetentionMetrics) RecordWebhookDLQEvicted(n int64) {
	if m == nil || n <= 0 {
		return
	}
	m.mu.Lock()
	m.webhookDLQEvicted += uint64(n)
	m.mu.Unlock()
}

// RecordSweeperPass records one completed retention sweeper pass and its duration.
func (m *RetentionMetrics) RecordSweeperPass(duration time.Duration, hadError bool) {
	if m == nil {
		return
	}
	sec := duration.Seconds()
	if sec < 0 {
		sec = 0
	}
	m.mu.Lock()
	m.sweeperPasses++
	if hadError {
		m.sweeperErrors++
	}
	m.sweeperDurationSum += sec
	m.sweeperLastDurSec = sec
	m.mu.Unlock()
}

// WritePrometheus appends retention sweeper and DLQ eviction metrics in
// Prometheus 0.0.4 text format.
func (m *RetentionMetrics) WritePrometheus(_ context.Context, out *strings.Builder) {
	if m == nil || out == nil {
		return
	}
	m.mu.Lock()
	eventsPruned := m.eventsPruned
	tracesPruned := m.tracesPruned
	dlqEvicted := m.webhookDLQEvicted
	passes := m.sweeperPasses
	errs := m.sweeperErrors
	durSum := m.sweeperDurationSum
	lastDur := m.sweeperLastDurSec
	m.mu.Unlock()

	out.WriteString("# HELP " + metricRetentionEventsPruned + " Total KindEvent records pruned by the Valkey retention sweeper.\n")
	out.WriteString("# TYPE " + metricRetentionEventsPruned + " counter\n")
	fmt.Fprintf(out, "%s %d\n", metricRetentionEventsPruned, eventsPruned)

	out.WriteString("# HELP " + metricRetentionTracesPruned + " Total KindDecisionTrace records pruned by the Valkey retention sweeper.\n")
	out.WriteString("# TYPE " + metricRetentionTracesPruned + " counter\n")
	fmt.Fprintf(out, "%s %d\n", metricRetentionTracesPruned, tracesPruned)

	out.WriteString("# HELP " + metricRetentionWebhookDLQEvicted + " Total webhook dead-letter entries evicted by write-time caps or retention sweeps.\n")
	out.WriteString("# TYPE " + metricRetentionWebhookDLQEvicted + " counter\n")
	fmt.Fprintf(out, "%s %d\n", metricRetentionWebhookDLQEvicted, dlqEvicted)

	out.WriteString("# HELP " + metricRetentionSweeperPasses + " Total Valkey retention sweeper passes executed.\n")
	out.WriteString("# TYPE " + metricRetentionSweeperPasses + " counter\n")
	fmt.Fprintf(out, "%s %d\n", metricRetentionSweeperPasses, passes)

	out.WriteString("# HELP " + metricRetentionSweeperErrors + " Total Valkey retention sweeper passes that encountered one or more errors.\n")
	out.WriteString("# TYPE " + metricRetentionSweeperErrors + " counter\n")
	fmt.Fprintf(out, "%s %d\n", metricRetentionSweeperErrors, errs)

	out.WriteString("# HELP " + metricRetentionSweeperDurationSum + " Cumulative duration in seconds spent in Valkey retention sweeper passes.\n")
	out.WriteString("# TYPE " + metricRetentionSweeperDurationSum + " counter\n")
	fmt.Fprintf(out, "%s %.6f\n", metricRetentionSweeperDurationSum, durSum)

	out.WriteString("# HELP " + metricRetentionSweeperDurationCnt + " Total count of timed Valkey retention sweeper passes.\n")
	out.WriteString("# TYPE " + metricRetentionSweeperDurationCnt + " counter\n")
	fmt.Fprintf(out, "%s %d\n", metricRetentionSweeperDurationCnt, passes)

	out.WriteString("# HELP " + metricRetentionSweeperLastDuration + " Duration in seconds of the most recent Valkey retention sweeper pass.\n")
	out.WriteString("# TYPE " + metricRetentionSweeperLastDuration + " gauge\n")
	fmt.Fprintf(out, "%s %.6f\n", metricRetentionSweeperLastDuration, lastDur)
}
