package observability

import (
	"context"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

const (
	metricOrphanReconcileReaped   = "chef_runner_orphan_reconcile_reaped_total"
	metricOrphanReconcileErrors   = "chef_runner_orphan_reconcile_errors_total"
	metricOrphanReconcileDuration = "chef_runner_orphan_reconcile_duration_seconds"
)

// OrphanReconcileBoundary names one of the four startup orphan reconciliation
// boundaries reported by chef-runner.
const (
	OrphanBoundaryContainers = "containers"
	OrphanBoundaryCgroups    = "cgroups"
	OrphanBoundarySecrets    = "secrets"
	OrphanBoundaryWorkspaces = "workspaces"
)

var orphanReconcileBoundaryOrder = []string{
	OrphanBoundaryContainers,
	OrphanBoundaryCgroups,
	OrphanBoundarySecrets,
	OrphanBoundaryWorkspaces,
}

type boundaryAtomicCounters struct {
	reaped atomic.Uint64
	errs   atomic.Uint64
}

// OrphanReconcileMetrics tracks Prometheus counters and sweep duration for
// chef-runner startup orphan reconciliation across all four boundaries.
type OrphanReconcileMetrics struct {
	containers   boundaryAtomicCounters
	cgroups      boundaryAtomicCounters
	secrets      boundaryAtomicCounters
	workspaces   boundaryAtomicCounters
	lastDurNanos atomic.Uint64
}

// NewOrphanReconcileMetrics creates a zeroed OrphanReconcileMetrics collector.
func NewOrphanReconcileMetrics() *OrphanReconcileMetrics {
	return &OrphanReconcileMetrics{}
}

func (m *OrphanReconcileMetrics) countersFor(boundary string) *boundaryAtomicCounters {
	switch boundary {
	case OrphanBoundaryContainers:
		return &m.containers
	case OrphanBoundaryCgroups:
		return &m.cgroups
	case OrphanBoundarySecrets:
		return &m.secrets
	case OrphanBoundaryWorkspaces:
		return &m.workspaces
	default:
		return nil
	}
}

// RecordBoundary adds reaped and error counts for one reconciliation boundary.
func (m *OrphanReconcileMetrics) RecordBoundary(boundary string, reaped, errs int) {
	if m == nil {
		return
	}
	c := m.countersFor(boundary)
	if c == nil {
		return
	}
	if reaped > 0 {
		c.reaped.Add(uint64(reaped))
	}
	if errs > 0 {
		c.errs.Add(uint64(errs))
	}
}

// RecordDuration records the duration of the most recent startup orphan
// reconciliation pass.
func (m *OrphanReconcileMetrics) RecordDuration(d time.Duration) {
	if m == nil {
		return
	}
	if d > 0 {
		m.lastDurNanos.Store(uint64(d.Nanoseconds())) //nolint:gosec // non-negative duration nanoseconds
		return
	}
	m.lastDurNanos.Store(0)
}

// WritePrometheus appends startup orphan reconciliation counters and duration
// in Prometheus 0.0.4 text exposition format.
func (m *OrphanReconcileMetrics) WritePrometheus(_ context.Context, out *strings.Builder) {
	if m == nil || out == nil {
		return
	}
	var numBuf [32]byte

	writeMetricHead(out, metricOrphanReconcileReaped, "Total orphaned runner resources reaped during startup reconciliation by boundary.", "counter")
	for _, b := range orphanReconcileBoundaryOrder {
		c := m.countersFor(b)
		out.WriteString(metricOrphanReconcileReaped)
		out.WriteString(`{boundary=`)
		writeQuoted(out, b)
		out.WriteString("} ")
		out.Write(strconv.AppendUint(numBuf[:0], c.reaped.Load(), 10))
		out.WriteByte('\n')
	}

	writeMetricHead(out, metricOrphanReconcileErrors, "Total errors encountered during startup orphan reconciliation by boundary.", "counter")
	for _, b := range orphanReconcileBoundaryOrder {
		c := m.countersFor(b)
		out.WriteString(metricOrphanReconcileErrors)
		out.WriteString(`{boundary=`)
		writeQuoted(out, b)
		out.WriteString("} ")
		out.Write(strconv.AppendUint(numBuf[:0], c.errs.Load(), 10))
		out.WriteByte('\n')
	}

	durSec := float64(m.lastDurNanos.Load()) / float64(time.Second)
	writeMetricHead(out, metricOrphanReconcileDuration, "Duration of the most recent startup orphan reconciliation pass in seconds.", "gauge")
	out.WriteString(metricOrphanReconcileDuration)
	out.WriteByte(' ')
	out.Write(strconv.AppendFloat(numBuf[:0], durSec, 'g', -1, 64))
	out.WriteByte('\n')
}
