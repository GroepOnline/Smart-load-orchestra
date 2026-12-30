package auth

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"
)

const (
	metricRevocationSyncEpoch             = "chef_orchestrator_revocation_sync_epoch"
	metricRevocationSyncErrors            = "chef_orchestrator_revocation_sync_errors_total"
	metricRevocationSyncRefreshes         = "chef_orchestrator_revocation_sync_refreshes_total"
	metricRevocationSyncDeltas            = "chef_orchestrator_revocation_sync_deltas_total"
	metricRevocationSyncSnapshotFallbacks = "chef_orchestrator_revocation_sync_snapshot_fallbacks_total"
	metricRevocationLastSuccessTS         = "chef_orchestrator_revocation_sync_last_success_timestamp_seconds"
	metricRevocationSyncStale             = "chef_orchestrator_revocation_sync_stale"
	metricRevocationMirrorEntries         = "chef_orchestrator_revocation_mirror_entries"
	metricRevocationWebhookStoreErrs      = "chef_orchestrator_revocation_webhook_store_errors_total"
)

// RevocationMetrics tracks Valkey revocation mirror sync state, staleness, and
// webhook store errors, rendering them in Prometheus 0.0.4 text format.
type RevocationMetrics struct {
	mu                    sync.Mutex
	epoch                 int64
	syncErrors            uint64
	syncRefreshes         uint64
	syncDeltas            uint64
	syncSnapshotFallbacks uint64
	webhookStoreErrors    uint64
	mirrorEntries         int
	lastSuccessUnix       int64
	stale                 bool
}

// NewRevocationMetrics constructs a zero-initialized RevocationMetrics registry.
func NewRevocationMetrics() *RevocationMetrics {
	return &RevocationMetrics{}
}

// RecordSyncSuccess records a successful epoch check or full mirror refresh.
func (m *RevocationMetrics) RecordSyncSuccess(epoch int64, entries int, refreshed bool, at time.Time) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.epoch = epoch
	m.mirrorEntries = entries
	if refreshed {
		m.syncRefreshes++
	}
	m.lastSuccessUnix = at.UTC().Unix()
	m.stale = false
}

// RecordDeltaSyncSuccess records a successful incremental delta-stream sync.
func (m *RevocationMetrics) RecordDeltaSyncSuccess(epoch int64, entries int, at time.Time) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.epoch = epoch
	m.mirrorEntries = entries
	m.syncRefreshes++
	m.syncDeltas++
	m.lastSuccessUnix = at.UTC().Unix()
	m.stale = false
}

// RecordSnapshotFallback records a fallback to full snapshot hydration (e.g. stream gap or epoch reset).
func (m *RevocationMetrics) RecordSnapshotFallback() {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.syncSnapshotFallbacks++
}

// RecordSyncError increments the background sync error counter and updates staleness.
func (m *RevocationMetrics) RecordSyncError(stale bool) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.syncErrors++
	m.stale = stale
}

// RecordWebhookStoreError increments the webhook Valkey persistence/replay error counter.
func (m *RevocationMetrics) RecordWebhookStoreError() {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.webhookStoreErrors++
}

// SetMirrorEntries updates the current local mirror entry gauge.
func (m *RevocationMetrics) SetMirrorEntries(entries int) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.mirrorEntries = entries
}

// WritePrometheus appends revocation mirror metrics in Prometheus 0.0.4 text format.
func (m *RevocationMetrics) WritePrometheus(_ context.Context, out *strings.Builder) {
	if m == nil || out == nil {
		return
	}
	m.mu.Lock()
	epoch := m.epoch
	syncErrors := m.syncErrors
	syncRefreshes := m.syncRefreshes
	syncDeltas := m.syncDeltas
	syncSnapshotFallbacks := m.syncSnapshotFallbacks
	webhookStoreErrors := m.webhookStoreErrors
	mirrorEntries := m.mirrorEntries
	lastSuccessUnix := m.lastSuccessUnix
	staleVal := 0
	if m.stale {
		staleVal = 1
	}
	m.mu.Unlock()

	out.WriteString("# HELP " + metricRevocationSyncEpoch + " Current Valkey revocation epoch applied to the local mirror.\n")
	out.WriteString("# TYPE " + metricRevocationSyncEpoch + " gauge\n")
	fmt.Fprintf(out, "%s %d\n", metricRevocationSyncEpoch, epoch)

	out.WriteString("# HELP " + metricRevocationSyncErrors + " Total errors encountered while syncing revocations from Valkey.\n")
	out.WriteString("# TYPE " + metricRevocationSyncErrors + " counter\n")
	fmt.Fprintf(out, "%s %d\n", metricRevocationSyncErrors, syncErrors)

	out.WriteString("# HELP " + metricRevocationSyncRefreshes + " Total revocation mirror refreshes triggered by epoch changes.\n")
	out.WriteString("# TYPE " + metricRevocationSyncRefreshes + " counter\n")
	fmt.Fprintf(out, "%s %d\n", metricRevocationSyncRefreshes, syncRefreshes)

	out.WriteString("# HELP " + metricRevocationSyncDeltas + " Total incremental delta-stream revocation syncs applied in place.\n")
	out.WriteString("# TYPE " + metricRevocationSyncDeltas + " counter\n")
	fmt.Fprintf(out, "%s %d\n", metricRevocationSyncDeltas, syncDeltas)

	out.WriteString("# HELP " + metricRevocationSyncSnapshotFallbacks + " Total full-snapshot fallbacks triggered by stream gaps, epoch resets, or pre-stream writes.\n")
	out.WriteString("# TYPE " + metricRevocationSyncSnapshotFallbacks + " counter\n")
	fmt.Fprintf(out, "%s %d\n", metricRevocationSyncSnapshotFallbacks, syncSnapshotFallbacks)

	out.WriteString("# HELP " + metricRevocationLastSuccessTS + " Unix timestamp of the last successful revocation sync from Valkey.\n")
	out.WriteString("# TYPE " + metricRevocationLastSuccessTS + " gauge\n")
	fmt.Fprintf(out, "%s %d\n", metricRevocationLastSuccessTS, lastSuccessUnix)

	out.WriteString("# HELP " + metricRevocationSyncStale + " Set to 1 when revocation background sync has failed past the configured staleness threshold.\n")
	out.WriteString("# TYPE " + metricRevocationSyncStale + " gauge\n")
	fmt.Fprintf(out, "%s %d\n", metricRevocationSyncStale, staleVal)

	out.WriteString("# HELP " + metricRevocationMirrorEntries + " Current number of active subject and token entries in the local revocation mirror.\n")
	out.WriteString("# TYPE " + metricRevocationMirrorEntries + " gauge\n")
	fmt.Fprintf(out, "%s %d\n", metricRevocationMirrorEntries, mirrorEntries)

	out.WriteString("# HELP " + metricRevocationWebhookStoreErrs + " Total auth lifecycle webhook deliveries that failed Valkey persistence or replay checks (HTTP 503).\n")
	out.WriteString("# TYPE " + metricRevocationWebhookStoreErrs + " counter\n")
	fmt.Fprintf(out, "%s %d\n", metricRevocationWebhookStoreErrs, webhookStoreErrors)
}
