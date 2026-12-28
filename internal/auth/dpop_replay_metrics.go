package auth

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
)

const (
	metricDPoPReplayRejections   = "chef_orchestrator_dpop_replay_rejections_total"
	metricDPoPCapacityRejections = "chef_orchestrator_dpop_replay_capacity_rejections_total"
	metricDPoPStoreErrors        = "chef_orchestrator_dpop_replay_store_errors_total"
	defaultDPoPPlaneLabel        = "default"
)

type dpopPlaneCounters struct {
	replayRejections   uint64
	capacityRejections uint64
	storeErrors        uint64
}

// DPoPReplayMetrics tracks per-plane DPoP replay rejection, capacity rejection,
// and replay store error counters and renders them in Prometheus 0.0.4 text
// exposition format for observability.MetricsConfig.ExtraExposition.
type DPoPReplayMetrics struct {
	mu     sync.Mutex
	planes map[string]*dpopPlaneCounters
}

// NewDPoPReplayMetrics constructs a DPoPReplayMetrics registry, pre-registering
// zero-valued series for each supplied plane name.
func NewDPoPReplayMetrics(planes ...string) *DPoPReplayMetrics {
	m := &DPoPReplayMetrics{
		planes: make(map[string]*dpopPlaneCounters, len(planes)),
	}
	for _, plane := range planes {
		m.RegisterPlane(plane)
	}
	return m
}

// RegisterPlane ensures zero-valued counters are exported for plane even before
// any rejection occurs.
func (m *DPoPReplayMetrics) RegisterPlane(plane string) {
	if m == nil {
		return
	}
	label := normalizeDPoPPlaneLabel(plane)
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.planes[label]; !ok {
		m.planes[label] = &dpopPlaneCounters{}
	}
}

// RecordReplayRejection increments the genuine replay rejection counter for plane.
func (m *DPoPReplayMetrics) RecordReplayRejection(plane string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.countersLocked(plane).replayRejections++
}

// RecordCapacityRejection increments the capacity exhaustion rejection counter for plane.
func (m *DPoPReplayMetrics) RecordCapacityRejection(plane string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.countersLocked(plane).capacityRejections++
}

// RecordStoreError increments the replay store error counter for plane.
func (m *DPoPReplayMetrics) RecordStoreError(plane string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.countersLocked(plane).storeErrors++
}

// WritePrometheus appends DPoP replay counters in Prometheus 0.0.4 text format.
func (m *DPoPReplayMetrics) WritePrometheus(_ context.Context, out *strings.Builder) {
	if m == nil || out == nil {
		return
	}
	m.mu.Lock()
	names := make([]string, 0, len(m.planes))
	snapshot := make(map[string]dpopPlaneCounters, len(m.planes))
	for plane, counts := range m.planes {
		names = append(names, plane)
		snapshot[plane] = *counts
	}
	m.mu.Unlock()

	slices.Sort(names)

	out.WriteString("# HELP " + metricDPoPReplayRejections + " DPoP proofs rejected as replays, partitioned by plane.\n")
	out.WriteString("# TYPE " + metricDPoPReplayRejections + " counter\n")
	for _, plane := range names {
		fmt.Fprintf(out, "%s{plane=%q} %d\n", metricDPoPReplayRejections, plane, snapshot[plane].replayRejections)
	}

	out.WriteString("# HELP " + metricDPoPCapacityRejections + " DPoP proofs rejected due to replay store capacity limits, partitioned by plane.\n")
	out.WriteString("# TYPE " + metricDPoPCapacityRejections + " counter\n")
	for _, plane := range names {
		fmt.Fprintf(out, "%s{plane=%q} %d\n", metricDPoPCapacityRejections, plane, snapshot[plane].capacityRejections)
	}

	out.WriteString("# HELP " + metricDPoPStoreErrors + " DPoP proofs failed closed due to replay store unavailability or errors, partitioned by plane.\n")
	out.WriteString("# TYPE " + metricDPoPStoreErrors + " counter\n")
	for _, plane := range names {
		fmt.Fprintf(out, "%s{plane=%q} %d\n", metricDPoPStoreErrors, plane, snapshot[plane].storeErrors)
	}
}

func (m *DPoPReplayMetrics) countersLocked(plane string) *dpopPlaneCounters {
	label := normalizeDPoPPlaneLabel(plane)
	entry, ok := m.planes[label]
	if !ok {
		entry = &dpopPlaneCounters{}
		m.planes[label] = entry
	}
	return entry
}

func normalizeDPoPPlaneLabel(plane string) string {
	trimmed := strings.TrimSpace(plane)
	if trimmed == "" {
		return defaultDPoPPlaneLabel
	}
	return trimmed
}
