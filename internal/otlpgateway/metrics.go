package otlpgateway

import (
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
)

const (
	PlatformDatadogEU = "datadog_eu"
	PlatformSentry    = "sentry"
	PlatformPostHogEU = "posthog_eu"
)

var (
	coreServices = []string{
		"Smart-load-orchestra",
		"chefgroep-auth",
		"chefgroep-status",
		"spoor",
		"chef-hub",
	}
	corePlatforms = []string{
		PlatformDatadogEU,
		PlatformSentry,
		PlatformPostHogEU,
	}
)

// ParitySnapshot is the JSON payload returned by GET /v1/parity.
type ParitySnapshot struct {
	ActivePairs    int                        `json:"active_pairs"`
	TotalPairs     int                        `json:"total_pairs"`
	IngestedTotal  int64                      `json:"ingested_total"`
	ExportedTotal  int64                      `json:"exported_total"`
	DroppedTotal   int64                      `json:"dropped_total"`
	DropRate       float64                    `json:"drop_rate"`
	QueueDepth     int                        `json:"queue_depth"`
	SpilloverBytes int64                      `json:"spillover_bytes"`
	Pairs          map[string]map[string]bool `json:"pairs"`
}

// Metrics tracks gateway health, queue depth, drop counters, and non-synthetic
// 15-pair live parity across core services and platforms.
type Metrics struct {
	ingested       atomic.Int64
	exported       atomic.Int64
	dropped        atomic.Int64
	spilloverBytes atomic.Int64

	mu    sync.RWMutex
	pairs map[string]map[string]bool
}

// NewMetrics initializes zeroed gateway metrics and 15-pair parity tracking.
func NewMetrics() *Metrics {
	pairs := make(map[string]map[string]bool, len(coreServices))
	for _, svc := range coreServices {
		platforms := make(map[string]bool, len(corePlatforms))
		for _, p := range corePlatforms {
			platforms[p] = false
		}
		pairs[svc] = platforms
	}
	return &Metrics{pairs: pairs}
}

func (m *Metrics) recordIngested(n int64) {
	m.ingested.Add(n)
}

func (m *Metrics) recordExported(service, platform string, synthetic bool) {
	m.exported.Add(1)
	if synthetic {
		return
	}
	canonical := NormalizeServiceName(service)
	m.mu.Lock()
	if row, ok := m.pairs[canonical]; ok {
		if _, knownPlatform := row[platform]; knownPlatform {
			row[platform] = true
		}
	}
	m.mu.Unlock()
}

func (m *Metrics) recordDropped(n int64) {
	m.dropped.Add(n)
}

func (m *Metrics) setSpilloverBytes(n int64) {
	m.spilloverBytes.Store(n)
}

// Snapshot returns the current parity and health metrics.
func (m *Metrics) Snapshot(queueDepth int) ParitySnapshot {
	ingested := m.ingested.Load()
	exported := m.exported.Load()
	dropped := m.dropped.Load()
	var dropRate float64
	if ingested > 0 {
		dropRate = float64(dropped) / float64(ingested)
	}

	m.mu.RLock()
	pairsCopy := make(map[string]map[string]bool, len(m.pairs))
	active := 0
	total := 0
	for _, svc := range coreServices {
		row := make(map[string]bool, len(corePlatforms))
		for _, p := range corePlatforms {
			v := m.pairs[svc][p]
			row[p] = v
			total++
			if v {
				active++
			}
		}
		pairsCopy[svc] = row
	}
	m.mu.RUnlock()

	return ParitySnapshot{
		ActivePairs:    active,
		TotalPairs:     total,
		IngestedTotal:  ingested,
		ExportedTotal:  exported,
		DroppedTotal:   dropped,
		DropRate:       dropRate,
		QueueDepth:     queueDepth,
		SpilloverBytes: m.spilloverBytes.Load(),
		Pairs:          pairsCopy,
	}
}

// WritePrometheus writes Prometheus text exposition for gateway metrics.
func (m *Metrics) WritePrometheus(out *strings.Builder, queueDepth int) {
	snap := m.Snapshot(queueDepth)
	fmt.Fprintf(out, "# TYPE otlp_gateway_ingested_total counter\notlp_gateway_ingested_total %d\n", snap.IngestedTotal)
	fmt.Fprintf(out, "# TYPE otlp_gateway_exported_total counter\notlp_gateway_exported_total %d\n", snap.ExportedTotal)
	fmt.Fprintf(out, "# TYPE otlp_gateway_dropped_total counter\notlp_gateway_dropped_total %d\n", snap.DroppedTotal)
	fmt.Fprintf(out, "# TYPE otlp_gateway_queue_depth gauge\notlp_gateway_queue_depth %d\n", snap.QueueDepth)
	fmt.Fprintf(out, "# TYPE otlp_gateway_spillover_bytes gauge\notlp_gateway_spillover_bytes %d\n", snap.SpilloverBytes)
	fmt.Fprintf(out, "# TYPE otlp_gateway_live_parity_active_pairs gauge\notlp_gateway_live_parity_active_pairs %d\n", snap.ActivePairs)
	out.WriteString("# TYPE otlp_gateway_live_parity_pair gauge\n")
	services := slices.Clone(coreServices)
	slices.Sort(services)
	for _, svc := range services {
		for _, p := range corePlatforms {
			val := 0
			if snap.Pairs[svc][p] {
				val = 1
			}
			fmt.Fprintf(out, "otlp_gateway_live_parity_pair{service=%q,platform=%q} %d\n", svc, p, val)
		}
	}
}
