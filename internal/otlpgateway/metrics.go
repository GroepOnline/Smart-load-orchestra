package otlpgateway

import (
	"fmt"
	"slices"
	"strings"
	"sync"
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
	ActivePairs           int                        `json:"active_pairs"`
	TotalPairs            int                        `json:"total_pairs"`
	IngestedTotal         int64                      `json:"ingested_total"`
	ExportedTotal         int64                      `json:"exported_total"`
	DroppedTotal          int64                      `json:"dropped_total"`
	DropRate              float64                    `json:"drop_rate"`
	QueueDepth            int                        `json:"queue_depth"`
	SpilloverBytes        int64                      `json:"spillover_bytes"`
	SpilloverCorruptTotal int64                      `json:"spillover_corrupt_total"`
	Pairs                 map[string]map[string]bool `json:"pairs"`
}

// Metrics tracks gateway health, queue depth, drop counters, and non-synthetic
// 15-pair live parity across core services and platforms.
type Metrics struct {
	mu               sync.RWMutex
	ingested         int64
	exported         int64
	dropped          int64
	spilloverBytes   int64
	spilloverCorrupt int64
	pairs            map[string]map[string]bool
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
	m.mu.Lock()
	m.ingested += n
	m.mu.Unlock()
}

func (m *Metrics) recordExported(service, platform string, synthetic bool) {
	m.mu.Lock()
	m.exported++
	if !synthetic {
		canonical := NormalizeServiceName(service)
		if row, ok := m.pairs[canonical]; ok {
			if _, knownPlatform := row[platform]; knownPlatform {
				row[platform] = true
			}
		}
	}
	m.mu.Unlock()
}

func (m *Metrics) recordDropped(n int64) {
	m.mu.Lock()
	m.dropped += n
	m.mu.Unlock()
}

func (m *Metrics) setSpilloverBytes(n int64) {
	m.mu.Lock()
	m.spilloverBytes = n
	m.mu.Unlock()
}

func (m *Metrics) recordSpilloverCorrupt(n int64) {
	m.mu.Lock()
	m.spilloverCorrupt += n
	m.mu.Unlock()
}

// Snapshot returns the current parity and health metrics.
func (m *Metrics) Snapshot(queueDepth int) ParitySnapshot {
	m.mu.RLock()
	ingested := m.ingested
	exported := m.exported
	dropped := m.dropped
	spilloverBytes := m.spilloverBytes
	spilloverCorrupt := m.spilloverCorrupt
	var dropRate float64
	if ingested > 0 {
		dropRate = float64(dropped) / float64(ingested)
	}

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
		ActivePairs:           active,
		TotalPairs:            total,
		IngestedTotal:         ingested,
		ExportedTotal:         exported,
		DroppedTotal:          dropped,
		DropRate:              dropRate,
		QueueDepth:            queueDepth,
		SpilloverBytes:        spilloverBytes,
		SpilloverCorruptTotal: spilloverCorrupt,
		Pairs:                 pairsCopy,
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
	fmt.Fprintf(out, "# TYPE otlp_gateway_spillover_corrupt_total counter\notlp_gateway_spillover_corrupt_total %d\n", snap.SpilloverCorruptTotal)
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
