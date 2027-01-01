package observability

import (
	"context"
	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"io"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

var defaultDurationBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

// DefaultDurationBuckets returns a fresh copy of the fallback histogram
// boundaries (in seconds) for HTTP request duration. Deployments override them
// through MetricsConfig.DurationBuckets.
func DefaultDurationBuckets() []float64 {
	return append([]float64(nil), defaultDurationBuckets...)
}

const (
	metricBuildInfo     = "chef_orchestrator_build_info"
	metricPlaneActive   = "chef_orchestrator_plane_active"
	metricReadiness     = "chef_orchestrator_readiness"
	metricRequestsTotal = "chef_orchestrator_http_requests_total"
	metricDuration      = "chef_orchestrator_http_request_duration_seconds"
	metricSettlement    = "chef_orchestrator_budget_settlement_calls_total"
	unmatchedPathLabel  = "_unmatched"
	otherMethodLabel    = "OTHER"
)

// MetricsConfig carries the Class-B/C inputs for the metrics registry.
// Readiness, when set, is evaluated at scrape time and exported as the
// chef_orchestrator_readiness gauge per check name (1 = ready, 0 = failing).
type MetricsConfig struct {
	Version                string
	Planes                 []string
	DurationBuckets        []float64
	Readiness              func(ctx context.Context) map[string]error
	BudgetSettlementCounts func() (settled, failed uint64)
	OrphanReconcile        *OrphanReconcileMetrics
	ExtraExposition        func(ctx context.Context, out *strings.Builder)
}

type seriesKey struct {
	method string
	path   string
	code   int
}

type series struct {
	count   uint64
	sum     float64
	buckets []uint64
}

type seriesSnapshot struct {
	key     seriesKey
	codeStr string
	count   uint64
	sum     float64
	buckets []uint64
}

// Metrics is a small zero-dependency registry that renders the Prometheus /
// OpenMetrics 0.0.4 text format. It tracks build info, active planes, per-check
// readiness, HTTP request counts and request duration histograms.
type Metrics struct {
	cfg          MetricsConfig
	buckets      []float64
	bucketLabels []string
	mu           sync.Mutex
	series       map[seriesKey]*series
}

// NewMetrics validates bucket configuration and returns an empty registry.
// Non-positive, NaN, and infinite bucket bounds are ignored; if no valid
// bounds remain, DefaultDurationBuckets() is used.
func NewMetrics(cfg MetricsConfig) *Metrics {
	buckets := make([]float64, 0, len(cfg.DurationBuckets))
	for _, b := range cfg.DurationBuckets {
		if math.IsNaN(b) || math.IsInf(b, 0) || b <= 0 {
			continue
		}
		buckets = append(buckets, b)
	}
	if len(buckets) == 0 {
		buckets = DefaultDurationBuckets()
	}
	slices.Sort(buckets)
	buckets = slices.Compact(buckets)
	bucketLabels := make([]string, len(buckets))
	for i, b := range buckets {
		bucketLabels[i] = quote(formatBound(b))
	}
	cfgCopy := cfg
	cfgCopy.Planes = append([]string(nil), cfg.Planes...)
	cfgCopy.DurationBuckets = nil
	return &Metrics{
		cfg:          cfgCopy,
		buckets:      buckets,
		bucketLabels: bucketLabels,
		series:       make(map[seriesKey]*series),
	}
}

func normalizeMethod(method string) string {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodPost,
		http.MethodPut, http.MethodPatch, http.MethodDelete,
		http.MethodOptions:
		return method
	default:
		return otherMethodLabel
	}
}

// ObserveRequest records one finished HTTP request.
func (m *Metrics) ObserveRequest(method, path string, code int, d time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	key := seriesKey{method: normalizeMethod(method), path: path, code: code}
	entry, ok := m.series[key]
	if !ok {
		entry = &series{buckets: make([]uint64, len(m.buckets)+1)}
		m.series[key] = entry
	}
	entry.count++
	seconds := d.Seconds()
	entry.sum += seconds
	for i, bound := range m.buckets {
		if seconds <= bound {
			entry.buckets[i]++
			return
		}
	}
	entry.buckets[len(m.buckets)]++
}

// Instrument wraps a handler so every request updates the registry. The path
// label uses the ServeMux route pattern when matched and collapses unmatched
// routes to "_unmatched" to keep cardinality bounded.
func (m *Metrics) Instrument(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		recorder := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		start := clock.Now()
		next.ServeHTTP(recorder, r)
		m.ObserveRequest(r.Method, pathLabel(r), recorder.status, time.Since(start))
	})
}

func pathLabel(r *http.Request) string {
	if r.Pattern == "" {
		return unmatchedPathLabel
	}
	// ServeMux patterns may carry a "<METHOD> " prefix (e.g. "GET /healthz",
	// which also serves HEAD); the method already has its own label, so keep
	// only the route part.
	if _, route, ok := strings.Cut(r.Pattern, " "); ok {
		return route
	}
	return r.Pattern
}

// Handler returns an http.Handler that renders the current registry in the
// Prometheus/OpenMetrics 0.0.4 text exposition format.
func (m *Metrics) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body strings.Builder
		m.writeExposition(r.Context(), &body)
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_, _ = io.WriteString(w, body.String())
	})
}

func (m *Metrics) writeExposition(ctx context.Context, out *strings.Builder) {
	var numBuf [32]byte
	out.Grow(256 + len(m.cfg.Planes)*64)

	m.writeStaticExposition(ctx, out, &numBuf)

	snaps := m.snapshotSeries()
	out.Grow(len(snaps) * (len(m.buckets) + 4) * 112)

	writeMetricHead(out, metricRequestsTotal, "HTTP requests handled, partitioned by method, path and response code.", "counter")
	for i := range snaps {
		snap := &snaps[i]
		out.WriteString(metricRequestsTotal)
		out.WriteString(`{code="`)
		out.WriteString(snap.codeStr)
		out.WriteString(`",method=`)
		writeQuoted(out, snap.key.method)
		out.WriteString(",path=")
		writeQuoted(out, snap.key.path)
		out.WriteString("} ")
		out.Write(strconv.AppendUint(numBuf[:0], snap.count, 10))
		out.WriteByte('\n')
	}

	writeMetricHead(out, metricDuration, "HTTP request duration in seconds.", "histogram")
	for i := range snaps {
		m.writeDurationSeries(out, &snaps[i], &numBuf)
	}
}

func (m *Metrics) writeStaticExposition(ctx context.Context, out *strings.Builder, numBuf *[32]byte) {
	writeMetricHead(out, metricBuildInfo, "Build and version information for the chef orchestrator.", "gauge")
	out.WriteString(metricBuildInfo)
	out.WriteString("{version=")
	writeQuoted(out, m.cfg.Version)
	out.WriteString("} 1\n")

	writeMetricHead(out, metricPlaneActive, "Configured planes that are active in this process.", "gauge")
	for _, plane := range m.cfg.Planes {
		out.WriteString(metricPlaneActive)
		out.WriteString("{plane=")
		writeQuoted(out, plane)
		out.WriteString("} 1\n")
	}

	if m.cfg.Readiness != nil {
		writeMetricHead(out, metricReadiness, "Readiness check outcome at scrape time (1 ready, 0 failing).", "gauge")
		checks := m.cfg.Readiness(ctx)
		names := make([]string, 0, len(checks))
		for name := range checks {
			names = append(names, name)
		}
		slices.Sort(names)
		for _, name := range names {
			out.WriteString(metricReadiness)
			out.WriteString("{check=")
			writeQuoted(out, name)
			if checks[name] == nil {
				out.WriteString("} 1\n")
			} else {
				out.WriteString("} 0\n")
			}
		}
	}
	if m.cfg.BudgetSettlementCounts != nil {
		settled, failed := m.cfg.BudgetSettlementCounts()
		writeMetricHead(out, metricSettlement, "Budget settlement calls by result, including retries.", "counter")
		out.WriteString(metricSettlement)
		out.WriteString("{result=\"settled\"} ")
		out.Write(strconv.AppendUint(numBuf[:0], settled, 10))
		out.WriteByte('\n')
		out.WriteString(metricSettlement)
		out.WriteString("{result=\"failed\"} ")
		out.Write(strconv.AppendUint(numBuf[:0], failed, 10))
		out.WriteByte('\n')
	}
	if m.cfg.OrphanReconcile != nil {
		m.cfg.OrphanReconcile.WritePrometheus(ctx, out)
	}
	if m.cfg.ExtraExposition != nil {
		m.cfg.ExtraExposition(ctx, out)
	}
}

func (m *Metrics) snapshotSeries() []seriesSnapshot {
	bucketWidth := len(m.buckets) + 1
	m.mu.Lock()
	n := len(m.series)
	snaps := make([]seriesSnapshot, 0, n)
	slab := make([]uint64, n*bucketWidth)
	offset := 0
	for key, entry := range m.series {
		dst := slab[offset : offset+bucketWidth]
		copy(dst, entry.buckets)
		offset += bucketWidth
		snaps = append(snaps, seriesSnapshot{
			key:     key,
			count:   entry.count,
			sum:     entry.sum,
			buckets: dst,
		})
	}
	m.mu.Unlock()

	for i := range snaps {
		snaps[i].codeStr = strconv.Itoa(snaps[i].key.code)
	}
	slices.SortFunc(snaps, func(a, b seriesSnapshot) int {
		if cmp := strings.Compare(a.key.path, b.key.path); cmp != 0 {
			return cmp
		}
		if cmp := strings.Compare(a.key.method, b.key.method); cmp != 0 {
			return cmp
		}
		return strings.Compare(a.codeStr, b.codeStr)
	})
	return snaps
}

func (m *Metrics) writeDurationSeries(out *strings.Builder, snap *seriesSnapshot, numBuf *[32]byte) {
	var cumulative uint64
	for i, leLabel := range m.bucketLabels {
		cumulative += snap.buckets[i]
		out.WriteString(metricDuration)
		out.WriteString(`_bucket{code="`)
		out.WriteString(snap.codeStr)
		out.WriteString(`",le=`)
		out.WriteString(leLabel)
		out.WriteString(",method=")
		writeQuoted(out, snap.key.method)
		out.WriteString(",path=")
		writeQuoted(out, snap.key.path)
		out.WriteString("} ")
		out.Write(strconv.AppendUint(numBuf[:0], cumulative, 10))
		out.WriteByte('\n')
	}
	out.WriteString(metricDuration)
	out.WriteString(`_bucket{code="`)
	out.WriteString(snap.codeStr)
	out.WriteString(`",le="+Inf",method=`)
	writeQuoted(out, snap.key.method)
	out.WriteString(",path=")
	writeQuoted(out, snap.key.path)
	out.WriteString("} ")
	out.Write(strconv.AppendUint(numBuf[:0], snap.count, 10))
	out.WriteByte('\n')

	out.WriteString(metricDuration)
	out.WriteString(`_sum{code="`)
	out.WriteString(snap.codeStr)
	out.WriteString(`",method=`)
	writeQuoted(out, snap.key.method)
	out.WriteString(",path=")
	writeQuoted(out, snap.key.path)
	out.WriteString("} ")
	out.Write(strconv.AppendFloat(numBuf[:0], snap.sum, 'g', -1, 64))
	out.WriteByte('\n')

	out.WriteString(metricDuration)
	out.WriteString(`_count{code="`)
	out.WriteString(snap.codeStr)
	out.WriteString(`",method=`)
	writeQuoted(out, snap.key.method)
	out.WriteString(",path=")
	writeQuoted(out, snap.key.path)
	out.WriteString("} ")
	out.Write(strconv.AppendUint(numBuf[:0], snap.count, 10))
	out.WriteByte('\n')
}

func writeMetricHead(out *strings.Builder, name, help, kind string) {
	out.WriteString("# HELP ")
	out.WriteString(name)
	out.WriteByte(' ')
	out.WriteString(help)
	out.WriteString("\n# TYPE ")
	out.WriteString(name)
	out.WriteByte(' ')
	out.WriteString(kind)
	out.WriteByte('\n')
}

func formatBound(v float64) string {
	return strconv.FormatFloat(v, 'g', -1, 64)
}

func quote(value string) string {
	var b strings.Builder
	b.Grow(len(value) + 2)
	writeQuoted(&b, value)
	return b.String()
}

func writeQuoted(out *strings.Builder, value string) {
	out.WriteByte('"')
	start := 0
	for i := 0; i < len(value); i++ {
		var esc string
		switch value[i] {
		case '\\':
			esc = `\\`
		case '"':
			esc = `\"`
		case '\n':
			esc = `\n`
		default:
			continue
		}
		if i > start {
			out.WriteString(value[start:i])
		}
		out.WriteString(esc)
		start = i + 1
	}
	if start < len(value) {
		out.WriteString(value[start:])
	}
	out.WriteByte('"')
}

// statusRecorder captures the response status code for middleware.
type statusRecorder struct {
	http.ResponseWriter
	status int
	wrote  bool
}

func (r *statusRecorder) WriteHeader(code int) {
	if r.wrote {
		r.ResponseWriter.WriteHeader(code)
		return
	}
	r.wrote = true
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

func (r *statusRecorder) Write(body []byte) (int, error) {
	if !r.wrote {
		r.WriteHeader(http.StatusOK)
	}
	return r.ResponseWriter.Write(body)
}

// Unwrap lets http.ResponseController reach the wrapped writer's optional
// interfaces (Flusher, Hijacker, ReaderFrom).
func (r *statusRecorder) Unwrap() http.ResponseWriter {
	return r.ResponseWriter
}
