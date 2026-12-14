package observability

import (
	"context"
	"fmt"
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
	ExtraExposition        func(ctx context.Context, out *strings.Builder)
}

type seriesKey struct {
	method string
	path   string
	code   string
}

type series struct {
	count   uint64
	sum     float64
	buckets []uint64
}

// Metrics is a small zero-dependency registry that renders the Prometheus /
// OpenMetrics 0.0.4 text format. It tracks build info, active planes, per-check
// readiness, HTTP request counts and request duration histograms.
type Metrics struct {
	cfg     MetricsConfig
	buckets []float64
	mu      sync.Mutex
	series  map[seriesKey]*series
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
	cfgCopy := cfg
	cfgCopy.Planes = append([]string(nil), cfg.Planes...)
	cfgCopy.DurationBuckets = nil
	return &Metrics{
		cfg:     cfgCopy,
		buckets: buckets,
		series:  make(map[seriesKey]*series),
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
	key := seriesKey{method: normalizeMethod(method), path: path, code: strconv.Itoa(code)}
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
		start := time.Now()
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
		_, _ = w.Write([]byte(body.String()))
	})
}

func (m *Metrics) writeExposition(ctx context.Context, out *strings.Builder) {
	writeMetricHead(out, metricBuildInfo, "Build and version information for the chef orchestrator.", "gauge")
	fmt.Fprintf(out, "%s{version=%s} 1\n", metricBuildInfo, quote(m.cfg.Version))

	writeMetricHead(out, metricPlaneActive, "Configured planes that are active in this process.", "gauge")
	for _, plane := range m.cfg.Planes {
		fmt.Fprintf(out, "%s{plane=%s} 1\n", metricPlaneActive, quote(plane))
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
			ready := 0
			if checks[name] == nil {
				ready = 1
			}
			fmt.Fprintf(out, "%s{check=%s} %d\n", metricReadiness, quote(name), ready)
		}
	}
	if m.cfg.BudgetSettlementCounts != nil {
		settled, failed := m.cfg.BudgetSettlementCounts()
		writeMetricHead(out, metricSettlement, "Budget settlement calls by result, including retries.", "counter")
		fmt.Fprintf(out, "%s{result=\"settled\"} %d\n", metricSettlement, settled)
		fmt.Fprintf(out, "%s{result=\"failed\"} %d\n", metricSettlement, failed)
	}
	if m.cfg.ExtraExposition != nil {
		m.cfg.ExtraExposition(ctx, out)
	}

	m.mu.Lock()
	snapshot := make(map[seriesKey]series, len(m.series))
	for key, entry := range m.series {
		copied := series{count: entry.count, sum: entry.sum, buckets: append([]uint64(nil), entry.buckets...)}
		snapshot[key] = copied
	}
	m.mu.Unlock()

	keys := make([]seriesKey, 0, len(snapshot))
	for key := range snapshot {
		keys = append(keys, key)
	}
	slices.SortFunc(keys, func(a, b seriesKey) int {
		if cmp := strings.Compare(a.path, b.path); cmp != 0 {
			return cmp
		}
		if cmp := strings.Compare(a.method, b.method); cmp != 0 {
			return cmp
		}
		return strings.Compare(a.code, b.code)
	})

	writeMetricHead(out, metricRequestsTotal, "HTTP requests handled, partitioned by method, path and response code.", "counter")
	for _, key := range keys {
		fmt.Fprintf(out, "%s{code=%s,method=%s,path=%s} %d\n",
			metricRequestsTotal, quote(key.code), quote(key.method), quote(key.path), snapshot[key].count)
	}

	writeMetricHead(out, metricDuration, "HTTP request duration in seconds.", "histogram")
	for _, key := range keys {
		entry := snapshot[key]
		var cumulative uint64
		for i, bound := range m.buckets {
			cumulative += entry.buckets[i]
			fmt.Fprintf(out, "%s_bucket{code=%s,le=%s,method=%s,path=%s} %d\n",
				metricDuration, quote(key.code), quote(formatBound(bound)), quote(key.method), quote(key.path), cumulative)
		}
		fmt.Fprintf(out, "%s_bucket{code=%s,le=\"+Inf\",method=%s,path=%s} %d\n",
			metricDuration, quote(key.code), quote(key.method), quote(key.path), entry.count)
		fmt.Fprintf(out, "%s_sum{code=%s,method=%s,path=%s} %s\n",
			metricDuration, quote(key.code), quote(key.method), quote(key.path), formatBound(entry.sum))
		fmt.Fprintf(out, "%s_count{code=%s,method=%s,path=%s} %d\n",
			metricDuration, quote(key.code), quote(key.method), quote(key.path), entry.count)
	}
}

func writeMetricHead(out *strings.Builder, name, help, kind string) {
	fmt.Fprintf(out, "# HELP %s %s\n# TYPE %s %s\n", name, help, name, kind)
}

func formatBound(v float64) string {
	return strconv.FormatFloat(v, 'g', -1, 64)
}

func quote(value string) string {
	replacer := strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)
	return `"` + replacer.Replace(value) + `"`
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
