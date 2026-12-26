package observability

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func scrape(t *testing.T, m *Metrics) string {
	t.Helper()
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	res := rec.Result()
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status = %d; want 200", res.StatusCode)
	}
	if ct := res.Header.Get("Content-Type"); !strings.Contains(ct, "version=0.0.4") {
		t.Errorf("Content-Type = %q; want OpenMetrics 0.0.4 text", ct)
	}
	return rec.Body.String()
}

func TestMetricsExpositionBasics(t *testing.T) {
	m := NewMetrics(MetricsConfig{Version: "1.2.3", Planes: []string{"control", "node"}})
	m.ObserveRequest(http.MethodGet, "/healthz", http.StatusOK, 4*time.Millisecond)
	m.ObserveRequest(http.MethodGet, "/healthz", http.StatusOK, 400*time.Millisecond)
	m.ObserveRequest(http.MethodPost, "/readyz", http.StatusServiceUnavailable, 50*time.Millisecond)
	out := scrape(t, m)
	for _, want := range []string{
		`# HELP chef_orchestrator_build_info`,
		`# TYPE chef_orchestrator_build_info gauge`,
		`chef_orchestrator_build_info{version="1.2.3"} 1`,
		`chef_orchestrator_plane_active{plane="control"} 1`,
		`chef_orchestrator_plane_active{plane="node"} 1`,
		`# TYPE chef_orchestrator_http_requests_total counter`,
		`chef_orchestrator_http_requests_total{code="200",method="GET",path="/healthz"} 2`,
		`chef_orchestrator_http_requests_total{code="503",method="POST",path="/readyz"} 1`,
		`# TYPE chef_orchestrator_http_request_duration_seconds histogram`,
		`chef_orchestrator_http_request_duration_seconds_bucket{code="200",le="0.005",method="GET",path="/healthz"} 1`,
		`chef_orchestrator_http_request_duration_seconds_bucket{code="200",le="0.5",method="GET",path="/healthz"} 2`,
		`chef_orchestrator_http_request_duration_seconds_bucket{code="200",le="+Inf",method="GET",path="/healthz"} 2`,
		`chef_orchestrator_http_request_duration_seconds_sum{code="200",method="GET",path="/healthz"}`,
		`chef_orchestrator_http_request_duration_seconds_count{code="200",method="GET",path="/healthz"} 2`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("exposition missing %q\n%s", want, out)
		}
	}
}

func TestMetricsReadinessGauge(t *testing.T) {
	errValkeyUnreachable := errors.New("valkey unreachable")
	m := NewMetrics(MetricsConfig{
		Version: "dev",
		Planes:  []string{"control"},
		Readiness: func(context.Context) map[string]error {
			return map[string]error{"valkey": errValkeyUnreachable, "planes": nil}
		},
	})
	out := scrape(t, m)
	if !strings.Contains(out, `chef_orchestrator_readiness{check="planes"} 1`) {
		t.Errorf("missing passing readiness gauge\n%s", out)
	}
	if !strings.Contains(out, `chef_orchestrator_readiness{check="valkey"} 0`) {
		t.Errorf("missing failing readiness gauge\n%s", out)
	}
}

func TestMetricsBudgetSettlementCounts(t *testing.T) {
	m := NewMetrics(MetricsConfig{BudgetSettlementCounts: func() (uint64, uint64) { return 3, 1 }})
	out := scrape(t, m)
	for _, want := range []string{
		`# TYPE chef_orchestrator_budget_settlement_calls_total counter`,
		`chef_orchestrator_budget_settlement_calls_total{result="settled"} 3`,
		`chef_orchestrator_budget_settlement_calls_total{result="failed"} 1`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("exposition missing %q\n%s", want, out)
		}
	}
}

func TestMetricsCustomBuckets(t *testing.T) {
	m := NewMetrics(MetricsConfig{Version: "dev", DurationBuckets: []float64{1, 0.5, 1, 0.1}})
	m.ObserveRequest(http.MethodGet, "/x", http.StatusOK, 700*time.Millisecond)
	out := scrape(t, m)
	// Buckets are sorted and deduplicated: 0.1, 0.5, 1 → a 0.7s request lands
	// in the le="1" bucket.
	if !strings.Contains(out, `le="0.1"`) || !strings.Contains(out, `le="0.5"`) {
		t.Errorf("sorted custom buckets missing\n%s", out)
	}
	if strings.Contains(out, `le="5"`) {
		t.Errorf("default bucket leaked into custom config\n%s", out)
	}
	if !strings.Contains(out, `le="1",method="GET",path="/x"} 1`) {
		t.Errorf("expected cumulative count in le=1 bucket\n%s", out)
	}
}

func TestMetricsInstrument(t *testing.T) {
	m := NewMetrics(MetricsConfig{Version: "dev"})
	var handler http.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusConflict)
		_, _ = fmt.Fprintln(w, "nope")
	})
	handler = m.Instrument(handler)
	req := httptest.NewRequest(http.MethodPut, "/instrumented", nil)
	req.Pattern = "PUT /instrumented" // ServeMux sets Pattern inside its dispatch.
	handler.ServeHTTP(httptest.NewRecorder(), req)
	out := scrape(t, m)
	if !strings.Contains(out, `chef_orchestrator_http_requests_total{code="409",method="PUT",path="/instrumented"} 1`) {
		t.Errorf("instrumented request missing or wrong labels\n%s", out)
	}
}

func TestMetricsInstrumentDefaults200(t *testing.T) {
	m := NewMetrics(MetricsConfig{Version: "dev"})
	handler := m.Instrument(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("ok"))
	}))
	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/implicit", nil))
	if !strings.Contains(scrape(t, m), `code="200"`) {
		t.Error("implicit 200 status not recorded")
	}
}

func TestQuoteEscapes(t *testing.T) {
	m := NewMetrics(MetricsConfig{Version: `v"1\2
3`})
	if out := scrape(t, m); !strings.Contains(out, `version="v\"1\\2\n3"`) {
		t.Errorf("label escaping wrong\n%s", out)
	}
}

func TestPathLabelFallback(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/raw/path", nil)
	if got := pathLabel(req); got != unmatchedPathLabel {
		t.Errorf("pathLabel(unmatched) = %q; want %q", got, unmatchedPathLabel)
	}
	req.Pattern = "GET /raw/path"
	if got := pathLabel(req); got != "/raw/path" {
		t.Errorf("pathLabel(GET pattern) = %q; want /raw/path", got)
	}
	headReq := httptest.NewRequest(http.MethodHead, "/raw/path", nil)
	headReq.Pattern = "GET /raw/path"
	if got := pathLabel(headReq); got != "/raw/path" {
		t.Errorf("pathLabel(HEAD against GET pattern) = %q; want /raw/path", got)
	}
	plainReq := httptest.NewRequest(http.MethodGet, "/plain", nil)
	plainReq.Pattern = "/plain"
	if got := pathLabel(plainReq); got != "/plain" {
		t.Errorf("pathLabel(methodless pattern) = %q; want /plain", got)
	}
}

func TestMetricsCardinalityUnmatchedHeadAndUnknownMethod(t *testing.T) {
	m := NewMetrics(MetricsConfig{Version: "dev"})
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	handler := m.Instrument(mux)

	// Unmatched 404 paths collapse to _unmatched.
	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/probe-1", nil))
	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/probe-2", nil))
	// Unmatched 405 method not allowed collapses to _unmatched.
	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/healthz", nil))
	// HEAD against "GET /healthz" strips "GET " prefix cleanly.
	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodHead, "/healthz", nil))
	// Arbitrary/unknown HTTP methods collapse to OTHER.
	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("BREW", "/probe-3", nil))
	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("WEIRD_METHOD", "/probe-4", nil))

	out := scrape(t, m)
	for _, forbidden := range []string{"/probe-1", "/probe-2", "/probe-3", "/probe-4", "GET /healthz", "BREW", "WEIRD_METHOD"} {
		if strings.Contains(out, forbidden) {
			t.Errorf("unbounded/raw label %q leaked into exposition:\n%s", forbidden, out)
		}
	}
	for _, want := range []string{
		`chef_orchestrator_http_requests_total{code="404",method="GET",path="_unmatched"} 2`,
		`chef_orchestrator_http_requests_total{code="405",method="POST",path="_unmatched"} 1`,
		`chef_orchestrator_http_requests_total{code="200",method="HEAD",path="/healthz"} 1`,
		`chef_orchestrator_http_requests_total{code="404",method="OTHER",path="_unmatched"} 2`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("exposition missing %q\n%s", want, out)
		}
	}
}

func TestMetricsFiltersInvalidBucketsAndCopiesConfig(t *testing.T) {
	// Mutating DefaultDurationBuckets() return slice must not corrupt defaults.
	def := DefaultDurationBuckets()
	def[0] = 999
	if got := DefaultDurationBuckets()[0]; got == 999 {
		t.Fatal("DefaultDurationBuckets() returned shared slice")
	}

	// Non-positive, NaN, and Inf bounds are dropped.
	planes := []string{"control"}
	m := NewMetrics(MetricsConfig{
		Version:         "dev",
		Planes:          planes,
		DurationBuckets: []float64{math.NaN(), math.Inf(1), math.Inf(-1), 0, -0.5, 0.2},
	})
	planes[0] = "mutated"
	m.ObserveRequest(http.MethodGet, "/x", http.StatusOK, 100*time.Millisecond)
	out := scrape(t, m)
	if strings.Contains(out, `le="NaN"`) || strings.Contains(out, `plane="mutated"`) {
		t.Errorf("invalid bucket or mutated plane leaked:\n%s", out)
	}
	if !strings.Contains(out, `le="0.2"`) || !strings.Contains(out, `plane="control"`) {
		t.Errorf("expected valid bucket and copied plane:\n%s", out)
	}

	// If every supplied bucket is invalid, NewMetrics falls back to defaults.
	fallback := NewMetrics(MetricsConfig{
		Version:         "dev",
		DurationBuckets: []float64{math.NaN(), math.Inf(1), -1},
	})
	fallback.ObserveRequest(http.MethodGet, "/y", http.StatusOK, 4*time.Millisecond)
	fbOut := scrape(t, fallback)
	if !strings.Contains(fbOut, `le="0.005"`) {
		t.Errorf("expected fallback default buckets when all supplied bounds are invalid:\n%s", fbOut)
	}
}

func TestObserveRequestZeroAllocs(t *testing.T) {
	m := NewMetrics(MetricsConfig{Version: "1.0.0", Planes: []string{"control"}})
	m.ObserveRequest(http.MethodGet, "/healthz", http.StatusOK, 5*time.Millisecond)
	allocs := testing.AllocsPerRun(100, func() {
		m.ObserveRequest(http.MethodGet, "/healthz", http.StatusOK, 5*time.Millisecond)
	})
	if allocs != 0 {
		t.Fatalf("ObserveRequest steady-state allocs = %v; want 0", allocs)
	}
}

func TestMetricsExpositionGoldenParity(t *testing.T) {
	errDown := errors.New("down")
	m := NewMetrics(MetricsConfig{
		Version:         "v\"1\\2\n3",
		Planes:          []string{"control", "node"},
		DurationBuckets: []float64{0.1, 1},
		Readiness: func(context.Context) map[string]error {
			return map[string]error{"valkey": errDown, "planes": nil}
		},
		BudgetSettlementCounts: func() (uint64, uint64) { return 7, 2 },
		ExtraExposition: func(_ context.Context, out *strings.Builder) {
			out.WriteString("# HELP custom_metric Custom.\n# TYPE custom_metric gauge\ncustom_metric 1\n")
		},
	})
	// Include unusual status codes to verify exact lexicographical code ordering:
	// "-1" < "100" < "1000" < "200" < "99".
	m.ObserveRequest(http.MethodGet, "/a\"b\\c\nd", 99, 50*time.Millisecond)
	m.ObserveRequest(http.MethodGet, "/a\"b\\c\nd", 200, 500*time.Millisecond)
	m.ObserveRequest(http.MethodGet, "/a\"b\\c\nd", 1000, 1500*time.Millisecond)
	m.ObserveRequest(http.MethodGet, "/a\"b\\c\nd", 100, 100*time.Millisecond)
	m.ObserveRequest(http.MethodGet, "/a\"b\\c\nd", -1, 10*time.Millisecond)

	got := scrape(t, m)
	want := strings.Join([]string{
		`# HELP chef_orchestrator_build_info Build and version information for the chef orchestrator.`,
		`# TYPE chef_orchestrator_build_info gauge`,
		`chef_orchestrator_build_info{version="v\"1\\2\n3"} 1`,
		`# HELP chef_orchestrator_plane_active Configured planes that are active in this process.`,
		`# TYPE chef_orchestrator_plane_active gauge`,
		`chef_orchestrator_plane_active{plane="control"} 1`,
		`chef_orchestrator_plane_active{plane="node"} 1`,
		`# HELP chef_orchestrator_readiness Readiness check outcome at scrape time (1 ready, 0 failing).`,
		`# TYPE chef_orchestrator_readiness gauge`,
		`chef_orchestrator_readiness{check="planes"} 1`,
		`chef_orchestrator_readiness{check="valkey"} 0`,
		`# HELP chef_orchestrator_budget_settlement_calls_total Budget settlement calls by result, including retries.`,
		`# TYPE chef_orchestrator_budget_settlement_calls_total counter`,
		`chef_orchestrator_budget_settlement_calls_total{result="settled"} 7`,
		`chef_orchestrator_budget_settlement_calls_total{result="failed"} 2`,
		`# HELP custom_metric Custom.`,
		`# TYPE custom_metric gauge`,
		`custom_metric 1`,
		`# HELP chef_orchestrator_http_requests_total HTTP requests handled, partitioned by method, path and response code.`,
		`# TYPE chef_orchestrator_http_requests_total counter`,
		`chef_orchestrator_http_requests_total{code="-1",method="GET",path="/a\"b\\c\nd"} 1`,
		`chef_orchestrator_http_requests_total{code="100",method="GET",path="/a\"b\\c\nd"} 1`,
		`chef_orchestrator_http_requests_total{code="1000",method="GET",path="/a\"b\\c\nd"} 1`,
		`chef_orchestrator_http_requests_total{code="200",method="GET",path="/a\"b\\c\nd"} 1`,
		`chef_orchestrator_http_requests_total{code="99",method="GET",path="/a\"b\\c\nd"} 1`,
		`# HELP chef_orchestrator_http_request_duration_seconds HTTP request duration in seconds.`,
		`# TYPE chef_orchestrator_http_request_duration_seconds histogram`,
		`chef_orchestrator_http_request_duration_seconds_bucket{code="-1",le="0.1",method="GET",path="/a\"b\\c\nd"} 1`,
		`chef_orchestrator_http_request_duration_seconds_bucket{code="-1",le="1",method="GET",path="/a\"b\\c\nd"} 1`,
		`chef_orchestrator_http_request_duration_seconds_bucket{code="-1",le="+Inf",method="GET",path="/a\"b\\c\nd"} 1`,
		`chef_orchestrator_http_request_duration_seconds_sum{code="-1",method="GET",path="/a\"b\\c\nd"} 0.01`,
		`chef_orchestrator_http_request_duration_seconds_count{code="-1",method="GET",path="/a\"b\\c\nd"} 1`,
		`chef_orchestrator_http_request_duration_seconds_bucket{code="100",le="0.1",method="GET",path="/a\"b\\c\nd"} 1`,
		`chef_orchestrator_http_request_duration_seconds_bucket{code="100",le="1",method="GET",path="/a\"b\\c\nd"} 1`,
		`chef_orchestrator_http_request_duration_seconds_bucket{code="100",le="+Inf",method="GET",path="/a\"b\\c\nd"} 1`,
		`chef_orchestrator_http_request_duration_seconds_sum{code="100",method="GET",path="/a\"b\\c\nd"} 0.1`,
		`chef_orchestrator_http_request_duration_seconds_count{code="100",method="GET",path="/a\"b\\c\nd"} 1`,
		`chef_orchestrator_http_request_duration_seconds_bucket{code="1000",le="0.1",method="GET",path="/a\"b\\c\nd"} 0`,
		`chef_orchestrator_http_request_duration_seconds_bucket{code="1000",le="1",method="GET",path="/a\"b\\c\nd"} 0`,
		`chef_orchestrator_http_request_duration_seconds_bucket{code="1000",le="+Inf",method="GET",path="/a\"b\\c\nd"} 1`,
		`chef_orchestrator_http_request_duration_seconds_sum{code="1000",method="GET",path="/a\"b\\c\nd"} 1.5`,
		`chef_orchestrator_http_request_duration_seconds_count{code="1000",method="GET",path="/a\"b\\c\nd"} 1`,
		`chef_orchestrator_http_request_duration_seconds_bucket{code="200",le="0.1",method="GET",path="/a\"b\\c\nd"} 0`,
		`chef_orchestrator_http_request_duration_seconds_bucket{code="200",le="1",method="GET",path="/a\"b\\c\nd"} 1`,
		`chef_orchestrator_http_request_duration_seconds_bucket{code="200",le="+Inf",method="GET",path="/a\"b\\c\nd"} 1`,
		`chef_orchestrator_http_request_duration_seconds_sum{code="200",method="GET",path="/a\"b\\c\nd"} 0.5`,
		`chef_orchestrator_http_request_duration_seconds_count{code="200",method="GET",path="/a\"b\\c\nd"} 1`,
		`chef_orchestrator_http_request_duration_seconds_bucket{code="99",le="0.1",method="GET",path="/a\"b\\c\nd"} 1`,
		`chef_orchestrator_http_request_duration_seconds_bucket{code="99",le="1",method="GET",path="/a\"b\\c\nd"} 1`,
		`chef_orchestrator_http_request_duration_seconds_bucket{code="99",le="+Inf",method="GET",path="/a\"b\\c\nd"} 1`,
		`chef_orchestrator_http_request_duration_seconds_sum{code="99",method="GET",path="/a\"b\\c\nd"} 0.05`,
		`chef_orchestrator_http_request_duration_seconds_count{code="99",method="GET",path="/a\"b\\c\nd"} 1`,
		"",
	}, "\n")
	if got != want {
		t.Fatalf("exposition mismatch:\n--- got ---\n%s\n--- want ---\n%s", got, want)
	}
}
