package observability

import (
	"context"
	"errors"
	"fmt"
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
	failing := errors.New("valkey unreachable")
	m := NewMetrics(MetricsConfig{
		Version: "dev",
		Planes:  []string{"control"},
		Readiness: func(context.Context) map[string]error {
			return map[string]error{"valkey": failing, "planes": nil}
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
	if got := pathLabel(req); got != "/raw/path" {
		t.Errorf("pathLabel = %q; want URL path", got)
	}
	req.Pattern = "GET /raw/path"
	if got := pathLabel(req); got != "/raw/path" {
		t.Errorf("pathLabel = %q; want route part of pattern", got)
	}
}
