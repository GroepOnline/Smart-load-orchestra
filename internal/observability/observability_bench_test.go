package observability

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"
)

var (
	benchSpanCtx SinkSpanContext
	benchBool    bool
	benchString  string
	benchLen     int
)

// SinkSpanContext prevents dead-code elimination in benchmarks.
type SinkSpanContext = SpanContext

func BenchmarkObserveRequest(b *testing.B) {
	m := NewMetrics(MetricsConfig{Version: "1.0.0", Planes: []string{"control", "node"}})
	// Warm the series map to measure steady-state per-request overhead.
	m.ObserveRequest(http.MethodPost, "/v1/jobs", http.StatusAccepted, 12*time.Millisecond)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		m.ObserveRequest(http.MethodPost, "/v1/jobs", http.StatusAccepted, 12*time.Millisecond)
	}
}

func BenchmarkMetricsExposition(b *testing.B) {
	m := NewMetrics(MetricsConfig{
		Version: "1.2.3",
		Planes:  []string{"control", "node", "telemetry"},
		Readiness: func(context.Context) map[string]error {
			return map[string]error{"valkey": nil, "planes": nil}
		},
		BudgetSettlementCounts: func() (uint64, uint64) {
			return 420, 3
		},
	})
	paths := []string{
		"/healthz",
		"/readyz",
		"/metrics",
		"/v1/jobs",
		"/v1/jobs/{id}",
		"/v1/pools",
		"/v1/leases/{id}/heartbeat",
		"/v1/events",
		"/v1/nodes/{sysId}/register",
		"_unmatched",
	}
	for _, p := range paths {
		m.ObserveRequest(http.MethodGet, p, http.StatusOK, 8*time.Millisecond)
		m.ObserveRequest(http.MethodPost, p, http.StatusServiceUnavailable, 150*time.Millisecond)
	}
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		var out strings.Builder
		m.writeExposition(ctx, &out)
		benchLen = out.Len()
	}
}

func BenchmarkParseTraceparentValid(b *testing.B) {
	header := "00-" + testTraceID + "-" + testSpanID + "-01"
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		benchSpanCtx, benchBool = ParseTraceparent(header)
	}
}

func BenchmarkParseTraceparentFutureVersion(b *testing.B) {
	header := "01-" + testTraceID + "-" + testSpanID + "-01-extra-field"
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		benchSpanCtx, benchBool = ParseTraceparent(header)
	}
}

func BenchmarkParseTraceparentInvalid(b *testing.B) {
	header := "00-4BF92F3577B34DA6A3CE929D0E0E4736-" + testSpanID + "-01"
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		benchSpanCtx, benchBool = ParseTraceparent(header)
	}
}

func BenchmarkSpanContextTraceparent(b *testing.B) {
	sc, ok := ParseTraceparent("00-" + testTraceID + "-" + testSpanID + "-01")
	if !ok {
		b.Fatal("setup traceparent failed")
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		benchString = sc.Traceparent()
	}
}
