package serverapp

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/getsentry/sentry-go"

	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
)

func TestServeMetricsExposesOTLPDropAndFailureCounters(t *testing.T) {
	var sawHeader atomic.Bool
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("DD-API-KEY") == "dd_test_key" {
			sawHeader.Store(true)
		}
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer collector.Close()

	exp, err := observability.NewExporter(observability.ExporterConfig{
		Endpoint:       collector.URL,
		RawHeaders:     "DD-API-KEY=dd_test_key",
		Client:         collector.Client(),
		ServiceName:    "chef-server",
		ServiceVersion: "1.0.0",
		ExportTimeout:  2 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewExporter: %v", err)
	}
	defer func() { _ = exp.Shutdown(context.Background()) }()

	health, err := observability.NewHealth([]string{"control"}, nil)
	if err != nil {
		t.Fatalf("NewHealth: %v", err)
	}
	metrics := newServeMetrics(serverConfig{planes: []string{"control"}}, health, exp)

	// Trigger one span that fails with 500 on the collector.
	h := observability.Trace(exp)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if err := exp.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if !sawHeader.Load() {
		t.Fatal("expected OTEL_EXPORTER_OTLP_HEADERS DD-API-KEY on collector request")
	}

	rec := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body, err := io.ReadAll(rec.Result().Body)
	if err != nil {
		t.Fatalf("read /metrics: %v", err)
	}
	text := string(body)
	if !strings.Contains(text, "chef_orchestrator_otlp_spans_dropped_total ") {
		t.Fatalf("missing chef_orchestrator_otlp_spans_dropped_total in /metrics:\n%s", text)
	}
	if !strings.Contains(text, "chef_orchestrator_otlp_spans_export_failed_total 1\n") {
		t.Fatalf("missing chef_orchestrator_otlp_spans_export_failed_total 1 in /metrics:\n%s", text)
	}
}

func TestBackgroundWorkerGroupRecoversPanicWithScopedSentryHub(t *testing.T) {
	var sentryPosts atomic.Int64
	sentrySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		sentryPosts.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer sentrySrv.Close()

	dsn := strings.Replace(sentrySrv.URL, "http://", "http://public@", 1) + "/1"
	tracker, err := observability.NewErrorTracker(observability.ErrorTrackingConfig{
		Component:   "server",
		DSN:         dsn,
		Release:     "test",
		HTTPTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewErrorTracker: %v", err)
	}
	defer tracker.Close()

	var logBuf bytes.Buffer
	logger := observability.NewLogger(slog.LevelInfo, &logBuf)

	group := newBackgroundWorkerGroup(context.Background())
	group.setObservability(logger, tracker)

	var hadHub atomic.Bool
	done := make(chan struct{})
	group.Go("node_reaper_maintenance", func(ctx context.Context) {
		defer close(done)
		hadHub.Store(sentry.GetHubFromContext(ctx) != nil)
		panic("unexpected worker crash")
	})

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not finish")
	}

	drain, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := group.Shutdown(drain); err != nil {
		t.Fatalf("group.Shutdown: %v", err)
	}
	tracker.Flush(drain)

	if !hadHub.Load() {
		t.Fatal("expected worker context to carry a cloned Sentry hub")
	}
	if !strings.Contains(logBuf.String(), "background worker panicked") || !strings.Contains(logBuf.String(), "node_reaper_maintenance") {
		t.Fatalf("expected scrubbed panic log record, got: %s", logBuf.String())
	}
	if sentryPosts.Load() == 0 {
		t.Fatal("expected Sentry envelope POST for recovered worker panic")
	}
}
