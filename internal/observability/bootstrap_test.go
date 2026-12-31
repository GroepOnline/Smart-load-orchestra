package observability

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/getsentry/sentry-go"
)

func TestNewRuntimeFromEnvDisabledByDefault(t *testing.T) {
	t.Setenv("CHEF_LOG_LEVEL", "")
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_HEADERS", "")
	t.Setenv("SENTRY_DSN", "")

	var buf bytes.Buffer
	rt, err := NewRuntimeFromEnv("relay", "1.2.3", "", &buf)
	if err != nil {
		t.Fatalf("NewRuntimeFromEnv disabled: %v", err)
	}
	defer func() { _ = rt.Shutdown(context.Background()) }()

	if rt.Logger == nil {
		t.Fatal("expected non-nil logger")
	}
	if rt.Tracker != nil {
		t.Fatal("expected nil Tracker when SENTRY_DSN is empty")
	}
	if rt.Exporter != nil {
		t.Fatal("expected nil Exporter when OTLP endpoint is empty")
	}
}

func TestRuntimeConfigFromEnvValidation(t *testing.T) {
	t.Run("rejects invalid log level", func(t *testing.T) {
		if _, err := RuntimeConfigFromEnv("runner", "1.0.0", "bogus", &bytes.Buffer{}); err == nil {
			t.Fatal("expected invalid log level error")
		}
	})
	t.Run("rejects OTLP endpoint without positive timeout", func(t *testing.T) {
		t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:4318")
		t.Setenv("CHEF_OTLP_EXPORT_TIMEOUT_MS", "0")
		if _, err := RuntimeConfigFromEnv("bridge", "1.0.0", "", &bytes.Buffer{}); err == nil {
			t.Fatal("expected error for zero CHEF_OTLP_EXPORT_TIMEOUT_MS")
		}
	})
	t.Run("rejects overflow milliseconds", func(t *testing.T) {
		t.Setenv("CHEF_OTLP_EXPORT_TIMEOUT_MS", "9223372036855")
		if _, err := RuntimeConfigFromEnv("server", "1.0.0", "", &bytes.Buffer{}); err == nil {
			t.Fatal("expected overflow error")
		}
	})
	t.Run("rejects SENTRY_DSN without positive timeouts", func(t *testing.T) {
		t.Setenv("SENTRY_DSN", "https://public@example.ingest.sentry.io/1")
		t.Setenv("CHEF_SENTRY_HTTP_TIMEOUT_MS", "0")
		t.Setenv("CHEF_SENTRY_FLUSH_TIMEOUT_MS", "1000")
		if _, err := RuntimeConfigFromEnv("runner", "1.0.0", "", &bytes.Buffer{}); err == nil {
			t.Fatal("expected error for zero CHEF_SENTRY_HTTP_TIMEOUT_MS")
		}
	})
}

func TestNewRuntimeComponentUserAgentAndTracing(t *testing.T) {
	var gotUA string
	var gotHeader string
	done := make(chan struct{}, 1)

	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotUA = r.Header.Get("User-Agent")
		gotHeader = r.Header.Get("DD-API-KEY")
		select {
		case done <- struct{}{}:
		default:
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer collector.Close()

	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", collector.URL)
	t.Setenv("OTEL_EXPORTER_OTLP_HEADERS", "DD-API-KEY=secret_key_1")
	t.Setenv("CHEF_OTLP_EXPORT_TIMEOUT_MS", "2000")
	t.Setenv("SENTRY_DSN", "")

	var logBuf bytes.Buffer
	rt, err := NewRuntimeFromEnv("bridge", "2.4.0", "info", &logBuf)
	if err != nil {
		t.Fatalf("NewRuntimeFromEnv: %v", err)
	}

	h := rt.WrapHTTP(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	}))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/webhook", nil))
	if rec.Header().Get("traceparent") == "" {
		t.Fatal("expected traceparent response header from WrapHTTP")
	}

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("collector did not receive span")
	}
	if err := rt.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if gotUA != "chefgroep-exec-bridge/2.4.0" {
		t.Errorf("User-Agent = %q; want chefgroep-exec-bridge/2.4.0", gotUA)
	}
	if gotHeader != "secret_key_1" {
		t.Errorf("DD-API-KEY = %q; want secret_key_1", gotHeader)
	}
}

func TestRunWorkerPanicRecoveryAndSentryCapture(t *testing.T) {
	transport := &recordingSentryTransport{}
	tracker, err := NewErrorTracker(ErrorTrackingConfig{
		Component:   "runner",
		DSN:         "https://abc@example.invalid/1",
		Environment: "test",
		Release:     "1.0.0",
		HTTPTimeout: time.Second,
		transport:   transport,
	})
	if err != nil {
		t.Fatalf("NewErrorTracker: %v", err)
	}
	defer tracker.Close()

	var logBuf bytes.Buffer
	logger := NewLogger(slog.LevelInfo, &logBuf)

	RunWorker(context.Background(), tracker, logger, "schedule_ticker", func(ctx context.Context) {
		AddBreadcrumb(ctx, "scheduler", "tick started", map[string]any{"token": "top_secret_val"})
		panic("boom with api_key=my_secret_123")
	})

	logs := logBuf.String()
	if !strings.Contains(logs, "background worker panicked") || !strings.Contains(logs, "schedule_ticker") {
		t.Fatalf("expected panic log record with worker name, got: %s", logs)
	}
	if strings.Contains(logs, "my_secret_123") {
		t.Fatalf("secret leaked in panic log: %s", logs)
	}

	events := transport.captured()
	if len(events) != 1 {
		t.Fatalf("captured %d Sentry events; want 1", len(events))
	}
	if events[0].Tags["worker"] != "schedule_ticker" {
		t.Errorf("worker tag = %q; want schedule_ticker", events[0].Tags["worker"])
	}
	if strings.Contains(events[0].Message, "my_secret_123") {
		t.Errorf("secret leaked in Sentry event message: %q", events[0].Message)
	}
	for _, ex := range events[0].Exception {
		if strings.Contains(ex.Value, "my_secret_123") {
			t.Errorf("secret leaked in Sentry exception: %q", ex.Value)
		}
	}
}

func TestRunTracedWorkerCapturesErrorAndExportsSpan(t *testing.T) {
	transport := &recordingSentryTransport{}
	tracker, err := NewErrorTracker(ErrorTrackingConfig{
		Component:   "bridge",
		DSN:         "https://abc@example.invalid/1",
		Release:     "1.0.0",
		HTTPTimeout: time.Second,
		transport:   transport,
	})
	if err != nil {
		t.Fatalf("NewErrorTracker: %v", err)
	}
	defer tracker.Close()

	var spanCount int
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b := decodeOTLPRequest(t, r)
		spanCount += len(b.spans)
		w.WriteHeader(http.StatusOK)
	}))
	defer collector.Close()

	exp, err := NewExporter(ExporterConfig{
		Endpoint:       collector.URL,
		Client:         collector.Client(),
		ServiceName:    "chef-bridge",
		ServiceVersion: "1.0.0",
		ExportTimeout:  2 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewExporter: %v", err)
	}
	rt := &Runtime{
		Logger:             NewLogger(slog.LevelInfo, &bytes.Buffer{}),
		Tracker:            tracker,
		Exporter:           exp,
		SentryFlushTimeout: time.Second,
	}

	errBoom := errors.New("admission failed")
	gotErr := rt.RunTracedWorker(context.Background(), "poll_worker", "bridge.poll", func(ctx context.Context) error {
		if SpanFromContext(ctx) == nil {
			t.Error("expected span in worker context")
		}
		if sentry.GetHubFromContext(ctx) == nil {
			t.Error("expected Sentry hub in worker context")
		}
		return errBoom
	})
	if !errors.Is(gotErr, errBoom) {
		t.Fatalf("RunTracedWorker err = %v; want %v", gotErr, errBoom)
	}
	if err := rt.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if spanCount != 1 {
		t.Fatalf("exported %d spans; want 1", spanCount)
	}
	if len(transport.captured()) != 1 {
		t.Fatalf("captured %d Sentry events; want 1", len(transport.captured()))
	}
}

func TestRuntimeConfigFromEnvPropagatesDeploymentEnvToSentry(t *testing.T) {
	t.Setenv("DD_ENV", "staging")
	t.Setenv("SENTRY_ENVIRONMENT", "")
	t.Setenv("OTEL_DEPLOYMENT_ENVIRONMENT", "")
	t.Setenv("SENTRY_DSN", "")
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")

	cfg, err := RuntimeConfigFromEnv("server", "1.0.0", "", &bytes.Buffer{})
	if err != nil {
		t.Fatalf("RuntimeConfigFromEnv: %v", err)
	}
	if cfg.Sentry.Environment != "staging" {
		t.Fatalf("Sentry.Environment = %q; want staging", cfg.Sentry.Environment)
	}
}

func TestExporterConcurrentShutdownWaitsForDrain(t *testing.T) {
	inFlight := make(chan struct{})
	release := make(chan struct{})
	var exported int
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b := decodeOTLPRequest(t, r)
		select {
		case <-inFlight:
		default:
			close(inFlight)
		}
		<-release
		exported += len(b.spans)
		w.WriteHeader(http.StatusOK)
	}))
	defer collector.Close()

	exp, err := NewExporter(ExporterConfig{
		Endpoint:       collector.URL,
		Client:         collector.Client(),
		ServiceName:    "chef-server",
		ServiceVersion: "1.0.0",
		ExportTimeout:  2 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewExporter: %v", err)
	}
	_, span := StartSpan(context.Background(), "slow.op")
	FinishSpan(span, http.StatusOK, exp)

	<-inFlight
	firstDone := make(chan error, 1)
	go func() { firstDone <- exp.Shutdown(context.Background()) }()

	secondDone := make(chan error, 1)
	go func() { secondDone <- exp.Shutdown(context.Background()) }()

	select {
	case err := <-secondDone:
		t.Fatalf("second Shutdown returned early (%v) before drain finished", err)
	case <-time.After(30 * time.Millisecond):
	}

	close(release)
	if err := <-firstDone; err != nil {
		t.Fatalf("first Shutdown: %v", err)
	}
	if err := <-secondDone; err != nil {
		t.Fatalf("second Shutdown: %v", err)
	}
	if exported != 1 {
		t.Fatalf("exported %d spans; want 1", exported)
	}
}
