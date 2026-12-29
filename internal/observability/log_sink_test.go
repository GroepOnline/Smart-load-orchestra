package observability

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestNewDatadogLogExporterOptInAndValidation(t *testing.T) {
	exp, err := NewDatadogLogExporter(DatadogLogsConfig{})
	if err != nil || exp != nil {
		t.Fatalf("empty APIKey = (%v, %v); want (nil, nil)", exp, err)
	}
	// Nil receiver must be a zero-cost no-op.
	exp.Emit(LogRecord{Message: "ignored"})
	if exp.Dropped() != 0 {
		t.Errorf("nil Dropped() = %d; want 0", exp.Dropped())
	}
	if err := exp.Shutdown(context.Background()); err != nil {
		t.Errorf("nil Shutdown() = %v; want nil", err)
	}

	client := roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusAccepted, Body: http.NoBody, Header: http.Header{}}, nil
	})
	badConfigs := []DatadogLogsConfig{
		{APIKey: "bad\r\nkey", Client: client, ExportTimeout: time.Second},
		{APIKey: "valid-key", Client: nil, ExportTimeout: time.Second},
		{APIKey: "valid-key", Client: client, ExportTimeout: 0},
		{APIKey: "valid-key", Site: "evil.example.com", Client: client, ExportTimeout: time.Second},
		{APIKey: "valid-key", IntakeURL: "ftp://invalid", Client: client, ExportTimeout: time.Second},
	}
	for i, cfg := range badConfigs {
		if _, err := NewDatadogLogExporter(cfg); err == nil {
			t.Errorf("badConfig[%d] succeeded; want error", i)
		}
	}
}

func TestDatadogLogExporterDefaultEUSiteURL(t *testing.T) {
	var gotURL string
	var gotKey string
	done := make(chan struct{})
	client := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		gotURL = req.URL.String()
		gotKey = req.Header.Get("DD-API-KEY")
		close(done)
		return &http.Response{StatusCode: http.StatusAccepted, Body: http.NoBody, Header: http.Header{}}, nil
	})
	exp, err := NewDatadogLogExporter(DatadogLogsConfig{
		APIKey:        "dd-eu-api-key",
		Client:        client,
		ExportTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	exp.Emit(LogRecord{Level: slog.LevelInfo, Message: "started"})
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Datadog EU log was not delivered")
	}
	if err := exp.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if gotURL != "https://http-intake.logs.datadoghq.eu/api/v2/logs" {
		t.Errorf("URL = %q; want https://http-intake.logs.datadoghq.eu/api/v2/logs", gotURL)
	}
	if gotKey != "dd-eu-api-key" {
		t.Errorf("DD-API-KEY = %q; want dd-eu-api-key", gotKey)
	}
}

func TestDatadogLogExporterDeliversScrubbedPayload(t *testing.T) {
	var gotBody []byte
	var gotKey string
	done := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotKey = r.Header.Get("DD-API-KEY")
		gotBody, _ = io.ReadAll(r.Body)
		close(done)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	exp, err := NewDatadogLogExporter(DatadogLogsConfig{
		APIKey:        "dd-test-key",
		IntakeURL:     srv.URL + "/api/v2/logs",
		Tags:          "env:staging,region:eu",
		Hostname:      "orch-01",
		Client:        srv.Client(),
		ExportTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	exp.Emit(LogRecord{
		Time:    time.Unix(1700000000, 0).UTC(),
		Level:   slog.LevelError,
		Message: "failed with Bearer super-secret-token",
		TraceID: testTraceID,
		SpanID:  testSpanID,
		Attrs: map[string]any{
			"job_id":    "job_01",
			"api_token": "must-redact",
		},
	})
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Datadog server did not receive log")
	}
	if err := exp.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if gotKey != "dd-test-key" {
		t.Errorf("DD-API-KEY = %q; want dd-test-key", gotKey)
	}
	var entries []datadogLogEntry
	if err := json.Unmarshal(gotBody, &entries); err != nil {
		t.Fatalf("unmarshal Datadog payload: %v\n%s", err, gotBody)
	}
	if len(entries) != 1 {
		t.Fatalf("entries = %d; want 1", len(entries))
	}
	e := entries[0]
	if e.Service != "smart-load-orchestra" || e.DDSource != "go" || e.Status != "error" {
		t.Errorf("unexpected metadata: %+v", e)
	}
	if e.DDTags != "env:staging,region:eu" || e.Hostname != "orch-01" || e.TraceID != testTraceID {
		t.Errorf("unexpected tags/host/trace: %+v", e)
	}
	if strings.Contains(e.Message, "super-secret-token") {
		t.Errorf("secret leaked in message: %q", e.Message)
	}
	if e.Attributes["api_token"] != redactedValue || e.Attributes["job_id"] != "job_01" {
		t.Errorf("unexpected attributes: %+v", e.Attributes)
	}
}

func TestOTLPLogExporterOptInAndDelivery(t *testing.T) {
	exp, err := NewOTLPLogExporter(OTLPLogsConfig{})
	if err != nil || exp != nil {
		t.Fatalf("empty endpoints = (%v, %v); want (nil, nil)", exp, err)
	}

	var gotPath string
	var gotAuth string
	var gotBody []byte
	done := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotAuth = r.Header.Get("Authorization")
		gotBody, _ = io.ReadAll(r.Body)
		close(done)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	exp, err = NewOTLPLogExporter(OTLPLogsConfig{
		Endpoint:       srv.URL,
		RawHeaders:     "Authorization=Bearer%20clickstack-key",
		ServiceVersion: "2.4.0",
		Client:         srv.Client(),
		ExportTimeout:  2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	exp.Emit(LogRecord{
		Level:   slog.LevelWarn,
		Message: "lease expired for token=secret123",
		TraceID: testTraceID,
		SpanID:  testSpanID,
		Attrs: map[string]any{
			"attempt": 2,
			"count64": int64(7),
			"ok":      true,
			"secret":  "hidden",
		},
	})
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("OTLP log server did not receive record")
	}
	if err := exp.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if gotPath != "/v1/logs" {
		t.Errorf("path = %q; want /v1/logs", gotPath)
	}
	if gotAuth != "Bearer clickstack-key" {
		t.Errorf("Authorization = %q; want Bearer clickstack-key", gotAuth)
	}
	bodyStr := string(gotBody)
	if strings.Contains(bodyStr, "secret123") || strings.Contains(bodyStr, "hidden") {
		t.Errorf("secret leaked in OTLP log payload: %s", bodyStr)
	}
	if !strings.Contains(bodyStr, `"severityText":"WARN"`) || !strings.Contains(bodyStr, `"service.name"`) {
		t.Errorf("missing expected OTLP log fields: %s", bodyStr)
	}
}

func TestOTLPLogExporterValidation(t *testing.T) {
	client := roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Header: http.Header{}}, nil
	})
	for i, cfg := range []OTLPLogsConfig{
		{Endpoint: "https://otlp.example", Client: nil, ExportTimeout: time.Second},
		{Endpoint: "https://otlp.example", Client: client, ExportTimeout: 0},
		{Endpoint: "ftp://bad", Client: client, ExportTimeout: time.Second},
		{Endpoint: "https://otlp.example", RawHeaders: "Bad\r\nKey=1", Client: client, ExportTimeout: time.Second},
	} {
		if _, err := NewOTLPLogExporter(cfg); err == nil {
			t.Errorf("invalid OTLPLogsConfig[%d] succeeded; want error", i)
		}
	}
}

func TestLogExporterDropsOnFullAndShutdownTimeout(t *testing.T) {
	release := make(chan struct{})
	var delivered atomic.Int64
	client := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		select {
		case <-release:
			delivered.Add(1)
			return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Header: http.Header{}}, nil
		case <-req.Context().Done():
			return nil, req.Context().Err()
		}
	})
	exp, err := NewOTLPLogExporter(OTLPLogsConfig{
		LogsEndpoint:  "https://otlp.example/custom/logs",
		Client:        client,
		Buffer:        1,
		ExportTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for range 10 {
				exp.Emit(LogRecord{Level: slog.LevelDebug, Message: "burst"})
			}
		})
	}
	wg.Wait()
	if exp.Dropped() == 0 {
		t.Error("expected full-queue drops")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	if err := exp.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Shutdown = %v; want DeadlineExceeded", err)
	}
	close(release)
	if err := exp.Shutdown(context.Background()); err != nil {
		t.Errorf("second Shutdown = %v; want nil", err)
	}
	before := exp.Dropped()
	exp.Emit(LogRecord{Message: "after-shutdown"})
	if exp.Dropped() != before+1 {
		t.Errorf("post-shutdown drop not counted: got %d, want %d", exp.Dropped(), before+1)
	}
}

func TestNewTeeHandlerForwardsToSinks(t *testing.T) {
	var buf bytes.Buffer
	base := slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo, ReplaceAttr: ScrubAttr})

	// No active sinks returns primary handler directly.
	var nilExp *LogExporter
	if got := NewTeeHandler(base, nil, nilExp); got != base {
		t.Error("expected primary handler unchanged when all sinks are nil")
	}

	var gotBody []byte
	done := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotBody, _ = io.ReadAll(r.Body)
		close(done)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	ddSink, err := NewDatadogLogExporter(DatadogLogsConfig{
		APIKey:        "dd-tee-key",
		IntakeURL:     srv.URL,
		Client:        srv.Client(),
		ExportTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	logger := slog.New(NewTeeHandler(base, ddSink)).With("component", "scheduler").WithGroup("job")
	span := &Span{ctx: newSpanContext(SpanContext{})}
	ctx := context.WithValue(context.Background(), spanContextKey{}, span)
	logger.InfoContext(ctx, "job dispatched", "id", "job_42", "password", "top-secret")

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("tee sink did not receive log")
	}
	if err := ddSink.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.String(), "job dispatched") {
		t.Errorf("primary logger did not receive message: %s", buf.String())
	}
	bodyStr := string(gotBody)
	if !strings.Contains(bodyStr, "job_42") || !strings.Contains(bodyStr, span.TraceID()) {
		t.Errorf("tee payload missing expected fields: %s", bodyStr)
	}
	if strings.Contains(bodyStr, "top-secret") {
		t.Errorf("tee payload leaked secret: %s", bodyStr)
	}
}
