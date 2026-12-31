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

type capturedOTLPBatch struct {
	headers http.Header
	spans   []otlpSpan
}

func decodeOTLPRequest(t *testing.T, r *http.Request) capturedOTLPBatch {
	t.Helper()
	body, err := io.ReadAll(r.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	var payload otlpPayload
	if err := json.Unmarshal(body, &payload); err != nil {
		t.Fatalf("unmarshal OTLP payload: %v", err)
	}
	var spans []otlpSpan
	for _, rs := range payload.ResourceSpans {
		for _, ss := range rs.ScopeSpans {
			spans = append(spans, ss.Spans...)
		}
	}
	return capturedOTLPBatch{
		headers: r.Header.Clone(),
		spans:   spans,
	}
}

func TestExporterBatchFlushOnSizeAndHeaders(t *testing.T) {
	var mu sync.Mutex
	var batches []capturedOTLPBatch
	gotBatch := make(chan struct{}, 2)

	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b := decodeOTLPRequest(t, r)
		mu.Lock()
		batches = append(batches, b)
		mu.Unlock()
		gotBatch <- struct{}{}
		w.WriteHeader(http.StatusOK)
	}))
	defer collector.Close()

	exporter, err := NewExporter(ExporterConfig{
		Endpoint:       collector.URL,
		RawHeaders:     "DD-API-KEY=dd_secret_999,Authorization=Bearer%20tok+abc==",
		Client:         collector.Client(),
		ServiceName:    "chef-server",
		ServiceVersion: "1.2.3",
		Environment:    "prod",
		Buffer:         16,
		BatchSize:      3,
		FlushInterval:  10 * time.Second,
		ExportTimeout:  2 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewExporter: %v", err)
	}

	for range 3 {
		runTracedRequest(t, exporter, http.StatusOK, "")
	}

	select {
	case <-gotBatch:
	case <-time.After(2 * time.Second):
		t.Fatal("batch did not flush on reaching BatchSize")
	}
	if err := exporter.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(batches) != 1 {
		t.Fatalf("received %d batches; want 1", len(batches))
	}
	if len(batches[0].spans) != 3 {
		t.Fatalf("batch span count = %d; want 3", len(batches[0].spans))
	}
	if got := batches[0].headers.Get("DD-API-KEY"); got != "dd_secret_999" {
		t.Errorf("DD-API-KEY = %q; want dd_secret_999", got)
	}
	if got := batches[0].headers.Get("Authorization"); got != "Bearer tok+abc==" {
		t.Errorf("Authorization = %q; want Bearer tok+abc==", got)
	}
}

func TestExporterBatchFlushOnInterval(t *testing.T) {
	var mu sync.Mutex
	var spans []otlpSpan
	flushed := make(chan struct{}, 1)

	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b := decodeOTLPRequest(t, r)
		mu.Lock()
		spans = append(spans, b.spans...)
		mu.Unlock()
		select {
		case flushed <- struct{}{}:
		default:
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer collector.Close()

	exporter, err := NewExporter(ExporterConfig{
		Endpoint:       collector.URL,
		Client:         collector.Client(),
		ServiceName:    "chef-relay",
		ServiceVersion: "1.0.0",
		Buffer:         16,
		BatchSize:      10,
		FlushInterval:  30 * time.Millisecond,
		ExportTimeout:  2 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewExporter: %v", err)
	}
	runTracedRequest(t, exporter, http.StatusOK, "")
	runTracedRequest(t, exporter, http.StatusCreated, "")

	select {
	case <-flushed:
	case <-time.After(2 * time.Second):
		t.Fatal("batch did not flush on FlushInterval")
	}
	if err := exporter.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(spans) != 2 {
		t.Fatalf("received %d spans; want 2", len(spans))
	}
}

func TestExporterBatchFlushOnShutdown(t *testing.T) {
	var count atomic.Int64
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b := decodeOTLPRequest(t, r)
		count.Add(int64(len(b.spans)))
		w.WriteHeader(http.StatusOK)
	}))
	defer collector.Close()

	exporter, err := NewExporter(ExporterConfig{
		Endpoint:       collector.URL,
		Client:         collector.Client(),
		ServiceName:    "chef-runner",
		ServiceVersion: "1.0.0",
		Buffer:         16,
		BatchSize:      10,
		FlushInterval:  10 * time.Second,
		ExportTimeout:  2 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewExporter: %v", err)
	}
	runTracedRequest(t, exporter, http.StatusOK, "")
	runTracedRequest(t, exporter, http.StatusOK, "")

	if err := exporter.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if got := count.Load(); got != 2 {
		t.Fatalf("shutdown flushed %d spans; want 2", got)
	}
}

func TestExporterRateLimitedErrorLogScrubsSecretsAndCountsFailures(t *testing.T) {
	const ddSecret = "dd_super_secret_token_xyz"
	var logBuf bytes.Buffer
	logger := NewLogger(slog.LevelWarn, &logBuf)

	var calls atomic.Int64
	client := roundTripFunc(func(_ *http.Request) (*http.Response, error) {
		n := calls.Add(1)
		if n == 1 {
			return &http.Response{
				StatusCode: http.StatusServiceUnavailable,
				Body:       io.NopCloser(strings.NewReader("unavailable")),
				Header:     http.Header{},
			}, nil
		}
		return nil, errors.New("dial failed with key " + ddSecret)
	})

	exporter, err := NewExporter(ExporterConfig{
		Endpoint:         "https://otlp.example/v1",
		RawHeaders:       "DD-API-KEY=" + ddSecret,
		Client:           client,
		ServiceName:      "chef-server",
		ServiceVersion:   "1.0.0",
		ExportTimeout:    time.Second,
		Logger:           logger,
		ErrorLogInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("NewExporter: %v", err)
	}

	runTracedRequest(t, exporter, http.StatusOK, "")
	runTracedRequest(t, exporter, http.StatusOK, "")
	if err := exporter.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	if got := exporter.Failed(); got != 2 {
		t.Fatalf("Failed() = %d; want 2", got)
	}
	logs := logBuf.String()
	if strings.Contains(logs, ddSecret) {
		t.Fatalf("secret leaked in OTLP error log: %s", logs)
	}
	lines := strings.Split(strings.TrimSpace(logs), "\n")
	if len(lines) != 1 {
		t.Fatalf("expected rate-limited single warn log, got %d lines: %s", len(lines), logs)
	}
	if !strings.Contains(lines[0], "otlp trace export failed") || !strings.Contains(lines[0], `"status_code":503`) {
		t.Errorf("unexpected log line: %s", lines[0])
	}

	var metricsBuf strings.Builder
	exporter.WriteMetrics(context.Background(), &metricsBuf)
	exposition := metricsBuf.String()
	if !strings.Contains(exposition, "chef_orchestrator_otlp_spans_dropped_total 0\n") {
		t.Errorf("missing dropped counter in exposition:\n%s", exposition)
	}
	if !strings.Contains(exposition, "chef_orchestrator_otlp_spans_export_failed_total 2\n") {
		t.Errorf("missing failed counter in exposition:\n%s", exposition)
	}
}

func TestExporterValidationAndNilSafety(t *testing.T) {
	var nilExp *Exporter
	nilExp.Export(nil)
	if nilExp.Dropped() != 0 || nilExp.Failed() != 0 {
		t.Fatal("nil exporter counters should be 0")
	}
	nilExp.WriteMetrics(context.Background(), &strings.Builder{})
	if err := nilExp.Shutdown(context.Background()); err != nil {
		t.Fatalf("nil Shutdown = %v", err)
	}

	client := roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Header: http.Header{}}, nil
	})
	badCases := []ExporterConfig{
		{Endpoint: "http://collector.invalid", Client: client, ExportTimeout: time.Second, Buffer: -1},
		{Endpoint: "http://collector.invalid", Client: client, ExportTimeout: time.Second, BatchSize: -1},
		{Endpoint: "http://collector.invalid", Client: client, ExportTimeout: time.Second, FlushInterval: -time.Millisecond},
		{Endpoint: "http://collector.invalid", Client: client, ExportTimeout: time.Second, ErrorLogInterval: -time.Millisecond},
		{Endpoint: "http://collector.invalid", Client: client, ExportTimeout: time.Second, BatchSize: 4, FlushInterval: 0},
	}
	for i, cfg := range badCases {
		if _, err := NewExporter(cfg); err == nil {
			t.Errorf("case %d: expected validation error, got nil", i)
		}
	}
}
