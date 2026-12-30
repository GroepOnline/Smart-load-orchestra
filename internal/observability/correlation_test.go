package observability

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/pkg/httpclient"
)

func TestTraceMiddlewareRequestIDAndOutboundInjection(t *testing.T) {
	var gotTraceparent, gotTracestate, gotRequestID string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotTraceparent = r.Header.Get("traceparent")
		gotTracestate = r.Header.Get("tracestate")
		gotRequestID = r.Header.Get("X-Request-Id")
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()

	client, err := httpclient.New("test", "1.0.0", httpclient.WithoutCircuitBreaker())
	if err != nil {
		t.Fatal(err)
	}
	client.Timeout = 2 * time.Second

	var insideReqID string
	var insideSpanID string
	handler := Trace(nil)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		insideReqID = RequestIDFromContext(r.Context())
		if span := SpanFromContext(r.Context()); span != nil {
			insideSpanID = span.Context().SpanIDHex()
		}
		outReq, err := http.NewRequestWithContext(r.Context(), http.MethodGet, upstream.URL, nil)
		if err != nil {
			t.Errorf("new outbound request: %v", err)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		resp, err := client.Do(outReq)
		if err != nil {
			t.Errorf("outbound request failed: %v", err)
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		_ = resp.Body.Close()
		w.WriteHeader(http.StatusOK)
	}))

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/jobs", nil)
	req.Header.Set("traceparent", "00-"+testTraceID+"-"+testSpanID+"-01")
	req.Header.Set("tracestate", "dd=s:1")
	req.Header.Set("X-Request-Id", "req-upstream-123")
	handler.ServeHTTP(rec, req)

	if rec.Header().Get("X-Request-Id") != "req-upstream-123" {
		t.Fatalf("response X-Request-Id = %q; want req-upstream-123", rec.Header().Get("X-Request-Id"))
	}
	if insideReqID != "req-upstream-123" {
		t.Fatalf("context request id = %q; want req-upstream-123", insideReqID)
	}
	wantTraceparent := "00-" + testTraceID + "-" + insideSpanID + "-01"
	if gotTraceparent != wantTraceparent {
		t.Errorf("outbound traceparent = %q; want %q", gotTraceparent, wantTraceparent)
	}
	if gotTracestate != "dd=s:1" {
		t.Errorf("outbound tracestate = %q; want dd=s:1", gotTracestate)
	}
	if gotRequestID != "req-upstream-123" {
		t.Errorf("outbound X-Request-Id = %q; want req-upstream-123", gotRequestID)
	}
}

func TestLogRequestsEmitsCorrelationFields(t *testing.T) {
	var buf bytes.Buffer
	logger := NewLogger(slog.LevelInfo, &buf)
	handler := Trace(nil)(LogRequests(logger)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
	})))

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/jobs", nil)
	req.Header.Set("traceparent", "00-"+testTraceID+"-"+testSpanID+"-01")
	req.Header.Set("X-Request-Id", "req-log-456")
	handler.ServeHTTP(rec, req)

	var entry map[string]any
	if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
		t.Fatalf("invalid JSON log: %v\n%s", err, buf.String())
	}
	if entry["trace_id"] != testTraceID {
		t.Errorf("trace_id = %v; want %s", entry["trace_id"], testTraceID)
	}
	if entry["dd.trace_id"] != testTraceID {
		t.Errorf("dd.trace_id = %v; want %s", entry["dd.trace_id"], testTraceID)
	}
	if entry["span_id"] == "" || entry["span_id"] == nil {
		t.Errorf("span_id missing: %v", entry)
	}
	if entry["dd.span_id"] != entry["span_id"] {
		t.Errorf("dd.span_id = %v; want %v", entry["dd.span_id"], entry["span_id"])
	}
	if entry["request_id"] != "req-log-456" {
		t.Errorf("request_id = %v; want req-log-456", entry["request_id"])
	}
}

func TestExporterIncludesDeploymentEnvironment(t *testing.T) {
	var gotBody []byte
	done := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotBody, _ = io.ReadAll(r.Body)
		close(done)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	exporter, err := NewExporter(ExporterConfig{
		Endpoint:       srv.URL,
		Client:         srv.Client(),
		ServiceName:    "chef-server",
		ServiceVersion: "1.2.3",
		Environment:    "production",
		ExportTimeout:  2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	runTracedRequest(t, exporter, http.StatusOK, "00-"+testTraceID+"-"+testSpanID+"-01")
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("OTLP collector did not receive span")
	}
	if err := exporter.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	body := string(gotBody)
	if !strings.Contains(body, `"deployment.environment.name"`) || !strings.Contains(body, `"production"`) {
		t.Errorf("OTLP span payload missing deployment.environment.name: %s", body)
	}
}

func TestLogExportersIncludeRequestIDAndEnvironment(t *testing.T) {
	var gotOTLP []byte
	otlpDone := make(chan struct{})
	otlpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotOTLP, _ = io.ReadAll(r.Body)
		close(otlpDone)
		w.WriteHeader(http.StatusOK)
	}))
	defer otlpSrv.Close()

	var gotDD []byte
	ddDone := make(chan struct{})
	ddSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotDD, _ = io.ReadAll(r.Body)
		close(ddDone)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer ddSrv.Close()

	otlpExp, err := NewOTLPLogExporter(OTLPLogsConfig{
		Endpoint:       otlpSrv.URL,
		ServiceName:    "chef-server",
		ServiceVersion: "1.2.3",
		Environment:    "staging",
		Client:         otlpSrv.Client(),
		ExportTimeout:  2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	ddExp, err := NewDatadogLogExporter(DatadogLogsConfig{
		APIKey:        "dd-key",
		IntakeURL:     ddSrv.URL + "/api/v2/logs",
		Tags:          "env:staging",
		Client:        ddSrv.Client(),
		ExportTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}

	var buf bytes.Buffer
	primary := NewLogger(slog.LevelInfo, &buf).Handler()
	logger := slog.New(NewTeeHandler(primary, otlpExp, ddExp))
	ctx := WithRequestID(context.Background(), "req-tee-789")
	sc, _ := ParseTraceparent("00-" + testTraceID + "-" + testSpanID + "-01")
	ctx = WithSpanContext(ctx, sc)
	logger.InfoContext(ctx, "job dispatched", slog.String("job_id", "job_42"))

	for _, ch := range []chan struct{}{otlpDone, ddDone} {
		select {
		case <-ch:
		case <-time.After(2 * time.Second):
			t.Fatal("log exporter did not receive record")
		}
	}
	_ = otlpExp.Shutdown(context.Background())
	_ = ddExp.Shutdown(context.Background())

	otlpStr := string(gotOTLP)
	for _, needle := range []string{`"deployment.environment.name"`, `"staging"`, `"request_id"`, `"req-tee-789"`, `"dd.trace_id"`, testTraceID} {
		if !strings.Contains(otlpStr, needle) {
			t.Errorf("OTLP log payload missing %s: %s", needle, otlpStr)
		}
	}
	ddStr := string(gotDD)
	for _, needle := range []string{`"request_id":"req-tee-789"`, `"dd.trace_id":"` + testTraceID + `"`} {
		if !strings.Contains(ddStr, needle) {
			t.Errorf("Datadog log payload missing %s: %s", needle, ddStr)
		}
	}
}
