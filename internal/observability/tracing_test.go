package observability

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const (
	testTraceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	testSpanID  = "00f067aa0ba902b7"
)

func TestParseTraceparentValid(t *testing.T) {
	for _, header := range []string{
		"00-" + testTraceID + "-" + testSpanID + "-01",
		"00-" + testTraceID + "-" + testSpanID + "-00",
		"00-" + testTraceID + "-" + testSpanID + "-ff",
		// Future versions may append fields per the W3C spec.
		"01-" + testTraceID + "-" + testSpanID + "-01-extra-field",
	} {
		sc, ok := ParseTraceparent(header)
		if !ok {
			t.Errorf("ParseTraceparent(%q) rejected a valid header", header)
			continue
		}
		if sc.TraceIDHex() != testTraceID || sc.SpanIDHex() != testSpanID {
			t.Errorf("ParseTraceparent(%q) ids = %s/%s", header, sc.TraceIDHex(), sc.SpanIDHex())
		}
		if !sc.HasParent {
			t.Errorf("ParseTraceparent(%q) HasParent = false", header)
		}
	}
}

func TestParseTraceparentInvalid(t *testing.T) {
	for _, header := range []string{
		"",
		"garbage",
		"00-" + testTraceID + "-" + testSpanID, // missing flags
		"ff-" + testTraceID + "-" + testSpanID + "-01",              // forbidden version
		"0g-" + testTraceID + "-" + testSpanID + "-01",              // non-hex version
		"000-" + testTraceID + "-" + testSpanID + "-01",             // bad version length
		"00-" + testTraceID + "-" + testSpanID + "-01-extra",        // v00 forbids extras
		"00-" + testTraceID[:31] + "-" + testSpanID + "-01",         // short trace id
		"00-" + testTraceID + "-" + testSpanID[:15] + "-01",         // short span id
		"00-4BF92F3577B34DA6A3CE929D0E0E4736-" + testSpanID + "-01", // uppercase
		"00-00000000000000000000000000000000-" + testSpanID + "-01", // zero trace
		"00-" + testTraceID + "-0000000000000000-01",                // zero span
		"00-" + testTraceID + "-" + testSpanID + "-0g",              // bad flags
		"00-" + testTraceID + "-" + testSpanID + "-011",             // long flags
	} {
		if sc, ok := ParseTraceparent(header); ok {
			t.Errorf("ParseTraceparent(%q) = %v; want rejected", header, sc)
		}
	}
}

func TestTraceMiddlewareNewRoot(t *testing.T) {
	handler := Trace(nil)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		span := SpanFromContext(r.Context())
		if span == nil {
			t.Error("span missing from context")
			return
		}
		if span.Context().HasParent {
			t.Error("new root unexpectedly has a parent")
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	res := rec.Result()
	defer func() { _ = res.Body.Close() }()
	header := res.Header.Get("traceparent")
	sc, ok := ParseTraceparent(header)
	if !ok {
		t.Fatalf("response traceparent %q does not parse", header)
	}
	if sc.Flags&flagSampled == 0 {
		t.Error("new root trace is not marked sampled")
	}
}

func TestTraceMiddlewarePropagatesParent(t *testing.T) {
	var inside SpanContext
	handler := Trace(nil)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		inside = SpanFromContext(r.Context()).Context()
		w.WriteHeader(http.StatusOK)
	}))
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	req.Header.Set("traceparent", "00-"+testTraceID+"-"+testSpanID+"-00")
	req.Header.Set("tracestate", "vendor=xyz")
	handler.ServeHTTP(rec, req)
	res := rec.Result()
	defer func() { _ = res.Body.Close() }()

	out, ok := ParseTraceparent(res.Header.Get("traceparent"))
	if !ok {
		t.Fatal("response traceparent does not parse")
	}
	if out.TraceIDHex() != testTraceID {
		t.Errorf("trace id = %s; want propagated %s", out.TraceIDHex(), testTraceID)
	}
	if out.Flags&flagSampled != 0 {
		t.Error("unsampled parent flag was not preserved")
	}
	if inside.TraceIDHex() != testTraceID {
		t.Errorf("context trace id = %s; want %s", inside.TraceIDHex(), testTraceID)
	}
	if hex.EncodeToString(inside.ParentSpanID[:]) != testSpanID {
		t.Errorf("parent span id = %x; want %s", inside.ParentSpanID, testSpanID)
	}
	if inside.Tracestate != "vendor=xyz" {
		t.Errorf("tracestate = %q; want vendor=xyz", inside.Tracestate)
	}
	if inside.SpanIDHex() == testSpanID {
		t.Error("server span re-used the parent span id")
	}
}

func TestTraceMiddlewareInvalidParentStartsRoot(t *testing.T) {
	handler := Trace(nil)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if SpanFromContext(r.Context()).Context().HasParent {
			t.Error("malformed traceparent should start a new root")
		}
	}))
	req := httptest.NewRequest(http.MethodGet, "/x", nil)
	req.Header.Set("traceparent", "not-a-traceparent")
	handler.ServeHTTP(httptest.NewRecorder(), req)
}

func TestSpanFromContextMissing(t *testing.T) {
	if SpanFromContext(context.Background()) != nil {
		t.Error("expected nil span without middleware")
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) Do(req *http.Request) (*http.Response, error) { return f(req) }

func TestNewExporterValidation(t *testing.T) {
	if _, err := NewExporter(ExporterConfig{Endpoint: "http://x", Client: nil}); err == nil {
		t.Error("nil client accepted")
	}
	client := roundTripFunc(func(*http.Request) (*http.Response, error) {
		return nil, errors.New("unused")
	})
	for _, endpoint := range []string{"", "notaurl", "ftp://x", "http://"} {
		if _, err := NewExporter(ExporterConfig{Endpoint: endpoint, Client: client}); err == nil {
			t.Errorf("endpoint %q accepted; want error", endpoint)
		}
	}
}

func runTracedRequest(t *testing.T, exporter *Exporter, status int, parent string) *http.Response {
	t.Helper()
	handler := Trace(exporter)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(status)
	}))
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	if parent != "" {
		req.Header.Set("traceparent", parent)
	}
	handler.ServeHTTP(rec, req)
	res := rec.Result()
	t.Cleanup(func() { _ = res.Body.Close() })
	return res
}

func TestExporterDeliversSpan(t *testing.T) {
	var got []byte
	var gotHeaders http.Header
	done := make(chan struct{})
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var err error
		gotHeaders = r.Header.Clone()
		got, err = io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		close(done)
		w.WriteHeader(http.StatusOK)
	}))
	defer collector.Close()

	exporter, err := NewExporter(ExporterConfig{
		Endpoint:       collector.URL,
		Client:         collector.Client(),
		ServiceName:    "chef-server",
		ServiceVersion: "9.9.9",
	})
	if err != nil {
		t.Fatal(err)
	}
	runTracedRequest(t, exporter, http.StatusOK, "00-"+testTraceID+"-"+testSpanID+"-01")

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("OTLP collector did not receive the span")
	}
	if err := exporter.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if gotHeaders.Get("Content-Type") != "application/json" {
		t.Errorf("Content-Type = %q", gotHeaders.Get("Content-Type"))
	}
	var payload struct {
		ResourceSpans []struct {
			Resource struct {
				Attributes []struct {
					Key   string `json:"key"`
					Value struct {
						StringValue string `json:"stringValue"`
					} `json:"value"`
				} `json:"attributes"`
			} `json:"resource"`
			ScopeSpans []struct {
				Scope struct {
					Name string `json:"name"`
				} `json:"scope"`
				Spans []struct {
					TraceID      string `json:"traceId"`
					SpanID       string `json:"spanId"`
					ParentSpanID string `json:"parentSpanId"`
					Name         string `json:"name"`
					Kind         int    `json:"kind"`
					Status       struct {
						Code int `json:"code"`
					} `json:"status"`
				} `json:"spans"`
			} `json:"scopeSpans"`
		} `json:"resourceSpans"`
	}
	if err := json.Unmarshal(got, &payload); err != nil {
		t.Fatalf("OTLP payload is not JSON: %v\n%s", err, got)
	}
	if len(payload.ResourceSpans) != 1 || len(payload.ResourceSpans[0].ScopeSpans) != 1 ||
		len(payload.ResourceSpans[0].ScopeSpans[0].Spans) != 1 {
		t.Fatalf("malformed OTLP payload: %s", got)
	}
	span := payload.ResourceSpans[0].ScopeSpans[0].Spans[0]
	if span.TraceID != testTraceID || span.ParentSpanID != testSpanID {
		t.Errorf("span ids = %s/%s; want parent linkage", span.TraceID, span.ParentSpanID)
	}
	if len(span.SpanID) != 16 || span.Kind != spanKindServer {
		t.Errorf("span = %+v", span)
	}
	if span.Name != "GET /healthz" || span.Status.Code != otlpStatusOK {
		t.Errorf("span = %+v", span)
	}
	var serviceName string
	for _, attr := range payload.ResourceSpans[0].Resource.Attributes {
		if attr.Key == "service.name" {
			serviceName = attr.Value.StringValue
		}
	}
	if serviceName != "chef-server" {
		t.Errorf("service.name = %q", serviceName)
	}
	if scope := payload.ResourceSpans[0].ScopeSpans[0].Scope.Name; scope != "chefgroep-orchestrator" {
		t.Errorf("scope = %q", scope)
	}
	if dropped := exporter.Dropped(); dropped != 0 {
		t.Errorf("dropped = %d; want 0", dropped)
	}
}

func TestExporterErrorStatus(t *testing.T) {
	var got []byte
	done := make(chan struct{})
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got, _ = io.ReadAll(r.Body)
		close(done)
	}))
	defer collector.Close()
	exporter, err := NewExporter(ExporterConfig{
		Endpoint: collector.URL, Client: collector.Client(),
		ServiceName: "chef-server", ServiceVersion: "dev",
	})
	if err != nil {
		t.Fatal(err)
	}
	runTracedRequest(t, exporter, http.StatusInternalServerError, "")
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("collector did not receive the span")
	}
	if err := exporter.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(got), `"code":2`) {
		t.Errorf("expected error status code in payload: %s", got)
	}
}

func TestExporterDropsOnFullQueue(t *testing.T) {
	release := make(chan struct{})
	blocking := roundTripFunc(func(*http.Request) (*http.Response, error) {
		<-release
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("")), Header: http.Header{}}, nil
	})
	exporter, err := NewExporter(ExporterConfig{
		Endpoint: "http://collector.invalid", Client: blocking, Buffer: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	span := &Span{ctx: newSpanContext(SpanContext{}), name: "GET /x", start: time.Now(), end: time.Now()}
	for i := 0; i < 8; i++ {
		exporter.Export(span)
	}
	close(release)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := exporter.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if exporter.Dropped() == 0 {
		t.Error("expected drops when the queue is full")
	}
	exporter.Export(span) // post-shutdown export is counted as dropped
	if exporter.Dropped() < 2 {
		t.Errorf("dropped = %d; want >= 2", exporter.Dropped())
	}
}

func TestExporterShutdownTimeout(t *testing.T) {
	blocking := roundTripFunc(func(*http.Request) (*http.Response, error) {
		<-make(chan struct{})
		return nil, nil
	})
	exporter, err := NewExporter(ExporterConfig{
		Endpoint: "http://collector.invalid", Client: blocking, Buffer: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	exporter.Export(&Span{ctx: newSpanContext(SpanContext{}), name: "GET /x"})
	deadline := time.Now().Add(100 * time.Millisecond)
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	if err := exporter.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Shutdown = %v; want DeadlineExceeded", err)
	}
	if err := exporter.Shutdown(context.Background()); err != nil {
		t.Errorf("second Shutdown = %v; want nil", err)
	}
}

func TestExporterNilSpanAndClientError(t *testing.T) {
	var calls atomic.Int64
	failing := roundTripFunc(func(*http.Request) (*http.Response, error) {
		calls.Add(1)
		return nil, errors.New("connection refused")
	})
	exporter, err := NewExporter(ExporterConfig{
		Endpoint: "http://collector.invalid", Client: failing,
	})
	if err != nil {
		t.Fatal(err)
	}
	exporter.Export(nil)
	exporter.Export(&Span{ctx: newSpanContext(SpanContext{}), name: "GET /x"})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := exporter.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 {
		t.Errorf("client calls = %d; want 1 (nil span skipped)", calls.Load())
	}
}
