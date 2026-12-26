package observability

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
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
	if _, err := NewExporter(ExporterConfig{Endpoint: "http://x", Client: nil, ExportTimeout: time.Second}); err == nil {
		t.Error("nil client accepted")
	}
	client := roundTripFunc(func(*http.Request) (*http.Response, error) {
		return nil, errors.New("unused")
	})
	for _, endpoint := range []string{"", "notaurl", "ftp://x", "http://"} {
		if _, err := NewExporter(ExporterConfig{Endpoint: endpoint, Client: client, ExportTimeout: time.Second}); err == nil {
			t.Errorf("endpoint %q accepted; want error", endpoint)
		}
	}
	for _, timeout := range []time.Duration{0, -time.Millisecond} {
		if _, err := NewExporter(ExporterConfig{Endpoint: "http://collector.invalid", Client: client, ExportTimeout: timeout}); err == nil {
			t.Errorf("ExportTimeout %v accepted; want error", timeout)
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
		ExportTimeout:  2 * time.Second,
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
		ExportTimeout: 2 * time.Second,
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
		Endpoint: "http://collector.invalid", Client: blocking, Buffer: 1, ExportTimeout: 2 * time.Second,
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
	blocking := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		<-req.Context().Done()
		return nil, req.Context().Err()
	})
	exporter, err := NewExporter(ExporterConfig{
		Endpoint: "http://collector.invalid", Client: blocking, Buffer: 1, ExportTimeout: 5 * time.Second,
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

func TestExporterConcurrentExportAndDropped(t *testing.T) {
	release := make(chan struct{})
	var delivered atomic.Int64
	blocking := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		select {
		case <-release:
		case <-req.Context().Done():
			return nil, req.Context().Err()
		}
		delivered.Add(1)
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("")), Header: http.Header{}}, nil
	})
	exporter, err := NewExporter(ExporterConfig{
		Endpoint: "http://collector.invalid", Client: blocking, Buffer: 1, ExportTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}

	const goroutines = 8
	const perGoroutine = 40
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for range goroutines {
		go func() {
			defer wg.Done()
			span := &Span{ctx: newSpanContext(SpanContext{}), name: "GET /race", start: time.Now(), end: time.Now()}
			for range perGoroutine {
				exporter.Export(span)
				_ = exporter.Dropped()
			}
		}()
	}
	wg.Wait()
	close(release)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := exporter.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	total := int64(goroutines * perGoroutine)
	if got := delivered.Load() + exporter.Dropped(); got != total {
		t.Errorf("delivered (%d) + dropped (%d) = %d; want %d", delivered.Load(), exporter.Dropped(), got, total)
	}
	if exporter.Dropped() == 0 {
		t.Error("expected concurrent full-queue drops")
	}
}

func TestTraceMiddlewareRejectsDuplicateTraceparent(t *testing.T) {
	valid1 := "00-" + testTraceID + "-" + testSpanID + "-01"
	valid2 := "00-11111111111111111111111111111111-2222222222222222-01"

	for _, tc := range []struct {
		name  string
		setup func(*http.Request)
	}{
		{
			name: "multiple header values",
			setup: func(r *http.Request) {
				r.Header.Add("traceparent", valid1)
				r.Header.Add("traceparent", valid2)
			},
		},
		{
			name: "comma separated",
			setup: func(r *http.Request) {
				r.Header.Set("traceparent", valid1+", "+valid2)
			},
		},
		{
			name: "future version with comma",
			setup: func(r *http.Request) {
				r.Header.Set("traceparent", "01-"+testTraceID+"-"+testSpanID+"-01-extra,"+valid2)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var inside SpanContext
			handler := Trace(nil)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				inside = SpanFromContext(r.Context()).Context()
				w.WriteHeader(http.StatusOK)
			}))
			req := httptest.NewRequest(http.MethodGet, "/dup", nil)
			tc.setup(req)
			req.Header.Set("tracestate", "vendor=xyz")
			handler.ServeHTTP(httptest.NewRecorder(), req)
			if inside.HasParent {
				t.Errorf("duplicate traceparent must start a new root, got parent %+v", inside)
			}
			if inside.Tracestate != "" {
				t.Errorf("tracestate must not propagate when traceparent is rejected, got %q", inside.Tracestate)
			}
		})
	}
}

func TestTraceMiddlewareTracestateValidation(t *testing.T) {
	tooMany := make([]string, maxTracestateMembers+1)
	for i := range tooMany {
		tooMany[i] = "k" + strconv.Itoa(i) + "=v"
	}
	tooLong := "vendor=" + strings.Repeat("a", maxTracestateBytes)
	longSimpleKey := "a" + strings.Repeat("b", maxTracestateKeyBytes) + "=v"
	longTenantKey := "1" + strings.Repeat("a", maxTracestateTenantBytes) + "@sys=v"
	longSystemKey := "t@a" + strings.Repeat("b", maxTracestateSystemBytes) + "=v"
	longValue := "vendor=" + strings.Repeat("v", maxTracestateValueBytes+1)

	for _, tc := range []struct {
		name   string
		values []string
		want   string
	}{
		{"valid single", []string{"vendor=xyz"}, "vendor=xyz"},
		{"valid multi-tenant digit tenant", []string{"1tenant_a-b*c/d@sys_1-2=val ue"}, "1tenant_a-b*c/d@sys_1-2=val ue"},
		{"valid multiple combined with OWS", []string{" a=1 ", " , b=2\t"}, "a=1,b=2"},
		{"oversized combined dropped", []string{tooLong}, ""},
		{"control char dropped", []string{"vendor=abc\r\ndef"}, ""},
		{"trailing crlf dropped", []string{"vendor=abc\r\n"}, ""},
		{"tab inside value dropped", []string{"vendor=a\tb"}, ""},
		{"non-ascii dropped", []string{"vendor=abc\xff"}, ""},
		{"too many members dropped", []string{strings.Join(tooMany, ",")}, ""},
		{"missing equals dropped", []string{"vendoronly"}, ""},
		{"empty key dropped", []string{"=val"}, ""},
		{"empty value dropped", []string{"vendor="}, ""},
		{"extra equals dropped", []string{"k=a=b"}, ""},
		{"uppercase simple key dropped", []string{"Vendor=xyz"}, ""},
		{"digit-leading simple key dropped", []string{"1vendor=xyz"}, ""},
		{"space in key dropped", []string{"ven dor=xyz"}, ""},
		{"invalid char in key dropped", []string{"ven$dor=xyz"}, ""},
		{"digit-leading system id dropped", []string{"tenant@1sys=xyz"}, ""},
		{"empty tenant dropped", []string{"@sys=xyz"}, ""},
		{"empty system dropped", []string{"tenant@=xyz"}, ""},
		{"multiple at-signs dropped", []string{"a@b@c=xyz"}, ""},
		{"duplicate keys dropped", []string{"vendor=1,vendor=2"}, ""},
		{"duplicate keys across headers dropped", []string{"vendor=1", "vendor=2"}, ""},
		{"simple key over 256 dropped", []string{longSimpleKey}, ""},
		{"tenant over 241 dropped", []string{longTenantKey}, ""},
		{"system over 14 dropped", []string{longSystemKey}, ""},
		{"value over 256 dropped", []string{longValue}, ""},
		{"only commas dropped", []string{", ,"}, ""},
		{"only whitespace dropped", []string{" \t "}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var inside SpanContext
			handler := Trace(nil)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				inside = SpanFromContext(r.Context()).Context()
				w.WriteHeader(http.StatusOK)
			}))
			req := httptest.NewRequest(http.MethodGet, "/ts", nil)
			req.Header.Set("traceparent", "00-"+testTraceID+"-"+testSpanID+"-01")
			for _, v := range tc.values {
				req.Header.Add("tracestate", v)
			}
			handler.ServeHTTP(httptest.NewRecorder(), req)
			if !inside.HasParent || inside.TraceIDHex() != testTraceID {
				t.Fatalf("valid traceparent must still propagate regardless of tracestate: %+v", inside)
			}
			if inside.Tracestate != tc.want {
				t.Errorf("tracestate = %q; want %q", inside.Tracestate, tc.want)
			}
		})
	}
}

func TestExporterExportTimeoutCancelsStalledCollector(t *testing.T) {
	var call atomic.Int64
	secondDelivered := make(chan struct{})
	client := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		n := call.Add(1)
		if n == 1 {
			<-req.Context().Done()
			return nil, req.Context().Err()
		}
		close(secondDelivered)
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("")), Header: http.Header{}}, nil
	})
	exporter, err := NewExporter(ExporterConfig{
		Endpoint:      "http://collector.invalid",
		Client:        client,
		Buffer:        4,
		ExportTimeout: 40 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	exporter.Export(&Span{ctx: newSpanContext(SpanContext{}), name: "GET /stalled"})
	exporter.Export(&Span{ctx: newSpanContext(SpanContext{}), name: "GET /recovered"})

	select {
	case <-secondDelivered:
	case <-time.After(2 * time.Second):
		t.Fatal("stalled first export was not canceled by ExportTimeout")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := exporter.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if call.Load() != 2 {
		t.Errorf("calls = %d; want 2", call.Load())
	}
}

type countingReader struct {
	remaining int
	read      int64
	closed    bool
}

func (c *countingReader) Read(p []byte) (int, error) {
	if c.remaining <= 0 {
		return 0, io.EOF
	}
	n := min(len(p), c.remaining)
	for i := range n {
		p[i] = 'x'
	}
	c.remaining -= n
	c.read += int64(n)
	return n, nil
}

func (c *countingReader) Close() error {
	c.closed = true
	return nil
}

func TestExporterCapsResponseBodyDrain(t *testing.T) {
	body := &countingReader{remaining: maxExportResponseBytes * 4}
	client := roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: body, Header: http.Header{}}, nil
	})
	exporter, err := NewExporter(ExporterConfig{
		Endpoint:      "http://collector.invalid",
		Client:        client,
		Buffer:        2,
		ExportTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	exporter.Export(&Span{ctx: newSpanContext(SpanContext{}), name: "GET /bigbody"})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := exporter.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if !body.closed {
		t.Error("response body was not closed")
	}
	if body.read > maxExportResponseBytes {
		t.Errorf("drained %d bytes; want <= %d", body.read, maxExportResponseBytes)
	}
}

func TestExporterNilSpanAndClientError(t *testing.T) {
	var calls atomic.Int64
	failing := roundTripFunc(func(*http.Request) (*http.Response, error) {
		calls.Add(1)
		return nil, errors.New("connection refused")
	})
	exporter, err := NewExporter(ExporterConfig{
		Endpoint: "http://collector.invalid", Client: failing, ExportTimeout: 2 * time.Second,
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

func referenceParseTraceparent(header string) (SpanContext, bool) {
	var out SpanContext
	if strings.Contains(header, ",") {
		return out, false
	}
	parts := strings.Split(header, "-")
	if len(parts) < 4 {
		return out, false
	}
	version, traceID, spanID, flags := parts[0], parts[1], parts[2], parts[3]
	isHex := func(s string) bool {
		for _, c := range s {
			if c < '0' || (c > '9' && c < 'a') || c > 'f' {
				return false
			}
		}
		return len(s) > 0
	}
	if len(version) != 2 || !isHex(version) || version == "ff" ||
		(version == "00" && len(parts) != 4) ||
		len(traceID) != 32 || !isHex(traceID) ||
		len(spanID) != 16 || !isHex(spanID) ||
		len(flags) != 2 || !isHex(flags) {
		return out, false
	}
	rawTrace, err := hex.DecodeString(traceID)
	if err != nil || isZero(rawTrace) {
		return out, false
	}
	rawSpan, err := hex.DecodeString(spanID)
	if err != nil || isZero(rawSpan) {
		return out, false
	}
	rawFlags, err := strconv.ParseUint(flags, 16, 8)
	if err != nil {
		return out, false
	}
	copy(out.TraceID[:], rawTrace)
	copy(out.SpanID[:], rawSpan)
	out.Flags = byte(rawFlags)
	out.HasParent = true
	return out, true
}

func TestParseTraceparentDifferentialEdgeCases(t *testing.T) {
	cases := []string{
		"",
		"short",
		"00-" + testTraceID + "-" + testSpanID + "-01",
		"00-" + testTraceID + "-" + testSpanID + "-00",
		"00-" + testTraceID + "-" + testSpanID + "-ff",
		"00-" + testTraceID + "-" + testSpanID + "-01-",
		"00-" + testTraceID + "-" + testSpanID + "-01-extra",
		"01-" + testTraceID + "-" + testSpanID + "-01",
		"01-" + testTraceID + "-" + testSpanID + "-01-foo",
		"01-" + testTraceID + "-" + testSpanID + "-01-",
		"01-" + testTraceID + "-" + testSpanID + "-01-foo,bar",
		"01-" + testTraceID + "-" + testSpanID + "-011",
		"fe-" + testTraceID + "-" + testSpanID + "-02-a-b",
		"ff-" + testTraceID + "-" + testSpanID + "-01",
		"ff-" + testTraceID + "-" + testSpanID + "-01-extra",
		"0A-" + testTraceID + "-" + testSpanID + "-01",
		"00-4BF92F3577B34DA6A3CE929D0E0E4736-" + testSpanID + "-01",
		"00-" + testTraceID + "-00F067AA0BA902B7-01",
		"00-" + testTraceID + "-" + testSpanID + "-0A",
		"00-00000000000000000000000000000000-" + testSpanID + "-01",
		"00-" + testTraceID + "-0000000000000000-01",
		"00," + testTraceID + "-" + testSpanID + "-01",
		"00-" + testTraceID + "," + testSpanID + "-01",
		"00-" + testTraceID + "-" + testSpanID + ",01",
		"00-" + testTraceID[:31] + "-" + testSpanID + "-01",
		"00-" + testTraceID + "a-" + testSpanID + "-01",
		"00-" + testTraceID + "-" + testSpanID[:15] + "-01",
		"00-" + testTraceID + "-" + testSpanID + "a-01",
		"00-" + testTraceID + "-" + testSpanID + "-0",
		"00-" + testTraceID + "-" + testSpanID + "-01a",
		"00-" + testTraceID + "-" + testSpanID + "-\xff1",
	}
	for _, header := range cases {
		got, gotOK := ParseTraceparent(header)
		want, wantOK := referenceParseTraceparent(header)
		if gotOK != wantOK || got != want {
			t.Errorf("ParseTraceparent(%q) = (%+v, %v); want (%+v, %v)", header, got, gotOK, want, wantOK)
		}
		if gotOK {
			wantHeader := "00-" + testTraceID + "-" + testSpanID + "-" + hex.EncodeToString([]byte{got.Flags & flagSampled})
			if rendered := got.Traceparent(); rendered != wantHeader {
				t.Errorf("Traceparent() for %q = %q; want %q", header, rendered, wantHeader)
			}
		}
	}
}

func TestParseTraceparentZeroAllocs(t *testing.T) {
	validV0 := "00-" + testTraceID + "-" + testSpanID + "-01"
	validV1 := "01-" + testTraceID + "-" + testSpanID + "-01-extra"
	invalid := "00-4BF92F3577B34DA6A3CE929D0E0E4736-" + testSpanID + "-01"

	for _, tc := range []struct {
		name   string
		header string
	}{
		{"valid_v00", validV0},
		{"valid_v01", validV1},
		{"invalid", invalid},
	} {
		allocs := testing.AllocsPerRun(100, func() {
			_, _ = ParseTraceparent(tc.header)
		})
		if allocs != 0 {
			t.Errorf("ParseTraceparent(%s) allocs = %v; want 0", tc.name, allocs)
		}
	}

	sc, ok := ParseTraceparent(validV0)
	if !ok {
		t.Fatal("setup ParseTraceparent failed")
	}
	var sink string
	allocs := testing.AllocsPerRun(100, func() {
		sink = sc.Traceparent()
	})
	if sink == "" || allocs > 1 {
		t.Errorf("SpanContext.Traceparent() allocs = %v (sink=%q); want <= 1", allocs, sink)
	}
}
