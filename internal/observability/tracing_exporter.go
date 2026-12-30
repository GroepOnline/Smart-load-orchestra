package observability

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Doer is the minimal outbound HTTP contract satisfied by *http.Client (from
// internal/httpclient) without referencing the concrete type here.
type Doer interface {
	Do(req *http.Request) (*http.Response, error)
}

// ExporterConfig wires the optional OTLP/HTTP export. Endpoint comes from the
// OTEL_EXPORTER_OTLP_ENDPOINT Class-B env var (posting to <endpoint>/v1/traces);
// TracesEndpoint (OTEL_EXPORTER_OTLP_TRACES_ENDPOINT) takes precedence and
// preserves custom paths verbatim. RawHeaders (OTEL_EXPORTER_OTLP_HEADERS) and
// Headers attach validated authentication headers to each export request.
// ExportTimeout must be positive and bounds each outbound export request so a
// stalled collector cannot wedge the sole drain worker.
type ExporterConfig struct {
	Endpoint       string
	TracesEndpoint string
	RawHeaders     string
	Headers        map[string]string
	Client         Doer
	ServiceName    string
	ServiceVersion string
	Environment    string
	Buffer         int
	ExportTimeout  time.Duration
}

type exporterCloseState struct {
	mu     sync.RWMutex
	closed bool
}

// Exporter asynchronously pushes finished spans to an OTLP/HTTP endpoint. A
// full queue drops spans instead of blocking request handlers.
type Exporter struct {
	cfg      ExporterConfig
	endpoint string
	headers  map[string]string
	queue    chan exportSpan
	ctx      context.Context
	cancel   context.CancelFunc
	worker   sync.WaitGroup
	exporterCloseState
	dropped atomic.Int64
}

type exportSpan struct {
	traceID      string
	spanID       string
	parentSpanID string
	tracestate   string
	sampled      bool
	name         string
	method       string
	path         string
	statusCode   int
	start        time.Time
	end          time.Time
}

// NewExporter validates the endpoint, headers, and export timeout, then starts
// the drain worker.
func NewExporter(cfg ExporterConfig) (*Exporter, error) {
	if cfg.Client == nil {
		return nil, fmt.Errorf("observability: OTLP exporter requires an HTTP client")
	}
	endpoint, err := ResolveOTLPEndpoint(cfg.TracesEndpoint, cfg.Endpoint, "/v1/traces")
	if err != nil {
		return nil, err
	}
	headers, err := mergeAndValidateHeaders(cfg.RawHeaders, cfg.Headers)
	if err != nil {
		return nil, err
	}
	if cfg.ExportTimeout <= 0 {
		return nil, fmt.Errorf("observability: OTLP exporter requires a positive ExportTimeout")
	}
	buffer := cfg.Buffer
	if buffer <= 0 {
		buffer = defaultExportBuffer
	}
	ctx, cancel := context.WithCancel(context.Background())
	exporter := &Exporter{
		cfg:      cfg,
		endpoint: endpoint,
		headers:  headers,
		queue:    make(chan exportSpan, buffer),
		ctx:      ctx,
		cancel:   cancel,
	}
	exporter.worker.Add(1)
	go exporter.run()
	return exporter, nil
}

// Export snapshots the finished span and queues it for delivery. When the
// queue is full the span is dropped and counted (see Dropped).
func (e *Exporter) Export(span *Span) {
	if span == nil {
		return
	}
	record := exportSpan{
		traceID:    span.ctx.TraceIDHex(),
		spanID:     span.ctx.SpanIDHex(),
		tracestate: span.ctx.Tracestate,
		sampled:    span.ctx.Flags&flagSampled != 0,
		name:       span.name,
		statusCode: span.statusCode,
		start:      span.start,
		end:        span.end,
	}
	if span.ctx.HasParent {
		record.parentSpanID = hex.EncodeToString(span.ctx.ParentSpanID[:])
	}
	if method, path, ok := strings.Cut(span.name, " "); ok {
		record.method = method
		record.path = path
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.closed {
		e.dropped.Add(1)
		return
	}
	select {
	case e.queue <- record:
	default:
		e.dropped.Add(1)
	}
}

// Dropped reports how many spans were discarded because the queue was full or
// the exporter had already shut down.
func (e *Exporter) Dropped() int64 {
	return e.dropped.Load()
}

// Shutdown stops accepting spans, drains the queue, and waits for in-flight
// deliveries until ctx expires. After ctx expiry it cancels outstanding POSTs.
func (e *Exporter) Shutdown(ctx context.Context) error {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil
	}
	e.closed = true
	close(e.queue)
	e.mu.Unlock()

	done := make(chan struct{})
	go func() {
		e.worker.Wait()
		close(done)
	}()
	select {
	case <-done:
		e.cancel()
		return nil
	case <-ctx.Done():
		e.cancel()
		return ctx.Err()
	}
}

func (e *Exporter) run() {
	defer e.worker.Done()
	for record := range e.queue {
		e.deliver(record)
	}
}

func (e *Exporter) deliver(record exportSpan) {
	payload, err := record.marshal(e.cfg.ServiceName, e.cfg.ServiceVersion, e.cfg.Environment)
	if err != nil {
		return
	}
	postJSON(e.ctx, e.cfg.ExportTimeout, e.cfg.Client, e.endpoint, e.headers, payload)
}

type otlpAnyValue struct {
	StringValue string `json:"stringValue,omitempty"`
	IntValue    string `json:"intValue,omitempty"`
}

type otlpAttribute struct {
	Key   string       `json:"key"`
	Value otlpAnyValue `json:"value"`
}

type otlpStatus struct {
	Code int `json:"code"`
}

type otlpSpan struct {
	TraceID           string          `json:"traceId"`
	SpanID            string          `json:"spanId"`
	ParentSpanID      string          `json:"parentSpanId,omitempty"`
	Name              string          `json:"name"`
	Kind              int             `json:"kind"`
	StartTimeUnixNano string          `json:"startTimeUnixNano"`
	EndTimeUnixNano   string          `json:"endTimeUnixNano"`
	Attributes        []otlpAttribute `json:"attributes,omitempty"`
	Status            otlpStatus      `json:"status"`
}

type otlpScopeSpans struct {
	Scope struct {
		Name string `json:"name"`
	} `json:"scope"`
	Spans []otlpSpan `json:"spans"`
}

type otlpResource struct {
	Attributes []otlpAttribute `json:"attributes"`
}

type otlpResourceSpans struct {
	Resource   otlpResource     `json:"resource"`
	ScopeSpans []otlpScopeSpans `json:"scopeSpans"`
}

type otlpPayload struct {
	ResourceSpans []otlpResourceSpans `json:"resourceSpans"`
}

func stringAttr(key, value string) otlpAttribute {
	return otlpAttribute{Key: key, Value: otlpAnyValue{StringValue: value}}
}

func intAttr(key string, value int) otlpAttribute {
	return otlpAttribute{Key: key, Value: otlpAnyValue{IntValue: strconv.Itoa(value)}}
}

// marshal renders one span as an OTLP/HTTP JSON ExportTraceServiceRequest.
// Trace and span ids are hex-encoded per the OTLP JSON mapping.
func (r exportSpan) marshal(serviceName, serviceVersion, environment string) ([]byte, error) {
	span := otlpSpan{
		TraceID:           r.traceID,
		SpanID:            r.spanID,
		ParentSpanID:      r.parentSpanID,
		Name:              r.name,
		Kind:              spanKindServer,
		StartTimeUnixNano: strconv.FormatInt(r.start.UnixNano(), 10),
		EndTimeUnixNano:   strconv.FormatInt(r.end.UnixNano(), 10),
		Status:            otlpStatus{Code: otlpStatusOK},
	}
	if r.statusCode >= http.StatusInternalServerError || r.statusCode == 0 {
		span.Status.Code = otlpStatusError
	}
	span.Attributes = append(span.Attributes,
		stringAttr("http.request.method", r.method),
		stringAttr("url.path", r.path),
	)
	if r.statusCode != 0 {
		span.Attributes = append(span.Attributes, intAttr("http.response.status_code", r.statusCode))
	}
	if r.tracestate != "" {
		span.Attributes = append(span.Attributes, stringAttr("w3c.tracestate", r.tracestate))
	}
	if r.sampled {
		span.Attributes = append(span.Attributes, stringAttr("w3c.sampled", "true"))
	}
	resourceAttrs := []otlpAttribute{
		stringAttr("service.name", serviceName),
		stringAttr("service.version", serviceVersion),
	}
	if strings.TrimSpace(environment) != "" {
		resourceAttrs = append(resourceAttrs, stringAttr("deployment.environment.name", strings.TrimSpace(environment)))
	}
	resource := otlpResource{Attributes: resourceAttrs}
	payload := otlpPayload{ResourceSpans: []otlpResourceSpans{{
		Resource: resource,
		ScopeSpans: []otlpScopeSpans{{
			Spans: []otlpSpan{span},
		}},
	}}}
	payload.ResourceSpans[0].ScopeSpans[0].Scope.Name = "chefgroep-orchestrator"
	return json.Marshal(payload)
}
