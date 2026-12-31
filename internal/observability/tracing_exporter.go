package observability

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
)

const (
	metricOTLPSpansDropped      = "chef_orchestrator_otlp_spans_dropped_total"
	metricOTLPSpansExportFailed = "chef_orchestrator_otlp_spans_export_failed_total"
)

// Doer is the minimal outbound HTTP contract satisfied by *http.Client (from
// pkg/httpclient) without referencing the concrete type here.
type Doer interface {
	Do(req *http.Request) (*http.Response, error)
}

// ExporterConfig wires the optional OTLP/HTTP export. Endpoint comes from the
// OTEL_EXPORTER_OTLP_ENDPOINT Class-B env var (posting to <endpoint>/v1/traces);
// TracesEndpoint (OTEL_EXPORTER_OTLP_TRACES_ENDPOINT) takes precedence and
// preserves custom paths verbatim. RawHeaders (OTEL_EXPORTER_OTLP_HEADERS) and
// Headers attach validated authentication headers to each export request.
// ExportTimeout must be positive and bounds each outbound export request so a
// stalled collector cannot wedge the sole drain worker. BatchSize and
// FlushInterval configure multi-span batching; when both are zero, each span
// is delivered immediately.
type ExporterConfig struct {
	Endpoint         string
	TracesEndpoint   string
	RawHeaders       string
	Headers          map[string]string
	Client           Doer
	ServiceName      string
	ServiceVersion   string
	Environment      string
	Buffer           int
	BatchSize        int
	FlushInterval    time.Duration
	ExportTimeout    time.Duration
	Logger           *slog.Logger
	ErrorLogInterval time.Duration
}

type exporterCloseState struct {
	mu     sync.RWMutex
	closed bool
}

type exporterCounters struct {
	dropped atomic.Int64
	failed  atomic.Int64
}

// Exporter asynchronously pushes finished spans to an OTLP/HTTP endpoint in
// configurable batches. A full queue drops spans instead of blocking request
// handlers.
type Exporter struct {
	cfg           ExporterConfig
	endpoint      string
	headers       map[string]string
	batchSize     int
	flushInterval time.Duration
	queue         chan exportSpan
	ctx           context.Context
	cancel        context.CancelFunc
	worker        sync.WaitGroup
	exporterCloseState
	counters       exporterCounters
	lastErrLog     time.Time
	suppressedErrs int64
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

// NewExporter validates the endpoint, headers, batch settings, and export
// timeout, then starts the drain worker.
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
	if err := validateExporterKnobs(cfg); err != nil {
		return nil, err
	}
	buffer := cfg.Buffer
	if buffer <= 0 {
		buffer = defaultExportBuffer
	}
	batchSize := resolveBatchSize(cfg.BatchSize, cfg.FlushInterval, buffer)
	ctx, cancel := context.WithCancel(context.Background())
	exporter := &Exporter{
		cfg:           cfg,
		endpoint:      endpoint,
		headers:       headers,
		batchSize:     batchSize,
		flushInterval: cfg.FlushInterval,
		queue:         make(chan exportSpan, buffer),
		ctx:           ctx,
		cancel:        cancel,
	}
	exporter.worker.Add(1)
	go exporter.run()
	return exporter, nil
}

func validateExporterKnobs(cfg ExporterConfig) error {
	if cfg.ExportTimeout <= 0 {
		return fmt.Errorf("observability: OTLP exporter requires a positive ExportTimeout")
	}
	if cfg.Buffer < 0 {
		return fmt.Errorf("observability: OTLP exporter Buffer must not be negative")
	}
	if cfg.BatchSize < 0 {
		return fmt.Errorf("observability: OTLP exporter BatchSize must not be negative")
	}
	if cfg.FlushInterval < 0 {
		return fmt.Errorf("observability: OTLP exporter FlushInterval must not be negative")
	}
	if cfg.ErrorLogInterval < 0 {
		return fmt.Errorf("observability: OTLP exporter ErrorLogInterval must not be negative")
	}
	if cfg.BatchSize > 1 && cfg.FlushInterval <= 0 {
		return fmt.Errorf("observability: OTLP exporter requires a positive FlushInterval when BatchSize > 1")
	}
	return nil
}

func resolveBatchSize(configured int, flushInterval time.Duration, buffer int) int {
	if configured > 0 {
		return configured
	}
	if flushInterval > 0 {
		return buffer
	}
	return 1
}

// Export snapshots the finished span and queues it for delivery. When the
// queue is full the span is dropped and counted (see Dropped).
func (e *Exporter) Export(span *Span) {
	if e == nil || span == nil {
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
		e.counters.dropped.Add(1)
		return
	}
	select {
	case e.queue <- record:
	default:
		e.counters.dropped.Add(1)
	}
}

// Dropped reports how many spans were discarded because the queue was full or
// the exporter had already shut down.
func (e *Exporter) Dropped() int64 {
	if e == nil {
		return 0
	}
	return e.counters.dropped.Load()
}

// Failed reports how many spans failed OTLP marshaling or HTTP delivery.
func (e *Exporter) Failed() int64 {
	if e == nil {
		return 0
	}
	return e.counters.failed.Load()
}

// WriteMetrics appends OTLP span queue drop and export failure counters in
// Prometheus 0.0.4 text exposition format.
func (e *Exporter) WriteMetrics(_ context.Context, out *strings.Builder) {
	if e == nil || out == nil {
		return
	}
	var numBuf [32]byte

	writeMetricHead(out, metricOTLPSpansDropped, "Total OTLP spans dropped due to full export queue or shutdown.", "counter")
	out.WriteString(metricOTLPSpansDropped)
	out.WriteByte(' ')
	out.Write(strconv.AppendInt(numBuf[:0], e.Dropped(), 10))
	out.WriteByte('\n')

	writeMetricHead(out, metricOTLPSpansExportFailed, "Total OTLP spans that failed export delivery.", "counter")
	out.WriteString(metricOTLPSpansExportFailed)
	out.WriteByte(' ')
	out.Write(strconv.AppendInt(numBuf[:0], e.Failed(), 10))
	out.WriteByte('\n')
}

// Shutdown stops accepting spans, drains the queue, and waits for in-flight
// deliveries until ctx expires. After ctx expiry it cancels outstanding POSTs.
func (e *Exporter) Shutdown(ctx context.Context) error {
	if e == nil {
		return nil
	}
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
	batch := make([]exportSpan, 0, e.batchSize)
	var timer *time.Timer
	var timerC <-chan time.Time
	stopTimer := func() {
		if timer == nil {
			return
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timerC = nil
	}
	flush := func() {
		if len(batch) == 0 {
			return
		}
		stopTimer()
		e.deliverBatch(batch)
		batch = batch[:0]
	}
	for {
		select {
		case record, ok := <-e.queue:
			if !ok {
				flush()
				return
			}
			batch = append(batch, record)
			if len(batch) >= e.batchSize {
				flush()
				continue
			}
			if len(batch) == 1 && e.flushInterval > 0 {
				if timer == nil {
					timer = time.NewTimer(e.flushInterval)
				} else {
					timer.Reset(e.flushInterval)
				}
				timerC = timer.C
			}
		case <-timerC:
			timerC = nil
			flush()
		}
	}
}

func (e *Exporter) deliverBatch(records []exportSpan) {
	if len(records) == 0 {
		return
	}
	payload, err := marshalBatch(records, e.cfg.ServiceName, e.cfg.ServiceVersion, e.cfg.Environment)
	if err != nil {
		e.recordDeliveryFailure(len(records), 0, err)
		return
	}
	status, err := postJSON(e.ctx, e.cfg.ExportTimeout, e.cfg.Client, e.endpoint, e.headers, payload)
	if err != nil {
		e.recordDeliveryFailure(len(records), status, err)
	}
}

func (e *Exporter) recordDeliveryFailure(batchLen, statusCode int, err error) {
	failedTotal := e.counters.failed.Add(int64(batchLen))
	if e.cfg.Logger == nil {
		return
	}
	now := clock.Now()
	if !e.lastErrLog.IsZero() && e.cfg.ErrorLogInterval > 0 && now.Sub(e.lastErrLog) < e.cfg.ErrorLogInterval {
		e.suppressedErrs++
		return
	}
	attrs := []slog.Attr{
		slog.String("endpoint", scrubHeaderValues(e.endpoint, e.headers)),
		slog.Int("batch_size", batchLen),
		slog.Int64("failed_total", failedTotal),
		slog.Int64("dropped_total", e.counters.dropped.Load()),
		slog.String("error", scrubHeaderValues(err.Error(), e.headers)),
	}
	if statusCode > 0 {
		attrs = append(attrs, slog.Int("status_code", statusCode))
	}
	if e.suppressedErrs > 0 {
		attrs = append(attrs, slog.Int64("suppressed_errors", e.suppressedErrs))
		e.suppressedErrs = 0
	}
	e.lastErrLog = now
	e.cfg.Logger.LogAttrs(context.Background(), slog.LevelWarn, "otlp trace export failed", attrs...)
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

func (r exportSpan) toOTLP() otlpSpan {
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
	if r.method != "" || r.path != "" {
		span.Attributes = append(span.Attributes,
			stringAttr("http.request.method", r.method),
			stringAttr("url.path", r.path),
		)
	}
	if r.statusCode != 0 {
		span.Attributes = append(span.Attributes, intAttr("http.response.status_code", r.statusCode))
	}
	if r.tracestate != "" {
		span.Attributes = append(span.Attributes, stringAttr("w3c.tracestate", r.tracestate))
	}
	if r.sampled {
		span.Attributes = append(span.Attributes, stringAttr("w3c.sampled", "true"))
	}
	return span
}

// marshalBatch renders one or more spans as a single OTLP/HTTP JSON
// ExportTraceServiceRequest. Trace and span ids are hex-encoded per the OTLP
// JSON mapping.
func marshalBatch(records []exportSpan, serviceName, serviceVersion, environment string) ([]byte, error) {
	spans := make([]otlpSpan, len(records))
	for i, r := range records {
		spans[i] = r.toOTLP()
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
			Spans: spans,
		}},
	}}}
	payload.ResourceSpans[0].ScopeSpans[0].Scope.Name = "chefgroep-orchestrator"
	return json.Marshal(payload)
}
