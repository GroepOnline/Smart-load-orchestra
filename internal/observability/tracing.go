package observability

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// W3C Trace Context propagation and a minimal OTLP/HTTP JSON exporter. The
// wire format implemented here follows the W3C Trace Context recommendation
// (https://www.w3.org/TR/trace-context/) and the OTLP/HTTP JSON mapping
// (https://opentelemetry.io/docs/specs/otlp/#json-protobuf-encoding).

const (
	// flagSampled is the single defined traceparent flag bit.
	flagSampled byte = 0x01
	// spanKindServer marks a server-side span in the OTLP payload.
	spanKindServer = 2
	// otlpStatusOK / otlpStatusError are OTLP status enum values.
	otlpStatusOK    = 1
	otlpStatusError = 2
	// W3C Trace Context tracestate grammar limits and combined header size cap.
	maxTracestateBytes       = 512
	maxTracestateMembers     = 32
	maxTracestateKeyBytes    = 256
	maxTracestateTenantBytes = 241
	maxTracestateSystemBytes = 14
	maxTracestateValueBytes  = 256
	// Cap drained OTLP response bodies so a misbehaving collector cannot force
	// unbounded reads on the export worker.
	maxExportResponseBytes = 64 * 1024
	hexDigits              = "0123456789abcdef"
)

// defaultExportBuffer bounds the queued span backlog when ExporterConfig does
// not supply one; deeper bursts drop spans rather than block requests.
var defaultExportBuffer = 64

type spanContextKey struct{}

// SpanContext carries the W3C trace identifiers for one server span.
type SpanContext struct {
	TraceID      [16]byte
	SpanID       [8]byte
	ParentSpanID [8]byte
	Flags        byte
	Tracestate   string
	HasParent    bool
}

// TraceID renders the trace id in the canonical lowercase hex form.
func (c SpanContext) TraceIDHex() string {
	return hex.EncodeToString(c.TraceID[:])
}

// SpanIDHex renders the span id in the canonical lowercase hex form.
func (c SpanContext) SpanIDHex() string {
	return hex.EncodeToString(c.SpanID[:])
}

// Traceparent renders the context as a W3C traceparent header value.
func (c SpanContext) Traceparent() string {
	buf := [55]byte{'0', '0', '-', 35: '-', 52: '-'}
	hex.Encode(buf[3:35], c.TraceID[:])
	hex.Encode(buf[36:52], c.SpanID[:])
	flags := c.Flags & flagSampled
	buf[53], buf[54] = hexDigits[flags>>4], hexDigits[flags&0x0f]
	return string(buf[:])
}

// Span describes one in-flight server operation; it is stored in the request
// context and exported (if configured) when the handler returns.
type Span struct {
	ctx        SpanContext
	name       string
	start      time.Time
	end        time.Time
	statusCode int
}

// Context returns the span's W3C context.
func (s *Span) Context() SpanContext {
	return s.ctx
}

// TraceID returns the lowercase hex trace id, handy for log correlation.
func (s *Span) TraceID() string {
	return s.ctx.TraceIDHex()
}

// SpanFromContext extracts the span placed by the Trace middleware.
func SpanFromContext(ctx context.Context) *Span {
	span, _ := ctx.Value(spanContextKey{}).(*Span)
	return span
}

// decodeLowerHexNibble decodes one lowercase ASCII hex byte (0-9, a-f).
func decodeLowerHexNibble(c byte) (byte, bool) {
	switch {
	case c >= '0' && c <= '9':
		return c - '0', true
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10, true
	default:
		return 0, false
	}
}

// decodeLowerHexByte decodes two lowercase ASCII hex bytes into one byte.
func decodeLowerHexByte(hi, lo byte) (byte, bool) {
	h, ok1 := decodeLowerHexNibble(hi)
	l, ok2 := decodeLowerHexNibble(lo)
	if !ok1 || !ok2 {
		return 0, false
	}
	return (h << 4) | l, true
}

// decodeLowerHexNonZero decodes lowercase hex directly into dst and rejects
// all-zero identifiers without heap allocation.
func decodeLowerHexNonZero(dst []byte, src string) bool {
	var nonZero byte
	for i := range dst {
		b, ok := decodeLowerHexByte(src[2*i], src[2*i+1])
		if !ok {
			return false
		}
		dst[i] = b
		nonZero |= b
	}
	return nonZero != 0
}

// ParseTraceparent validates a W3C traceparent header
// ("00-<trace-id>-<span-id>-<flags>"). It returns false for malformed values,
// version "ff", all-zero ids, uppercase hex, and version-00 headers with extra
// fields (future versions may append fields).
func ParseTraceparent(header string) (SpanContext, bool) {
	var out SpanContext
	if len(header) < 55 || header[2] != '-' || header[35] != '-' || header[52] != '-' {
		return out, false
	}
	version, ok := decodeLowerHexByte(header[0], header[1])
	if !ok || version == 0xff {
		return out, false
	}
	if len(header) > 55 && (header[55] != '-' || version == 0x00 || strings.IndexByte(header[56:], ',') >= 0) {
		return out, false
	}
	if !decodeLowerHexNonZero(out.TraceID[:], header[3:35]) || !decodeLowerHexNonZero(out.SpanID[:], header[36:52]) {
		return SpanContext{}, false
	}
	flags, ok := decodeLowerHexByte(header[53], header[54])
	if !ok {
		return SpanContext{}, false
	}
	out.Flags = flags
	out.HasParent = true
	return out, true
}

func isZero(b []byte) bool {
	return slices.IndexFunc(b, func(v byte) bool { return v != 0 }) < 0
}

func randomBytes(dst []byte) {
	for isZero(dst) {
		// crypto/rand.Read is documented to never return an error.
		_, _ = rand.Read(dst)
	}
}

func newSpanContext(parent SpanContext) SpanContext {
	out := SpanContext{Flags: flagSampled}
	if parent.HasParent {
		out.TraceID = parent.TraceID
		out.ParentSpanID = parent.SpanID
		out.Flags = parent.Flags
		out.Tracestate = parent.Tracestate
		out.HasParent = true
	} else {
		randomBytes(out.TraceID[:])
	}
	randomBytes(out.SpanID[:])
	return out
}

func isLowerAlpha(b byte) bool {
	return b >= 'a' && b <= 'z'
}

func isDigit(b byte) bool {
	return b >= '0' && b <= '9'
}

func isTracestateKeyChar(b byte) bool {
	return isLowerAlpha(b) || isDigit(b) || b == '_' || b == '-' || b == '*' || b == '/'
}

func isValidTracestateKey(k string) bool {
	tenant, system, multi := strings.Cut(k, "@")
	if !multi {
		if len(k) == 0 || len(k) > maxTracestateKeyBytes || !isLowerAlpha(k[0]) {
			return false
		}
		return allTracestateKeyChars(k[1:])
	}
	if len(tenant) == 0 || len(tenant) > maxTracestateTenantBytes ||
		len(system) == 0 || len(system) > maxTracestateSystemBytes {
		return false
	}
	if !isLowerAlpha(tenant[0]) && !isDigit(tenant[0]) {
		return false
	}
	if !isLowerAlpha(system[0]) {
		return false
	}
	return allTracestateKeyChars(tenant[1:]) && allTracestateKeyChars(system[1:])
}

// allTracestateKeyChars reports whether every byte is a valid key character.
func allTracestateKeyChars(s string) bool {
	for i := 0; i < len(s); i++ {
		if !isTracestateKeyChar(s[i]) {
			return false
		}
	}
	return true
}

func isValidTracestateValue(v string) bool {
	if len(v) == 0 || len(v) > maxTracestateValueBytes {
		return false
	}
	for i := range len(v) {
		b := v[i]
		if b < 0x20 || b > 0x7e || b == ',' || b == '=' {
			return false
		}
	}
	return v[len(v)-1] != 0x20
}

// sanitizeTracestate validates incoming tracestate headers against the W3C
// Trace Context section 3.3.1 key/value/list grammar (simple and multi-tenant
// keys, printable ASCII values without trailing space, unique keys, at most 32
// list-members) and enforces a 512-byte combined size cap. Invalid or
// oversized tracestate headers are dropped (returning "") without invalidating
// traceparent.
func sanitizeTracestate(values []string) string {
	var nonEmpty []string
	total := 0
	for _, v := range values {
		v = strings.Trim(v, " \t")
		if v == "" {
			continue
		}
		if len(nonEmpty) > 0 {
			total++
		}
		total += len(v)
		if total > maxTracestateBytes {
			return ""
		}
		nonEmpty = append(nonEmpty, v)
	}
	if len(nonEmpty) == 0 {
		return ""
	}
	combined := strings.Join(nonEmpty, ",")
	seen := make(map[string]bool)
	var valid []string
	for _, rawMember := range strings.Split(combined, ",") {
		member := strings.Trim(rawMember, " \t")
		if member == "" {
			continue
		}
		if len(valid) >= maxTracestateMembers {
			return ""
		}
		k, v, ok := strings.Cut(member, "=")
		if !ok || !isValidTracestateKey(k) || !isValidTracestateValue(v) || seen[k] {
			return ""
		}
		seen[k] = true
		valid = append(valid, member)
	}
	if len(valid) == 0 {
		return ""
	}
	return strings.Join(valid, ",")
}

// Trace returns middleware implementing W3C Trace Context: it accepts a single
// valid incoming traceparent (rejecting duplicate traceparent headers per W3C
// Trace Context section 3.2.1), derives a child server span (or starts a new
// root), echoes the span context back in the traceparent response header,
// stores the span in the request context, and exports a finished span via
// exporter when non-nil.
func Trace(exporter *Exporter) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var parent SpanContext
			var ok bool
			if vals := r.Header.Values("traceparent"); len(vals) == 1 {
				parent, ok = ParseTraceparent(vals[0])
			}
			spanCtx := newSpanContext(parent)
			if ok {
				spanCtx.Tracestate = sanitizeTracestate(r.Header.Values("tracestate"))
			}
			span := &Span{
				ctx:   spanCtx,
				name:  r.Method + " " + r.URL.Path,
				start: time.Now(),
			}
			ctx := context.WithValue(r.Context(), spanContextKey{}, span)
			w.Header().Set("traceparent", spanCtx.Traceparent())
			recorder := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
			next.ServeHTTP(recorder, r.WithContext(ctx))
			span.end = time.Now()
			span.statusCode = recorder.status
			if exporter != nil {
				exporter.Export(span)
			}
		})
	}
}

// Doer is the minimal outbound HTTP contract satisfied by *http.Client (from
// internal/httpclient) without referencing the concrete type here.
type Doer interface {
	Do(req *http.Request) (*http.Response, error)
}

// ExporterConfig wires the optional OTLP/HTTP export. Endpoint comes from the
// OTEL_EXPORTER_OTLP_ENDPOINT Class-B env var read in cmd/chef-server; the
// payload is posted to <endpoint>/v1/traces. ExportTimeout must be positive
// and bounds each outbound export request so a stalled collector cannot wedge
// the sole drain worker.
type ExporterConfig struct {
	Endpoint       string
	Client         Doer
	ServiceName    string
	ServiceVersion string
	Buffer         int
	ExportTimeout  time.Duration
}

// Exporter asynchronously pushes finished spans to an OTLP/HTTP endpoint. A
// full queue drops spans instead of blocking request handlers.
type Exporter struct {
	cfg      ExporterConfig
	endpoint string
	queue    chan exportSpan
	ctx      context.Context
	cancel   context.CancelFunc
	worker   sync.WaitGroup
	mu       sync.RWMutex
	closed   bool
	dropped  atomic.Int64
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

// NewExporter validates the endpoint and export timeout, then starts the drain
// worker.
func NewExporter(cfg ExporterConfig) (*Exporter, error) {
	if cfg.Client == nil {
		return nil, fmt.Errorf("observability: OTLP exporter requires an HTTP client")
	}
	parsed, err := url.Parse(cfg.Endpoint)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return nil, fmt.Errorf("observability: invalid OTLP endpoint %q", cfg.Endpoint)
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
		endpoint: strings.TrimRight(cfg.Endpoint, "/") + "/v1/traces",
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
	payload, err := record.marshal(e.cfg.ServiceName, e.cfg.ServiceVersion)
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(e.ctx, e.cfg.ExportTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.endpoint, bytes.NewReader(payload))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := e.cfg.Client.Do(req)
	if err != nil {
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, maxExportResponseBytes))
	_ = res.Body.Close()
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
func (r exportSpan) marshal(serviceName, serviceVersion string) ([]byte, error) {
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
	resource := otlpResource{Attributes: []otlpAttribute{
		stringAttr("service.name", serviceName),
		stringAttr("service.version", serviceVersion),
	}}
	payload := otlpPayload{ResourceSpans: []otlpResourceSpans{{
		Resource: resource,
		ScopeSpans: []otlpScopeSpans{{
			Spans: []otlpSpan{span},
		}},
	}}}
	payload.ResourceSpans[0].ScopeSpans[0].Scope.Name = "chefgroep-orchestrator"
	return json.Marshal(payload)
}
