package observability

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"github.com/GroepOnline/Smart-load-orchestra/internal/clientctx"
	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/pkg/httpclient"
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
type requestIDContextKey struct{}

func init() {
	httpclient.RegisterContextHeaderInjector(InjectTraceHeaders)
}

// WithSpanContext attaches a Span carrying sc to ctx so downstream HTTP
// clients and async dispatchers can continue the W3C trace.
func WithSpanContext(ctx context.Context, sc SpanContext) context.Context {
	return context.WithValue(ctx, spanContextKey{}, &Span{ctx: sc})
}

// WithRequestID stores a validated request identifier in ctx.
func WithRequestID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, requestIDContextKey{}, id)
}

// RequestIDFromContext returns the request identifier stored in ctx, if any.
func RequestIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	id, _ := ctx.Value(requestIDContextKey{}).(string)
	return id
}

func isValidRequestID(s string) bool {
	if len(s) == 0 || len(s) > 64 {
		return false
	}
	for i := range len(s) {
		c := s[i]
		isAlphaNum := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
		if !isAlphaNum && c != '-' && c != '_' {
			return false
		}
	}
	return true
}

// ResolveRequestID validates an incoming X-Request-Id header or generates a
// fresh 128-bit lowercase hex identifier when absent or invalid.
func ResolveRequestID(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if isValidRequestID(trimmed) {
		return trimmed
	}
	var b [16]byte
	randomBytes(b[:])
	return hex.EncodeToString(b[:])
}

// InjectTraceHeaders writes W3C traceparent, tracestate, and X-Request-Id from
// ctx into h without overwriting headers already set by the caller.
func InjectTraceHeaders(ctx context.Context, h http.Header) {
	if ctx == nil || h == nil {
		return
	}
	if span := SpanFromContext(ctx); span != nil {
		sc := span.Context()
		if h.Get("traceparent") == "" {
			h.Set("traceparent", sc.Traceparent())
		}
		if sc.Tracestate != "" && h.Get("tracestate") == "" {
			h.Set("tracestate", sc.Tracestate)
		}
	}
	if reqID := RequestIDFromContext(ctx); reqID != "" && h.Get("X-Request-Id") == "" {
		h.Set("X-Request-Id", reqID)
	}
}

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
	if ctx == nil {
		return nil
	}
	span, _ := ctx.Value(spanContextKey{}).(*Span)
	return span
}

// StartSpan creates a new child (or root) Span attached to ctx so outbound
// httpclient calls propagate W3C traceparent and X-Request-Id headers.
func StartSpan(ctx context.Context, name string) (context.Context, *Span) {
	if ctx == nil {
		ctx = context.Background()
	}
	var parent SpanContext
	if existing := SpanFromContext(ctx); existing != nil {
		parent = existing.Context()
		parent.HasParent = true
	}
	span := &Span{
		ctx:   newSpanContext(parent),
		name:  name,
		start: clock.Now(),
	}
	ctx = context.WithValue(ctx, spanContextKey{}, span)
	if RequestIDFromContext(ctx) == "" {
		ctx = WithRequestID(ctx, ResolveRequestID(""))
	}
	return ctx, span
}

// FinishSpan closes span with statusCode and enqueues it for OTLP export when
// exporter is non-nil.
func FinishSpan(span *Span, statusCode int, exporter *Exporter) {
	if span == nil {
		return
	}
	span.end = clock.Now()
	span.statusCode = statusCode
	if exporter != nil {
		exporter.Export(span)
	}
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
	for rawMember := range strings.SplitSeq(combined, ",") {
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
				start: clock.Now(),
			}
			reqID := ResolveRequestID(r.Header.Get("X-Request-Id"))
			ctx := context.WithValue(r.Context(), spanContextKey{}, span)
			ctx = WithRequestID(ctx, reqID)
			if cc := clientctx.Parse(r.Header.Get(clientctx.HeaderName)); !cc.IsZero() {
				ctx = clientctx.With(ctx, cc)
			}
			w.Header().Set("traceparent", spanCtx.Traceparent())
			w.Header().Set("X-Request-Id", reqID)
			recorder := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
			next.ServeHTTP(recorder, r.WithContext(ctx))
			span.end = clock.Now()
			span.statusCode = recorder.status
			if exporter != nil {
				exporter.Export(span)
			}
		})
	}
}
