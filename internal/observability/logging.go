package observability

import (
	"context"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"io"
	"log/slog"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/clientctx"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redact"
	"github.com/getsentry/sentry-go"
)

const redactedValue = redact.RedactedValue

func normalizeKey(key string) string {
	return redact.NormalizeKey(key)
}

// IsSensitiveKey reports whether a structured-log key names a secret-shaped
// field. Matching is deliberately broad: an over-redacted field is harmless, a
// leaked secret is not.
func IsSensitiveKey(key string) bool {
	return redact.IsSensitiveKey(key)
}

// ScrubString redacts inline credentials (URL userinfo, Bearer tokens, and
// secret-shaped key=value pairs) from a free-form string without altering
// non-sensitive text.
func ScrubString(s string) string {
	return redact.ScrubString(s)
}

func scrubStringValue(s string) (string, bool) {
	return redact.ScrubStringValue(s)
}

func hasSensitiveGroup(groups []string) bool {
	return slices.ContainsFunc(groups, IsSensitiveKey)
}

// ScrubAttr is a slog.HandlerOptions.ReplaceAttr hook that redacts the value of
// any attribute whose key or enclosing group looks secret-shaped, and scrubs
// inline secrets and nested containers (maps, slices, http.Header, LogValuer,
// error, fmt.Stringer) without mutating caller inputs.
func ScrubAttr(groups []string, a slog.Attr) slog.Attr {
	if hasSensitiveGroup(groups) || IsSensitiveKey(a.Key) {
		return slog.String(a.Key, redactedValue)
	}
	a.Value = scrubValue(a.Value)
	return a
}

func scrubValue(v slog.Value) slog.Value {
	switch v.Kind() {
	case slog.KindGroup:
		attrs := v.Group()
		out := make([]slog.Attr, len(attrs))
		for i, attr := range attrs {
			if IsSensitiveKey(attr.Key) {
				out[i] = slog.String(attr.Key, redactedValue)
				continue
			}
			attr.Value = scrubValue(attr.Value)
			out[i] = attr
		}
		return slog.GroupValue(out...)
	case slog.KindLogValuer:
		return scrubValue(v.Resolve())
	case slog.KindString:
		if scrubbed, changed := scrubStringValue(v.String()); changed {
			return slog.StringValue(scrubbed)
		}
	case slog.KindAny:
		if scrubbed, ok := scrubAny(v.Any()); ok {
			return slog.AnyValue(scrubbed)
		}
	default:
		return v
	}
	return v
}

func slogValueToAny(v slog.Value) any {
	switch v.Kind() {
	case slog.KindLogValuer:
		return slogValueToAny(v.Resolve())
	case slog.KindGroup:
		attrs := v.Group()
		out := make(map[string]any, len(attrs))
		for _, attr := range attrs {
			if IsSensitiveKey(attr.Key) {
				out[attr.Key] = redactedValue
				continue
			}
			out[attr.Key] = slogValueToAny(attr.Value)
		}
		return out
	case slog.KindString:
		return ScrubString(v.String())
	case slog.KindAny:
		if scrubbed, ok := scrubAny(v.Any()); ok {
			return scrubbed
		}
		return v.Any()
	default:
		return v.Any()
	}
}

func scrubHeaderMap(m map[string][]string) map[string][]string {
	out := make(map[string][]string, len(m))
	for k, vals := range m {
		if IsSensitiveKey(k) {
			out[k] = []string{redactedValue}
			continue
		}
		cp := make([]string, len(vals))
		for i, val := range vals {
			cp[i] = ScrubString(val)
		}
		out[k] = cp
	}
	return out
}

func isNilPointer(v any) bool {
	rv := reflect.ValueOf(v)
	return rv.Kind() == reflect.Pointer && rv.IsNil()
}

func scrubAny(v any) (any, bool) {
	if isNilPointer(v) {
		return nil, false
	}
	switch typed := v.(type) {
	case string:
		return scrubString(typed)
	case []byte:
		return scrubString(string(typed))
	case http.Header:
		return http.Header(scrubHeaderMap(typed)), true
	case map[string][]string:
		return scrubHeaderMap(typed), true
	case map[string]any:
		return scrubAnyMap(typed), true
	case map[string]string:
		return scrubStringMap(typed), true
	case []string:
		return scrubStringSlice(typed), true
	case []any:
		return scrubAnySlice(typed), true
	case slog.LogValuer:
		return slogValueToAny(typed.LogValue()), true
	case error:
		return scrubString(typed.Error())
	case fmt.Stringer:
		return scrubString(typed.String())
	}
	return scrubReflected(v)
}

// scrubString redacts a single string, reporting whether anything changed.
func scrubString(s string) (any, bool) {
	if scrubbed, changed := scrubStringValue(s); changed {
		return scrubbed, true
	}
	return nil, false
}

func scrubAnyMap(in map[string]any) map[string]any {
	out := make(map[string]any, len(in))
	for k, val := range in {
		if IsSensitiveKey(k) {
			out[k] = redactedValue
			continue
		}
		if nested, ok := scrubAny(val); ok {
			out[k] = nested
		} else {
			out[k] = val
		}
	}
	return out
}

func scrubStringMap(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	for k, val := range in {
		if IsSensitiveKey(k) {
			out[k] = redactedValue
		} else {
			out[k] = ScrubString(val)
		}
	}
	return out
}

func scrubStringSlice(in []string) []string {
	out := make([]string, len(in))
	for i, val := range in {
		out[i] = ScrubString(val)
	}
	return out
}

func scrubAnySlice(in []any) []any {
	out := make([]any, len(in))
	for i, val := range in {
		if nested, ok := scrubAny(val); ok {
			out[i] = nested
		} else {
			out[i] = val
		}
	}
	return out
}

func scrubReflected(v any) (any, bool) {
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Slice, reflect.Array:
		out := make([]any, rv.Len())
		changed := false
		for i := range rv.Len() {
			elem := rv.Index(i).Interface()
			if nested, ok := scrubAny(elem); ok {
				out[i] = nested
				changed = true
			} else {
				out[i] = elem
			}
		}
		if changed {
			return out, true
		}
	case reflect.Map:
		if rv.Type().Key().Kind() != reflect.String {
			return nil, false
		}
		out := make(map[string]any, rv.Len())
		iter := rv.MapRange()
		for iter.Next() {
			k := iter.Key().String()
			if IsSensitiveKey(k) {
				out[k] = redactedValue
				continue
			}
			elem := iter.Value().Interface()
			if nested, ok := scrubAny(elem); ok {
				out[k] = nested
			} else {
				out[k] = elem
			}
		}
		return out, true
	default:
		return nil, false
	}
	return nil, false
}

// ParseLevel converts a configured level name into a slog.Level. An empty
// string selects the info default; accepted names follow slog.Level
// conventions (debug, info, warn, error, numeric offsets).
func ParseLevel(raw string) (slog.Level, error) {
	if strings.TrimSpace(raw) == "" {
		return slog.LevelInfo, nil
	}
	var level slog.Level
	if err := level.UnmarshalText([]byte(raw)); err != nil {
		return slog.LevelInfo, fmt.Errorf("invalid log level %q", raw)
	}
	return level, nil
}

// NewLogger builds the scrubbing slog JSON logger used by chef-server. The
// level is supplied by the caller (Class-B/C configuration); nothing is
// hardcoded here. When a request context carries an error-tracking hub,
// warn/error records also become Sentry breadcrumbs so the trail leading to a
// captured event survives in the alerting product.
func NewLogger(level slog.Level, w io.Writer) *slog.Logger {
	handler := slog.NewJSONHandler(w, &slog.HandlerOptions{
		Level:       level,
		ReplaceAttr: ScrubAttr,
	})
	return slog.New(breadcrumbHandler{next: handler})
}

// LogRequests returns middleware that emits one scrubbed JSON log record per
// request with method, path, status, duration and trace_id (when present). A
// panicking handler still produces a record (with status 500 when nothing was
// written yet) before the panic continues to the error-tracking recoverer.
func LogRequests(logger *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := clock.Now()
			recorder := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
			defer func() {
				recovered := recover()
				if recovered != nil && !recorder.wrote {
					recorder.status = http.StatusInternalServerError
				}
				attrs := []slog.Attr{
					slog.String("method", r.Method),
					slog.String("path", r.URL.Path),
					slog.Int("status", recorder.status),
					slog.Duration("duration", time.Since(start)),
				}
				if span := SpanFromContext(r.Context()); span != nil {
					traceID := span.TraceID()
					spanID := span.Context().SpanIDHex()
					attrs = append(attrs,
						slog.String("trace_id", traceID),
						slog.String("span_id", spanID),
						slog.String("dd.trace_id", traceID),
						slog.String("dd.span_id", spanID),
					)
				}
				if reqID := RequestIDFromContext(r.Context()); reqID != "" {
					attrs = append(attrs, slog.String("request_id", reqID))
				}
				attrs = clientctx.FromRequest(r).AppendLogAttrs(attrs)
				logger.LogAttrs(r.Context(), levelForStatus(recorder.status), "http request", attrs...)
				if recovered != nil {
					panic(recovered)
				}
			}()
			next.ServeHTTP(recorder, r)
		})
	}
}

// breadcrumbHandler mirrors warn/error log records into the Sentry hub stored
// on the record's context. Info/debug records are dropped to keep the trail
// focused on the steps that preceded an incident.
type breadcrumbHandler struct {
	next slog.Handler
}

func (h breadcrumbHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.next.Enabled(ctx, level)
}

func (h breadcrumbHandler) Handle(ctx context.Context, record slog.Record) error {
	if record.Level >= slog.LevelWarn {
		if hub := sentry.GetHubFromContext(ctx); hub != nil {
			data := make(map[string]any, record.NumAttrs())
			record.Attrs(func(attr slog.Attr) bool {
				data[attr.Key] = slogValueToAny(attr.Value)
				return true
			})
			hub.AddBreadcrumb(&sentry.Breadcrumb{
				Type:     "default",
				Category: "log",
				Level:    slogLevelToSentry(record.Level),
				Message:  ScrubString(record.Message),
				Data:     scrubAnyMap(data),
			}, nil)
		}
	}
	return h.next.Handle(ctx, record)
}

func (h breadcrumbHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return breadcrumbHandler{next: h.next.WithAttrs(attrs)}
}

func (h breadcrumbHandler) WithGroup(name string) slog.Handler {
	return breadcrumbHandler{next: h.next.WithGroup(name)}
}

func levelForStatus(code int) slog.Level {
	switch {
	case code >= http.StatusInternalServerError:
		return slog.LevelError
	case code >= http.StatusBadRequest:
		return slog.LevelWarn
	default:
		return slog.LevelInfo
	}
}
