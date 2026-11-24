package observability

import (
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"
)

const redactedValue = "[REDACTED]"

// sensitiveFragments lists the normalized key fragments whose values must never
// reach log output. Keys are normalized to lowercase with '_', '-', '.' and
// spaces stripped before matching, so "api_key", "api-key" and "apiKey" all
// match "apikey".
var sensitiveFragments = []string{
	"token",
	"secret",
	"password",
	"authorization",
	"apikey",
	"dsn",
	"privatekey",
	"jwt",
	"cookie",
}

func normalizeKey(key string) string {
	return strings.NewReplacer("_", "", "-", "", ".", "", " ", "").
		Replace(strings.ToLower(key))
}

// IsSensitiveKey reports whether a structured-log key names a secret-shaped
// field. Matching is deliberately broad: an over-redacted field is harmless, a
// leaked secret is not.
func IsSensitiveKey(key string) bool {
	normalized := normalizeKey(key)
	for _, fragment := range sensitiveFragments {
		if strings.Contains(normalized, fragment) {
			return true
		}
	}
	return false
}

// ScrubAttr is a slog.HandlerOptions.ReplaceAttr hook that redacts the value of
// any attribute whose key looks secret-shaped. The slog JSON handler invokes it
// recursively for attributes inside groups; KindAny map and group values are
// walked here as well so nested structures are scrubbed too.
func ScrubAttr(_ []string, a slog.Attr) slog.Attr {
	if IsSensitiveKey(a.Key) {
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
	case slog.KindAny:
		if scrubbed, ok := scrubAny(v.Any()); ok {
			return slog.AnyValue(scrubbed)
		}
	}
	return v
}

func scrubAny(v any) (any, bool) {
	switch typed := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(typed))
		for k, val := range typed {
			switch {
			case IsSensitiveKey(k):
				out[k] = redactedValue
			default:
				if nested, ok := scrubAny(val); ok {
					out[k] = nested
				} else {
					out[k] = val
				}
			}
		}
		return out, true
	case map[string]string:
		out := make(map[string]string, len(typed))
		for k, val := range typed {
			if IsSensitiveKey(k) {
				out[k] = redactedValue
			} else {
				out[k] = val
			}
		}
		return out, true
	case []any:
		out := make([]any, len(typed))
		for i, val := range typed {
			if nested, ok := scrubAny(val); ok {
				out[i] = nested
			} else {
				out[i] = val
			}
		}
		return out, true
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
// hardcoded here.
func NewLogger(level slog.Level, w io.Writer) *slog.Logger {
	return slog.New(slog.NewJSONHandler(w, &slog.HandlerOptions{
		Level:       level,
		ReplaceAttr: ScrubAttr,
	}))
}

// LogRequests returns middleware that emits one scrubbed JSON log record per
// request with method, path, status, duration and trace_id (when present).
func LogRequests(logger *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			recorder := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
			next.ServeHTTP(recorder, r)
			attrs := []slog.Attr{
				slog.String("method", r.Method),
				slog.String("path", r.URL.Path),
				slog.Int("status", recorder.status),
				slog.Duration("duration", time.Since(start)),
			}
			if span := SpanFromContext(r.Context()); span != nil {
				attrs = append(attrs, slog.String("trace_id", span.TraceID()))
			}
			logger.LogAttrs(r.Context(), levelForStatus(recorder.status), "http request", attrs...)
		})
	}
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
