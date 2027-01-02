// Package clientctx parses and validates non-PII mobile/client metadata from X-Chef-Client-Context.
package clientctx

import (
	"context"
	"log/slog"
	"net/http"
	"regexp"
	"strings"
)

const (
	// HeaderName carries structured, non-PII mobile/client metadata
	// (display_mode, viewport_class, app_version) from browser and SDK callers.
	HeaderName = "X-Chef-Client-Context"

	maxHeaderBytes = 256
	maxPairs       = 8
)

// Context holds validated, non-PII client metadata extracted from
// X-Chef-Client-Context for Sentry tags and Datadog structured logs.
type Context struct {
	DisplayMode   string
	ViewportClass string
	ClientRelease string
}

// IsZero reports whether no validated client context attributes are present.
func (c Context) IsZero() bool {
	return c.DisplayMode == "" && c.ViewportClass == "" && c.ClientRelease == ""
}

type contextKey struct{}

var (
	allowedDisplayModes = map[string]struct{}{
		"browser":                 {},
		"standalone":              {},
		"minimal-ui":              {},
		"fullscreen":              {},
		"window-controls-overlay": {},
		"twa":                     {},
	}
	allowedViewportClasses = map[string]struct{}{
		"compact":  {},
		"medium":   {},
		"expanded": {},
		"mobile":   {},
		"tablet":   {},
		"desktop":  {},
	}
	clientReleaseRe = regexp.MustCompile(`^[A-Za-z0-9._+-]{1,48}$`)
)

// Parse parses and validates a bounded X-Chef-Client-Context header value of
// semicolon-delimited key=value pairs. Unknown keys, invalid enum values,
// control characters, and oversized headers are safely ignored.
func Parse(raw string) Context {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || len(trimmed) > maxHeaderBytes || !isValidHeaderValue(trimmed) {
		return Context{}
	}
	var out Context
	parts := strings.Split(trimmed, ";")
	if len(parts) > maxPairs {
		parts = parts[:maxPairs]
	}
	for _, part := range parts {
		key, val, ok := strings.Cut(part, "=")
		if !ok {
			continue
		}
		k := strings.ToLower(strings.TrimSpace(key))
		v := strings.TrimSpace(val)
		if v == "" {
			continue
		}
		applyField(&out, k, v)
	}
	return out
}

func isValidHeaderValue(v string) bool {
	for i := range len(v) {
		c := v[i]
		if c < 0x20 || c == 0x7f {
			return false
		}
	}
	return true
}

func applyField(out *Context, key, value string) {
	switch key {
	case "display_mode":
		norm := strings.ToLower(value)
		if _, ok := allowedDisplayModes[norm]; ok {
			out.DisplayMode = norm
		}
	case "viewport_class":
		norm := strings.ToLower(value)
		if _, ok := allowedViewportClasses[norm]; ok {
			out.ViewportClass = norm
		}
	case "app_version", "client_release":
		if clientReleaseRe.MatchString(value) {
			out.ClientRelease = value
		}
	}
}

// With attaches validated client metadata to ctx.
func With(ctx context.Context, cc Context) context.Context {
	if cc.IsZero() {
		return ctx
	}
	return context.WithValue(ctx, contextKey{}, cc)
}

// FromContext returns validated client metadata stored on ctx.
func FromContext(ctx context.Context) Context {
	if ctx == nil {
		return Context{}
	}
	cc, _ := ctx.Value(contextKey{}).(Context)
	return cc
}

// FromRequest returns validated client metadata from r.Context(),
// falling back to parsing X-Chef-Client-Context directly from r.Header.
func FromRequest(r *http.Request) Context {
	if r == nil {
		return Context{}
	}
	if cc := FromContext(r.Context()); !cc.IsZero() {
		return cc
	}
	return Parse(r.Header.Get(HeaderName))
}

// ForEachField invokes fn for each non-empty validated client metadata field.
func (c Context) ForEachField(fn func(key, value string)) {
	if c.DisplayMode != "" {
		fn("display_mode", c.DisplayMode)
	}
	if c.ViewportClass != "" {
		fn("viewport_class", c.ViewportClass)
	}
	if c.ClientRelease != "" {
		fn("client_release", c.ClientRelease)
	}
}

// AppendLogAttrs appends non-empty validated client metadata attributes to attrs.
func (c Context) AppendLogAttrs(attrs []slog.Attr) []slog.Attr {
	c.ForEachField(func(key, value string) {
		attrs = append(attrs, slog.String(key, value))
	})
	return attrs
}
