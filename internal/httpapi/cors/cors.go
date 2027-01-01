// Package cors implements fail-closed cross-origin browser CORS middleware for
// Orchestra control and telemetry API planes.
package cors

import (
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/problem"
)

const (
	// EnvAllowedOrigins configures comma-separated exact scheme://host[:port]
	// browser origins allowed to call /v1/control/* and /v1/telemetry/*.
	EnvAllowedOrigins = "CHEF_API_CORS_ALLOWED_ORIGINS"

	// DefaultMaxAgeSeconds is the default Access-Control-Max-Age for API preflights.
	DefaultMaxAgeSeconds = 600

	// AllowMethods lists the HTTP methods permitted for browser API CORS requests.
	AllowMethods = "GET, POST, PUT, PATCH, DELETE, OPTIONS"
	// AllowHeaders lists the request headers permitted for browser API CORS requests.
	AllowHeaders = "Accept, Authorization, Content-Type, DPoP, Idempotency-Key, If-Match, If-None-Match"
	// ExposeHeaders lists the response headers exposed to browser API callers.
	ExposeHeaders = "WWW-Authenticate, DPoP-Nonce, ETag, Retry-After"
)

// Config configures fail-closed cross-origin browser access for API planes.
// An empty AllowedOrigins list disables cross-origin browser access by default.
type Config struct {
	AllowedOrigins    []string `json:"allowed_origins"`
	MaxAgeSeconds     int      `json:"max_age_seconds"`
	AllowWildcardTest bool     `json:"-"`
}

type policy struct {
	allowed       map[string]struct{}
	allowWildcard bool
	maxAgeSeconds int
}

// NormalizeOrigin validates and normalizes a single CORS origin entry.
// Only exact scheme://host[:port] http/https origins are accepted. Wildcard "*"
// is rejected unless allowWildcard is explicitly enabled for local testing.
func NormalizeOrigin(raw string, allowWildcard bool) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", fmt.Errorf("cors: origin must not be empty")
	}
	if trimmed == "*" {
		if !allowWildcard {
			return "", fmt.Errorf("cors: wildcard origin %q is not allowed unless explicitly enabled for local testing", trimmed)
		}
		return "*", nil
	}
	if strings.ContainsAny(trimmed, " \t\r\n?#*") {
		return "", fmt.Errorf("cors: invalid origin %q: must be exact scheme://host[:port]", raw)
	}
	parsed, err := url.Parse(trimmed)
	if err != nil {
		return "", fmt.Errorf("cors: invalid origin %q: %w", raw, err)
	}
	if err := validateOriginURL(raw, parsed); err != nil {
		return "", err
	}
	scheme := strings.ToLower(parsed.Scheme)
	host := strings.ToLower(parsed.Host)
	port := parsed.Port()
	if (scheme == "http" && port == "80") || (scheme == "https" && port == "443") {
		host = strings.TrimSuffix(host, ":"+port)
	}
	return scheme + "://" + host, nil
}

func validateOriginURL(raw string, parsed *url.URL) error {
	scheme := strings.ToLower(parsed.Scheme)
	if scheme != "http" && scheme != "https" {
		return fmt.Errorf("cors: invalid origin %q: scheme must be http or https", raw)
	}
	if parsed.User != nil {
		return fmt.Errorf("cors: invalid origin %q: userinfo is not allowed", raw)
	}
	if parsed.Host == "" || parsed.Hostname() == "" || strings.HasSuffix(parsed.Host, ":") {
		return fmt.Errorf("cors: invalid origin %q: host is required", raw)
	}
	if parsed.Path != "" || parsed.RawPath != "" || parsed.RawQuery != "" || parsed.Fragment != "" {
		return fmt.Errorf("cors: invalid origin %q: must not include path, query, or fragment", raw)
	}
	if portStr := parsed.Port(); portStr != "" {
		port, portErr := strconv.Atoi(portStr)
		if portErr != nil || port < 1 || port > 65535 {
			return fmt.Errorf("cors: invalid origin %q: port must be between 1 and 65535", raw)
		}
	}
	return nil
}

// ParseAllowedOrigins parses and validates a comma-separated list of CORS origins.
func ParseAllowedOrigins(raw string, allowWildcard bool) ([]string, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	parts := strings.Split(raw, ",")
	seen := make(map[string]struct{}, len(parts))
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		normalized, err := NormalizeOrigin(part, allowWildcard)
		if err != nil {
			return nil, err
		}
		if _, dup := seen[normalized]; dup {
			continue
		}
		seen[normalized] = struct{}{}
		out = append(out, normalized)
	}
	return out, nil
}

// ValidateConfig validates cfg without constructing a middleware handler.
func ValidateConfig(cfg Config) error {
	_, err := newPolicy(cfg)
	return err
}

// ResolveConfigFromEnv applies an optional comma-separated origin allowlist
// environment variable override on top of base and validates the result.
func ResolveConfigFromEnv(base Config, envName string) (Config, error) {
	resolved := base
	if envName != "" {
		if raw := os.Getenv(envName); strings.TrimSpace(raw) != "" {
			origins, err := ParseAllowedOrigins(raw, false)
			if err != nil {
				return Config{}, fmt.Errorf("invalid %s: %w", envName, err)
			}
			resolved.AllowedOrigins = origins
		}
	}
	if err := ValidateConfig(resolved); err != nil {
		return Config{}, err
	}
	return resolved, nil
}

// NewMiddleware builds a fail-closed HTTP middleware for control and telemetry
// API handlers. Preflight OPTIONS requests fail closed with HTTP 403
// cors_origin_forbidden when the allowlist is empty or does not match Origin.
func NewMiddleware(cfg Config) (func(http.Handler) http.Handler, error) {
	p, err := newPolicy(cfg)
	if err != nil {
		return nil, err
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodOptions {
				p.handlePreflight(w, r)
				return
			}
			p.applyResponseHeaders(w, r)
			next.ServeHTTP(w, r)
		})
	}, nil
}

func newPolicy(cfg Config) (policy, error) {
	if cfg.MaxAgeSeconds < 0 {
		return policy{}, fmt.Errorf("cors: max_age_seconds must be >= 0")
	}
	maxAge := cfg.MaxAgeSeconds
	if maxAge == 0 {
		maxAge = DefaultMaxAgeSeconds
	}
	allowed := make(map[string]struct{}, len(cfg.AllowedOrigins))
	allowWildcard := false
	for _, raw := range cfg.AllowedOrigins {
		normalized, err := NormalizeOrigin(raw, cfg.AllowWildcardTest)
		if err != nil {
			return policy{}, err
		}
		if normalized == "*" {
			allowWildcard = true
			continue
		}
		allowed[normalized] = struct{}{}
	}
	return policy{
		allowed:       allowed,
		allowWildcard: allowWildcard,
		maxAgeSeconds: maxAge,
	}, nil
}

func (p policy) matchOrigin(r *http.Request) (string, bool) {
	origins := r.Header.Values("Origin")
	if len(origins) != 1 {
		return "", false
	}
	normalized, err := NormalizeOrigin(origins[0], false)
	if err != nil {
		return "", false
	}
	if p.allowWildcard {
		return "*", true
	}
	if _, ok := p.allowed[normalized]; ok {
		return normalized, true
	}
	return "", false
}

func (p policy) applyResponseHeaders(w http.ResponseWriter, r *http.Request) {
	matched, ok := p.matchOrigin(r)
	if !ok {
		return
	}
	headers := w.Header()
	headers.Set("Access-Control-Allow-Origin", matched)
	appendVary(headers, "Origin")
	headers.Set("Access-Control-Expose-Headers", ExposeHeaders)
}

func (p policy) handlePreflight(w http.ResponseWriter, r *http.Request) {
	headers := w.Header()
	matched, ok := p.matchOrigin(r)
	if !ok {
		appendVary(headers, "Origin")
		problem.WriteForRequest(w, r, problem.Problem{
			Status: http.StatusForbidden,
			Title:  http.StatusText(http.StatusForbidden),
			Detail: "origin is not allowed for API request",
			Code:   "cors_origin_forbidden",
		})
		return
	}
	headers.Set("Access-Control-Allow-Origin", matched)
	appendVary(headers, "Origin", "Access-Control-Request-Method", "Access-Control-Request-Headers")
	headers.Set("Access-Control-Allow-Methods", AllowMethods)
	headers.Set("Access-Control-Allow-Headers", AllowHeaders)
	headers.Set("Access-Control-Max-Age", strconv.Itoa(p.maxAgeSeconds))
	headers.Set("Allow", AllowMethods)
	w.WriteHeader(http.StatusNoContent)
}

func appendVary(headers http.Header, tokens ...string) {
	existing := headers.Values("Vary")
	seen := make(map[string]struct{}, len(existing)+len(tokens))
	merged := make([]string, 0, len(existing)+len(tokens))
	addTokens := func(raw string) {
		for part := range strings.SplitSeq(raw, ",") {
			token := strings.TrimSpace(part)
			if token == "" {
				continue
			}
			key := strings.ToLower(token)
			if _, dup := seen[key]; dup {
				continue
			}
			seen[key] = struct{}{}
			merged = append(merged, token)
		}
	}
	for _, val := range existing {
		addTokens(val)
	}
	for _, token := range tokens {
		addTokens(token)
	}
	if len(merged) > 0 {
		headers.Set("Vary", strings.Join(merged, ", "))
	}
}
