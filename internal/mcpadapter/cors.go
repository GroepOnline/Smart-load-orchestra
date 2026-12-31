package mcpadapter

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
	// DefaultCORSMaxAgeSeconds is the default Access-Control-Max-Age for /mcp preflights.
	DefaultCORSMaxAgeSeconds = 600

	corsAllowMethods  = "POST, OPTIONS"
	corsAllowHeaders  = "Accept, Authorization, Content-Type, DPoP, MCP-Protocol-Version, Mcp-Session-Id"
	corsExposeHeaders = "WWW-Authenticate, DPoP-Nonce, Mcp-Session-Id, Retry-After"
)

// CORSConfig configures fail-closed cross-origin browser access for /mcp.
// An empty AllowedOrigins list disables cross-origin browser access by default.
type CORSConfig struct {
	AllowedOrigins    []string `json:"allowed_origins"`
	MaxAgeSeconds     int      `json:"max_age_seconds"`
	AllowWildcardTest bool     `json:"-"`
}

type corsPolicy struct {
	allowed       map[string]struct{}
	allowWildcard bool
	maxAgeSeconds int
}

// NormalizeCORSOrigin validates and normalizes a single CORS origin entry.
// Only exact scheme://host[:port] http/https origins are accepted. Wildcard "*"
// is rejected unless allowWildcard is explicitly enabled for local testing.
func NormalizeCORSOrigin(raw string, allowWildcard bool) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", fmt.Errorf("mcpadapter: CORS origin must not be empty")
	}
	if trimmed == "*" {
		if !allowWildcard {
			return "", fmt.Errorf("mcpadapter: CORS wildcard origin %q is not allowed unless explicitly enabled for local testing", trimmed)
		}
		return "*", nil
	}
	if strings.ContainsAny(trimmed, " \t\r\n?#*") {
		return "", fmt.Errorf("mcpadapter: invalid CORS origin %q: must be exact scheme://host[:port]", raw)
	}
	parsed, err := url.Parse(trimmed)
	if err != nil {
		return "", fmt.Errorf("mcpadapter: invalid CORS origin %q: %w", raw, err)
	}
	if err := validateCORSOriginURL(raw, parsed); err != nil {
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

func validateCORSOriginURL(raw string, parsed *url.URL) error {
	scheme := strings.ToLower(parsed.Scheme)
	if scheme != "http" && scheme != "https" {
		return fmt.Errorf("mcpadapter: invalid CORS origin %q: scheme must be http or https", raw)
	}
	if parsed.User != nil {
		return fmt.Errorf("mcpadapter: invalid CORS origin %q: userinfo is not allowed", raw)
	}
	if parsed.Host == "" || parsed.Hostname() == "" || strings.HasSuffix(parsed.Host, ":") {
		return fmt.Errorf("mcpadapter: invalid CORS origin %q: host is required", raw)
	}
	if parsed.Path != "" || parsed.RawPath != "" || parsed.RawQuery != "" || parsed.Fragment != "" {
		return fmt.Errorf("mcpadapter: invalid CORS origin %q: must not include path, query, or fragment", raw)
	}
	if portStr := parsed.Port(); portStr != "" {
		port, portErr := strconv.Atoi(portStr)
		if portErr != nil || port < 1 || port > 65535 {
			return fmt.Errorf("mcpadapter: invalid CORS origin %q: port must be between 1 and 65535", raw)
		}
	}
	return nil
}

// ParseCORSAllowedOrigins parses and validates a comma-separated list of CORS origins.
func ParseCORSAllowedOrigins(raw string, allowWildcard bool) ([]string, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	parts := strings.Split(raw, ",")
	seen := make(map[string]struct{}, len(parts))
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		normalized, err := NormalizeCORSOrigin(part, allowWildcard)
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

// ValidateCORSConfig validates cfg without constructing a handler.
func ValidateCORSConfig(cfg CORSConfig) error {
	_, err := newCORSPolicy(cfg)
	return err
}

// ResolveCORSConfigFromEnv applies an optional comma-separated origin allowlist
// environment variable override on top of base and validates the result.
func ResolveCORSConfigFromEnv(base CORSConfig, envName string) (CORSConfig, error) {
	resolved := base
	if envName != "" {
		if raw := os.Getenv(envName); strings.TrimSpace(raw) != "" {
			origins, err := ParseCORSAllowedOrigins(raw, false)
			if err != nil {
				return CORSConfig{}, fmt.Errorf("invalid %s: %w", envName, err)
			}
			resolved.AllowedOrigins = origins
		}
	}
	if err := ValidateCORSConfig(resolved); err != nil {
		return CORSConfig{}, err
	}
	return resolved, nil
}

func newCORSPolicy(cfg CORSConfig) (corsPolicy, error) {
	if cfg.MaxAgeSeconds < 0 {
		return corsPolicy{}, fmt.Errorf("mcpadapter: CORS max_age_seconds must be >= 0")
	}
	maxAge := cfg.MaxAgeSeconds
	if maxAge == 0 {
		maxAge = DefaultCORSMaxAgeSeconds
	}
	allowed := make(map[string]struct{}, len(cfg.AllowedOrigins))
	allowWildcard := false
	for _, raw := range cfg.AllowedOrigins {
		normalized, err := NormalizeCORSOrigin(raw, cfg.AllowWildcardTest)
		if err != nil {
			return corsPolicy{}, err
		}
		if normalized == "*" {
			allowWildcard = true
			continue
		}
		allowed[normalized] = struct{}{}
	}
	return corsPolicy{
		allowed:       allowed,
		allowWildcard: allowWildcard,
		maxAgeSeconds: maxAge,
	}, nil
}

func (p corsPolicy) matchOrigin(r *http.Request) (string, bool) {
	origins := r.Header.Values("Origin")
	if len(origins) != 1 {
		return "", false
	}
	normalized, err := NormalizeCORSOrigin(origins[0], false)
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

func (p corsPolicy) applyResponseHeaders(w http.ResponseWriter, r *http.Request) {
	matched, ok := p.matchOrigin(r)
	if !ok {
		return
	}
	headers := w.Header()
	headers.Set("Access-Control-Allow-Origin", matched)
	appendVary(headers, "Origin")
	headers.Set("Access-Control-Expose-Headers", corsExposeHeaders)
}

func (p corsPolicy) handlePreflight(w http.ResponseWriter, r *http.Request) {
	headers := w.Header()
	matched, ok := p.matchOrigin(r)
	if !ok {
		appendVary(headers, "Origin")
		problem.WriteForRequest(w, r, problem.Problem{
			Status: http.StatusForbidden,
			Title:  http.StatusText(http.StatusForbidden),
			Detail: "origin is not allowed for /mcp",
			Code:   "cors_origin_forbidden",
		})
		return
	}
	headers.Set("Access-Control-Allow-Origin", matched)
	appendVary(headers, "Origin", "Access-Control-Request-Method", "Access-Control-Request-Headers")
	headers.Set("Access-Control-Allow-Methods", corsAllowMethods)
	headers.Set("Access-Control-Allow-Headers", corsAllowHeaders)
	headers.Set("Access-Control-Max-Age", strconv.Itoa(p.maxAgeSeconds))
	headers.Set("Allow", corsAllowMethods)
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
