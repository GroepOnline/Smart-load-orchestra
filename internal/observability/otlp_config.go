package observability

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
)

// forbiddenOTLPHeaders lists transport-level HTTP headers that callers must not
// override via OTEL_EXPORTER_OTLP_HEADERS.
var forbiddenOTLPHeaders = map[string]struct{}{
	"content-length":    {},
	"host":              {},
	"transfer-encoding": {},
}

// ParseOTLPHeaders parses an OTEL_EXPORTER_OTLP_HEADERS value (comma-separated
// key=value pairs with percent-encoded values) into a validated header map.
// Empty and trailing comma-separated segments are ignored. Malformed pairs,
// invalid HTTP header names, invalid percent-encoding, forbidden hop-by-hop
// headers, and CRLF or control characters are rejected.
func ParseOTLPHeaders(raw string) (map[string]string, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	parsed := make(map[string]string)
	for segment := range strings.SplitSeq(raw, ",") {
		trimmed := strings.Trim(segment, " \t")
		if trimmed == "" {
			continue
		}
		k, v, err := parseOTLPHeaderPair(trimmed)
		if err != nil {
			return nil, err
		}
		parsed[k] = v
	}
	if len(parsed) == 0 {
		return nil, nil
	}
	return parsed, nil
}

func parseOTLPHeaderPair(pair string) (string, string, error) {
	rawKey, rawVal, ok := strings.Cut(pair, "=")
	if !ok {
		return "", "", fmt.Errorf("observability: malformed OTLP header entry (missing '=')")
	}
	key := strings.Trim(rawKey, " \t")
	if err := validateHeaderName(key); err != nil {
		return "", "", err
	}
	rawVal = strings.Trim(rawVal, " \t")
	if !isValidHeaderValue(rawVal) {
		return "", "", fmt.Errorf("observability: invalid value for OTLP header %q", key)
	}
	// Percent-decode per RFC 3986 (PathUnescape preserves literal '+' in tokens).
	val, err := url.PathUnescape(rawVal)
	if err != nil {
		return "", "", fmt.Errorf("observability: invalid percent-encoding for OTLP header %q", key)
	}
	val = strings.Trim(val, " \t")
	if !isValidHeaderValue(val) {
		return "", "", fmt.Errorf("observability: invalid decoded value for OTLP header %q", key)
	}
	return key, val, nil
}

func mergeAndValidateHeaders(raw string, explicit map[string]string) (map[string]string, error) {
	parsed, err := ParseOTLPHeaders(raw)
	if err != nil {
		return nil, err
	}
	if len(explicit) == 0 {
		return parsed, nil
	}
	merged := make(map[string]string, len(parsed)+len(explicit))
	maps.Copy(merged, parsed)
	for k, v := range explicit {
		key := strings.Trim(k, " \t")
		if err := validateHeaderName(key); err != nil {
			return nil, err
		}
		val := strings.Trim(v, " \t")
		if !isValidHeaderValue(val) {
			return nil, fmt.Errorf("observability: invalid value for OTLP header %q", key)
		}
		merged[key] = val
	}
	return merged, nil
}

func validateHeaderName(key string) error {
	if key == "" {
		return fmt.Errorf("observability: empty OTLP header name")
	}
	for i := range len(key) {
		if !isHeaderTokenChar(key[i]) {
			return fmt.Errorf("observability: invalid OTLP header name %q", key)
		}
	}
	if _, banned := forbiddenOTLPHeaders[strings.ToLower(key)]; banned {
		return fmt.Errorf("observability: forbidden OTLP header %q", key)
	}
	return nil
}

// isHeaderTokenChar matches RFC 9110 tchar bytes allowed in HTTP field names.
func isHeaderTokenChar(b byte) bool {
	if (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') {
		return true
	}
	switch b {
	case '!', '#', '$', '%', '&', '\'', '*', '+', '-', '.', '^', '_', '`', '|', '~':
		return true
	default:
		return false
	}
}

// isValidHeaderValue ensures a non-empty printable ASCII header value with no
// CR, LF, NUL, or other control characters (horizontal tab is permitted).
func isValidHeaderValue(val string) bool {
	if val == "" {
		return false
	}
	for i := range len(val) {
		b := val[i]
		if b == '\t' {
			continue
		}
		if b < 0x20 || b > 0x7e {
			return false
		}
	}
	return true
}

// ResolveOTLPEndpoint resolves an OTLP/HTTP signal URL. When specificEndpoint
// (e.g. OTEL_EXPORTER_OTLP_TRACES_ENDPOINT or OTEL_EXPORTER_OTLP_LOGS_ENDPOINT)
// is provided, its path is preserved verbatim. Otherwise defaultPath (e.g.
// "/v1/traces" or "/v1/logs") is appended to baseEndpoint.
func ResolveOTLPEndpoint(specificEndpoint, baseEndpoint, defaultPath string) (string, error) {
	specific := strings.TrimSpace(specificEndpoint)
	if specific != "" {
		if _, err := validateHTTPURL(specific); err != nil {
			return "", fmt.Errorf("observability: invalid OTLP endpoint %q", specificEndpoint)
		}
		return specific, nil
	}
	base := strings.TrimSpace(baseEndpoint)
	if _, err := validateHTTPURL(base); err != nil {
		return "", fmt.Errorf("observability: invalid OTLP endpoint %q", baseEndpoint)
	}
	return strings.TrimRight(base, "/") + defaultPath, nil
}

func validateHTTPURL(raw string) (*url.URL, error) {
	if raw == "" || strings.ContainsAny(raw, " \t\r\n") {
		return nil, fmt.Errorf("invalid URL")
	}
	parsed, err := url.Parse(raw)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" || parsed.Hostname() == "" {
		return nil, fmt.Errorf("invalid URL")
	}
	return parsed, nil
}

func applyHeaders(req *http.Request, headers map[string]string) {
	if len(headers) == 0 {
		return
	}
	keys := make([]string, 0, len(headers))
	for k := range headers {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		req.Header.Set(k, headers[k])
	}
}

func postJSON(parent context.Context, timeout time.Duration, client Doer, endpoint string, headers map[string]string, payload []byte) (int, error) {
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return 0, err
	}
	applyHeaders(req, headers)
	req.Header.Set("Content-Type", "application/json")
	res, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, maxExportResponseBytes))
	_ = res.Body.Close()
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return res.StatusCode, fmt.Errorf("collector returned HTTP %d", res.StatusCode)
	}
	return res.StatusCode, nil
}

func scrubHeaderValues(msg string, headers map[string]string) string {
	scrubbed := ScrubString(msg)
	if len(headers) == 0 || scrubbed == "" {
		return scrubbed
	}
	for _, val := range headers {
		if val != "" && strings.Contains(scrubbed, val) {
			scrubbed = strings.ReplaceAll(scrubbed, val, redactedValue)
		}
	}
	return scrubbed
}
