// Package redact provides zero-dependency credential and secret scrubbing
// helpers shared across CLI, insight, and server observability packages.
package redact

import (
	"regexp"
	"strings"
)

// RedactedValue is the canonical placeholder substituted for scrubbed secrets.
const RedactedValue = "[REDACTED]"

// sensitiveFragments lists the normalized key fragments whose values must never
// reach log or insight output. Keys are normalized to lowercase with '_', '-',
// '.' and spaces stripped before matching, so "api_key", "api-key" and "apiKey"
// all match "apikey".
var sensitiveFragments = []string{
	"token",
	"secret",
	"password",
	"passphrase",
	"authorization",
	"bearer",
	"credential",
	"apikey",
	"dsn",
	"privatekey",
	"jwt",
	"cookie",
}

var (
	urlCredPattern = regexp.MustCompile(`([a-zA-Z][a-zA-Z0-9+.-]*://)([^/\s@:]*:[^/\s@]+)@`)
	bearerPattern  = regexp.MustCompile(`(?i)\b(Bearer)(\s+)(\S+)`)
	kvSecretRe     = regexp.MustCompile(`(?i)\b([a-z0-9_.-]*(?:password|passwd|passphrase|secret|token|api[_-]?key|dsn|private[_-]?key|jwt|cookie|credential)[a-z0-9_.-]*)(\s*[:=]\s*)([^\s,&;'"}\]]+)`)
	jsonSecretRe   = regexp.MustCompile(`(?i)("(?:[a-z0-9_.-]*(?:password|passwd|passphrase|secret|token|api[_-]?key|dsn|private[_-]?key|jwt|cookie|credential)[a-z0-9_.-]*)"\s*:\s*")[^"]*(")`)
)

// NormalizeKey lowercases a structured key and strips '_', '-', '.' and spaces
// so equivalent field names normalize identically.
func NormalizeKey(key string) string {
	return strings.NewReplacer("_", "", "-", "", ".", "", " ", "").
		Replace(strings.ToLower(key))
}

// IsSensitiveKey reports whether a structured key names a secret-shaped field.
// Matching is deliberately broad: an over-redacted field is harmless, a leaked
// secret is not.
func IsSensitiveKey(key string) bool {
	normalized := NormalizeKey(key)
	for _, fragment := range sensitiveFragments {
		if strings.Contains(normalized, fragment) {
			return true
		}
	}
	return false
}

// ScrubString redacts inline credentials (URL userinfo, Bearer tokens, and
// secret-shaped key=value pairs) from a free-form string without altering
// non-sensitive text.
func ScrubString(s string) string {
	scrubbed, _ := ScrubStringValue(s)
	return scrubbed
}

// ScrubStringValue behaves like ScrubString and also reports whether the input
// string was modified.
func ScrubStringValue(s string) (string, bool) {
	if s == "" {
		return s, false
	}
	out := urlCredPattern.ReplaceAllString(s, "${1}"+RedactedValue+"@")
	out = bearerPattern.ReplaceAllString(out, "${1}${2}"+RedactedValue)
	out = kvSecretRe.ReplaceAllString(out, "${1}${2}"+RedactedValue)
	out = jsonSecretRe.ReplaceAllString(out, "${1}"+RedactedValue+"${2}")
	return out, out != s
}
