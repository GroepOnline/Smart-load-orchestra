// Package redact provides zero-dependency credential and secret scrubbing
// helpers shared across CLI, insight, and server observability packages.
package redact

import (
	"bytes"
	"regexp"
	"strings"
	"unicode/utf8"
)

// RedactedValue is the canonical placeholder substituted for scrubbed secrets.
const RedactedValue = "[REDACTED]"

const (
	keyStackBufSize = 64
	minSensitiveLen = 3
)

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

var sensitiveFragmentBytes = [][]byte{
	[]byte("token"),
	[]byte("secret"),
	[]byte("password"),
	[]byte("passphrase"),
	[]byte("authorization"),
	[]byte("bearer"),
	[]byte("credential"),
	[]byte("apikey"),
	[]byte("dsn"),
	[]byte("privatekey"),
	[]byte("jwt"),
	[]byte("cookie"),
}

var (
	urlCredPattern = regexp.MustCompile(`([a-zA-Z][a-zA-Z0-9+.-]*://)([^/\s@:]*:[^/\s@]+)@`)
	bearerPattern  = regexp.MustCompile(`(?i)\b(Bearer)(\s+)(\S+)`)
	kvSecretRe     = regexp.MustCompile(`(?i)\b([a-z0-9_.-]*(?:password|passwd|passphrase|secret|token|api[_-]?key|dsn|private[_-]?key|jwt|cookie|credential)[a-z0-9_.-]*)(\s*[:=]\s*)([^\s,&;'"}\]]+)`)
	jsonSecretRe   = regexp.MustCompile(`(?i)("(?:[a-z0-9_.-]*(?:password|passwd|passphrase|secret|token|api[_-]?key|dsn|private[_-]?key|jwt|cookie|credential)[a-z0-9_.-]*)"\s*:\s*")[^"]*(")`)
)

func isKeyDelimiter(b byte) bool {
	return b == '_' || b == '-' || b == '.' || b == ' '
}

// NormalizeKey lowercases a structured key and strips '_', '-', '.' and spaces
// so equivalent field names normalize identically.
func NormalizeKey(key string) string {
	needsChange := false
	for i := range len(key) {
		b := key[i]
		if b >= utf8.RuneSelf {
			return stripKeyDelimiters(strings.ToLower(key))
		}
		if (b >= 'A' && b <= 'Z') || isKeyDelimiter(b) {
			needsChange = true
		}
	}
	if !needsChange {
		return key
	}
	var stack [keyStackBufSize]byte
	var buf []byte
	if len(key) <= len(stack) {
		buf = stack[:0]
	} else {
		buf = make([]byte, 0, len(key))
	}
	for i := range len(key) {
		b := key[i]
		if isKeyDelimiter(b) {
			continue
		}
		if b >= 'A' && b <= 'Z' {
			b += 'a' - 'A'
		}
		buf = append(buf, b)
	}
	return string(buf)
}

func stripKeyDelimiters(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := range len(s) {
		if !isKeyDelimiter(s[i]) {
			b.WriteByte(s[i])
		}
	}
	return b.String()
}

// IsSensitiveKey reports whether a structured key names a secret-shaped field.
// Matching is deliberately broad: an over-redacted field is harmless, a leaked
// secret is not.
func IsSensitiveKey(key string) bool {
	if len(key) < minSensitiveLen {
		return false
	}
	if len(key) <= keyStackBufSize {
		var stack [keyStackBufSize]byte
		n := 0
		ascii := true
		for i := range len(key) {
			b := key[i]
			if b >= utf8.RuneSelf {
				ascii = false
				break
			}
			if isKeyDelimiter(b) {
				continue
			}
			if b >= 'A' && b <= 'Z' {
				b += 'a' - 'A'
			}
			stack[n] = b
			n++
		}
		if ascii {
			if n < minSensitiveLen {
				return false
			}
			norm := stack[:n]
			for _, fragment := range sensitiveFragmentBytes {
				if bytes.Contains(norm, fragment) {
					return true
				}
			}
			return false
		}
	}
	normalized := NormalizeKey(key)
	if len(normalized) < minSensitiveLen {
		return false
	}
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
	out := s
	if strings.IndexByte(out, '@') >= 0 && strings.Contains(out, "://") {
		out = urlCredPattern.ReplaceAllString(out, "${1}"+RedactedValue+"@")
	}
	if mayContainBearer(out) {
		out = bearerPattern.ReplaceAllString(out, "${1}${2}"+RedactedValue)
	}
	hasColon := strings.IndexByte(out, ':') >= 0
	hasKVDelim := hasColon || strings.IndexByte(out, '=') >= 0
	if hasKVDelim && mayContainSecretKeyword(out) {
		out = kvSecretRe.ReplaceAllString(out, "${1}${2}"+RedactedValue)
		if strings.IndexByte(out, '"') >= 0 && strings.IndexByte(out, ':') >= 0 {
			out = jsonSecretRe.ReplaceAllString(out, "${1}"+RedactedValue+"${2}")
		}
	}
	return out, out != s
}

func hasFoldPrefixASCII(s string, i int, lower string) bool {
	if i+len(lower) > len(s) {
		return false
	}
	for j := range len(lower) {
		if s[i+j]|0x20 != lower[j] {
			return false
		}
	}
	return true
}

func hasFoldPrefixASCIIBytes(b []byte, i int, lower string) bool {
	if i+len(lower) > len(b) {
		return false
	}
	for j := range len(lower) {
		if b[i+j]|0x20 != lower[j] {
			return false
		}
	}
	return true
}

// mayContainBearer reports whether s could match bearerPattern. Any non-ASCII
// byte conservatively returns true to preserve RE2 (?i) Unicode case-folding.
func mayContainBearer(s string) bool {
	for i := range len(s) {
		c := s[i]
		if c >= utf8.RuneSelf {
			return true
		}
		if c|0x20 == 'b' && hasFoldPrefixASCII(s, i, "bearer") {
			return true
		}
	}
	return false
}

func mayContainBearerBytes(b []byte) bool {
	for i := range len(b) {
		c := b[i]
		if c >= utf8.RuneSelf {
			return true
		}
		if c|0x20 == 'b' && hasFoldPrefixASCIIBytes(b, i, "bearer") {
			return true
		}
	}
	return false
}

// mayContainSecretKeyword reports whether s could match any keyword stem in
// kvSecretRe or jsonSecretRe. Any non-ASCII byte conservatively returns true
// to preserve RE2 (?i) Unicode case-folding.
func mayContainSecretKeyword(s string) bool {
	for i := range len(s) {
		c := s[i]
		if c >= utf8.RuneSelf {
			return true
		}
		if matchesSecretKeywordAt(s, i, c|0x20) {
			return true
		}
	}
	return false
}

func matchesSecretKeywordAt(s string, i int, lower byte) bool {
	switch lower {
	case 'p':
		return hasFoldPrefixASCII(s, i, "pass") || hasFoldPrefixASCII(s, i, "private")
	case 's':
		return hasFoldPrefixASCII(s, i, "secret")
	case 't':
		return hasFoldPrefixASCII(s, i, "token")
	case 'a':
		return hasFoldPrefixASCII(s, i, "api")
	case 'd':
		return hasFoldPrefixASCII(s, i, "dsn")
	case 'j':
		return hasFoldPrefixASCII(s, i, "jwt")
	case 'c':
		return hasFoldPrefixASCII(s, i, "cookie") || hasFoldPrefixASCII(s, i, "credential")
	default:
		return false
	}
}
