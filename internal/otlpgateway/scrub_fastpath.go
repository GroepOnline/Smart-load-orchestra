package otlpgateway

import (
	"strings"
	"unicode/utf8"
)

const (
	keyStackBufSize     = 64
	serviceStackBufSize = 64
	envStackBufSize     = 32
)

type scrubHints struct {
	nonASCII   bool
	hasAt      bool
	hasSpace   bool
	hasBearerB bool
	colonCount int
	eqCount    int
	dashCount  int
	dotCount   int
	digitCount int
}

// scanScrubHints computes conservative single-pass byte hints for ScrubText so
// clean strings bypass regex engines without any false negatives.
func scanScrubHints(s string) scrubHints {
	var h scrubHints
	for i := range len(s) {
		b := s[i]
		if b >= utf8.RuneSelf {
			h.nonASCII = true
			continue
		}
		switch b {
		case '@':
			h.hasAt = true
		case ':':
			h.colonCount++
		case '=':
			h.eqCount++
		case '-':
			h.dashCount++
		case '.':
			h.dotCount++
		case 'b', 'B':
			h.hasBearerB = true
		case ' ', '\t', '\n', '\r', '\f', '\v':
			h.hasSpace = true
		default:
			if b >= '0' && b <= '9' {
				h.digitCount++
			}
		}
	}
	return h
}

func (h scrubHints) mayNeedObservabilityScrub() bool {
	return h.nonASCII || h.colonCount > 0 || h.eqCount > 0 || (h.hasBearerB && h.hasSpace)
}

func (h scrubHints) mayNeedLanIdent(s string) bool {
	return len(s) >= 6 && (h.colonCount > 0 || h.eqCount > 0) && mayContainLanIdent(s)
}

func (h scrubHints) mayNeedMAC(s string) bool {
	return len(s) >= 17 && h.colonCount+h.dashCount >= 5
}

func (h scrubHints) mayNeedIPv4(s string) bool {
	return len(s) >= 7 && h.dotCount >= 3 && h.digitCount >= 4
}

func (h scrubHints) mayNeedEmail(s string) bool {
	return len(s) >= 6 && h.hasAt && h.dotCount >= 1
}

func toLowerASCIIByte(b byte) byte {
	if b >= 'A' && b <= 'Z' {
		return b + ('a' - 'A')
	}
	return b
}

func hasFoldPrefixASCII(s string, i int, lower string) bool {
	if i+len(lower) > len(s) {
		return false
	}
	for j := range len(lower) {
		if toLowerASCIIByte(s[i+j]) != lower[j] {
			return false
		}
	}
	return true
}

// mayContainLanIdent reports whether s could match lanIdentRe. Any non-ASCII
// byte conservatively returns true to preserve RE2 (?i) Unicode case-folding.
func mayContainLanIdent(s string) bool {
	for i := range len(s) {
		c := s[i]
		if c >= utf8.RuneSelf {
			return true
		}
		switch toLowerASCIIByte(c) {
		case 'h':
			if hasFoldPrefixASCII(s, i, "host") {
				return true
			}
		case 'r':
			if hasFoldPrefixASCII(s, i, "room") {
				return true
			}
		case 'p':
			if hasFoldPrefixASCII(s, i, "pod_id") {
				return true
			}
		}
	}
	return false
}

// containsSyntheticTag checks for ASCII case-insensitive syntheticTag ("1GR-2931")
// without allocating an uppercased copy of s.
func containsSyntheticTag(s string) bool {
	for len(s) >= len(syntheticTag) {
		idx := strings.IndexByte(s, '1')
		if idx < 0 || idx+len(syntheticTag) > len(s) {
			return false
		}
		if (s[idx+1]|0x20) == 'g' &&
			(s[idx+2]|0x20) == 'r' &&
			s[idx+3] == '-' &&
			s[idx+4] == '2' &&
			s[idx+5] == '9' &&
			s[idx+6] == '3' &&
			s[idx+7] == '1' {
			return true
		}
		s = s[idx+1:]
	}
	return false
}

func isASCIISpace(b byte) bool {
	return b == ' ' || b == '\t' || b == '\n' || b == '\r' || b == '\v' || b == '\f'
}

func trimSpaceFast(s string) string {
	start := 0
	for start < len(s) {
		b := s[start]
		if b >= utf8.RuneSelf {
			return strings.TrimSpace(s[start:])
		}
		if !isASCIISpace(b) {
			break
		}
		start++
	}
	end := len(s)
	for end > start {
		b := s[end-1]
		if b >= utf8.RuneSelf {
			return strings.TrimSpace(s[start:end])
		}
		if !isASCIISpace(b) {
			break
		}
		end--
	}
	return s[start:end]
}

func isKeyDelimiter(b byte) bool {
	return b == '_' || b == '-' || b == '.' || b == ' '
}

func normalizeASCIIKeyStack(key string, dst *[keyStackBufSize]byte) (int, bool) {
	if len(key) > keyStackBufSize {
		return 0, false
	}
	n := 0
	for i := range len(key) {
		b := key[i]
		if b >= utf8.RuneSelf {
			return 0, false
		}
		if isKeyDelimiter(b) {
			continue
		}
		if b >= 'A' && b <= 'Z' {
			b += 'a' - 'A'
		}
		dst[n] = b
		n++
	}
	return n, true
}

func lowerASCIIStack(s string, dst []byte) (int, bool) {
	if len(s) > len(dst) {
		return 0, false
	}
	for i := range len(s) {
		b := s[i]
		if b >= utf8.RuneSelf {
			return 0, false
		}
		if b >= 'A' && b <= 'Z' {
			b += 'a' - 'A'
		}
		dst[i] = b
	}
	return len(s), true
}

func toLowerFastASCII(s string) string {
	for i := range len(s) {
		b := s[i]
		if b >= utf8.RuneSelf || (b >= 'A' && b <= 'Z') {
			return strings.ToLower(s)
		}
	}
	return s
}
