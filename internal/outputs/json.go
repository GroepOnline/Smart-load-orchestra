package outputs

import (
	"encoding/json"
	"strings"
	"unicode/utf8"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redact"
)

const (
	hexDigits     = "0123456789abcdef"
	swarLoBits    = 0x0101010101010101
	swarHiBits    = 0x8080808080808080
	swarCtrlAdd   = 0x6060606060606060
	swarQuoteMask = 0x2222222222222222
	swarAmpMask   = 0x2626262626262626
	swarLTMask    = 0x3c3c3c3c3c3c3c3c
	swarGTMask    = 0x3e3e3e3e3e3e3e3e
	swarSlashMask = 0x5c5c5c5c5c5c5c5c
)

type kvEntry struct {
	key string
	val string
}

func loadUint64LE(s string, i int) uint64 {
	return uint64(s[i]) |
		uint64(s[i+1])<<8 |
		uint64(s[i+2])<<16 |
		uint64(s[i+3])<<24 |
		uint64(s[i+4])<<32 |
		uint64(s[i+5])<<40 |
		uint64(s[i+6])<<48 |
		uint64(s[i+7])<<56
}

func swarHasByte(w, mask uint64) uint64 {
	x := w ^ mask
	return (x - swarLoBits) & ^x & swarHiBits
}

func swarNeedsJSONEscape(w uint64) bool {
	if w&swarHiBits != 0 {
		return true
	}
	if (w+swarCtrlAdd)&swarHiBits != swarHiBits {
		return true
	}
	return (swarHasByte(w, swarQuoteMask) |
		swarHasByte(w, swarAmpMask) |
		swarHasByte(w, swarLTMask) |
		swarHasByte(w, swarGTMask) |
		swarHasByte(w, swarSlashMask)) != 0
}

// EncodeSanitizedJSON sanitizes and marshals outputs into canonical JSON,
// returning "" for empty maps.
func EncodeSanitizedJSON(raw map[string]string) (string, error) {
	if len(raw) == 0 {
		return "", nil
	}
	var entries [MaxKeys]kvEntry
	n, outTotal, err := sanitizeToEntries(raw, entries[:])
	if err != nil {
		return "", err
	}
	sortKVEntries(entries[:n])

	var b strings.Builder
	b.Grow(2 + outTotal + n*6)
	b.WriteByte('{')
	for i := range n {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteByte('"')
		b.WriteString(entries[i].key)
		b.WriteString(`":"`)
		writeJSONEscapedString(&b, entries[i].val)
		b.WriteByte('"')
	}
	b.WriteByte('}')
	return b.String(), nil
}

func sanitizeToEntries(raw map[string]string, dst []kvEntry) (int, int, error) {
	patternRedactor := redact.DefaultPatternRedactor()
	if err := checkRawKeysForCredentials(raw, patternRedactor); err != nil {
		return 0, 0, err
	}
	if len(raw) > MaxKeys || len(raw) > len(dst) {
		return 0, 0, errOutputsExceedMaxKeys
	}
	n := 0
	rawTotal := 0
	outTotal := 0
	var outErr error
	for k, v := range raw {
		if err := ValidateKey(k); err != nil {
			return 0, 0, err
		}
		if err := validateOutputValue(k, v); err != nil {
			return 0, 0, err
		}
		rawTotal += len(k) + len(v)
		if rawTotal > MaxTotalBytes {
			return 0, 0, errOutputsExceedMaxTotal
		}
		finalVal, modified := redactOutputValue(k, v, patternRedactor)
		if modified && outErr == nil {
			if err := validateOutputValue(k, finalVal); err != nil {
				outErr = err
			}
		}
		dst[n] = kvEntry{key: k, val: finalVal}
		n++
		outTotal += len(k) + len(finalVal)
	}
	if outErr != nil {
		return 0, 0, outErr
	}
	if outTotal > MaxTotalBytes {
		return 0, 0, errOutputsExceedMaxTotal
	}
	return n, outTotal, nil
}

func sortKVEntries(entries []kvEntry) {
	for i := 1; i < len(entries); i++ {
		cur := entries[i]
		j := i - 1
		for j >= 0 && entries[j].key > cur.key {
			entries[j+1] = entries[j]
			j--
		}
		entries[j+1] = cur
	}
}

// writeJSONEscapedString writes s using encoding/json.Marshal's exact escaping
// rules (including HTML escaping of <, >, & and U+2028/U+2029). s is already
// verified to be valid UTF-8.
func writeJSONEscapedString(b *strings.Builder, s string) {
	start := 0
	for i := 0; i < len(s); {
		for i+8 <= len(s) && !swarNeedsJSONEscape(loadUint64LE(s, i)) {
			i += 8
		}
		if i >= len(s) {
			break
		}
		c := s[i]
		if c < utf8.RuneSelf {
			if !needsJSONEscape(c) {
				i++
				continue
			}
			if start < i {
				b.WriteString(s[start:i])
			}
			writeEscapedASCIIByte(b, c)
			i++
			start = i
			continue
		}
		if esc := jsonLineSeparatorEscape(s, i); esc != "" {
			if start < i {
				b.WriteString(s[start:i])
			}
			b.WriteString(esc)
			i += 3
			start = i
			continue
		}
		i++
	}
	if start < len(s) {
		b.WriteString(s[start:])
	}
}

func jsonLineSeparatorEscape(s string, i int) string {
	if s[i] == 0xe2 && i+2 < len(s) && s[i+1] == 0x80 {
		switch s[i+2] {
		case 0xa8:
			return `\u2028`
		case 0xa9:
			return `\u2029`
		}
	}
	return ""
}

func writeEscapedASCIIByte(b *strings.Builder, c byte) {
	switch c {
	case '\\', '"':
		b.WriteByte('\\')
		b.WriteByte(c)
	case '\b':
		b.WriteString(`\b`)
	case '\f':
		b.WriteString(`\f`)
	case '\n':
		b.WriteString(`\n`)
	case '\r':
		b.WriteString(`\r`)
	case '\t':
		b.WriteString(`\t`)
	default:
		b.WriteString(`\u00`)
		b.WriteByte(hexDigits[c>>4])
		b.WriteByte(hexDigits[c&0x0f])
	}
}

func needsJSONEscape(c byte) bool {
	return c < 0x20 || c == '"' || c == '\\' || c == '<' || c == '>' || c == '&'
}

// DecodeJSON decodes and validates a canonical outputs JSON object string.
func DecodeJSON(raw string) (map[string]string, error) {
	if raw == "" {
		return nil, nil
	}
	if decoded, ok := decodeJSONFast(raw); ok {
		return decoded, nil
	}
	return decodeJSONFallback(raw)
}

func decodeJSONFallback(raw string) (map[string]string, error) {
	var decoded map[string]string
	if err := json.Unmarshal([]byte(raw), &decoded); err != nil {
		return nil, err
	}
	if err := ValidateMap(decoded); err != nil {
		return nil, err
	}
	return decoded, nil
}

func skipJSONWhitespace(s string, i int) int {
	for i < len(s) {
		switch s[i] {
		case ' ', '\t', '\r', '\n':
			i++
		default:
			return i
		}
	}
	return i
}

// decodeJSONFast decodes canonical JSON objects directly from raw without
// reflection or a []byte(raw) copy. Any non-canonical input, escape sequence
// requiring \u decoding, duplicate key, bound violation, or syntax error
// returns ok=false so decodeJSONFallback handles it with 100% encoding/json
// error precedence and edge-case parity.
func decodeJSONFast(raw string) (map[string]string, bool) {
	if len(raw) > MaxTotalBytes*4 {
		return nil, false
	}
	i := skipJSONWhitespace(raw, 0)
	if i >= len(raw) || raw[i] != '{' {
		return nil, false
	}
	i = skipJSONWhitespace(raw, i+1)
	if i >= len(raw) {
		return nil, false
	}
	if raw[i] == '}' {
		if skipJSONWhitespace(raw, i+1) != len(raw) {
			return nil, false
		}
		return make(map[string]string), true
	}

	var entries [MaxKeys]kvEntry
	n, ok := parseFastJSONEntries(raw, i, entries[:])
	if !ok {
		return nil, false
	}
	return buildDecodedMap(entries[:n])
}

func parseFastJSONEntries(raw string, start int, dst []kvEntry) (int, bool) {
	var unescBuf []byte
	i := start
	count := 0
	total := 0
	for {
		if count >= len(dst) {
			return 0, false
		}
		key, nextIdx, ok := parseFastJSONKey(raw, i)
		if !ok {
			return 0, false
		}
		i = skipJSONWhitespace(raw, nextIdx)
		if i >= len(raw) || raw[i] != ':' {
			return 0, false
		}
		i = skipJSONWhitespace(raw, i+1)
		if i >= len(raw) || raw[i] != '"' {
			return 0, false
		}
		val, valNext, ok := parseFastJSONString(raw, i, &unescBuf)
		if !ok || len(val) > MaxValueBytes {
			return 0, false
		}
		total += len(key) + len(val)
		if total > MaxTotalBytes {
			return 0, false
		}
		dst[count] = kvEntry{key: key, val: val}
		count++

		i = skipJSONWhitespace(raw, valNext)
		if i >= len(raw) {
			return 0, false
		}
		if raw[i] == ',' {
			i = skipJSONWhitespace(raw, i+1)
			continue
		}
		if raw[i] == '}' && skipJSONWhitespace(raw, i+1) == len(raw) {
			return count, true
		}
		return 0, false
	}
}

func parseFastJSONKey(raw string, i int) (string, int, bool) {
	if i >= len(raw) || raw[i] != '"' {
		return "", 0, false
	}
	i++
	kStart := i
	for i < len(raw) && raw[i] != '"' {
		b := raw[i]
		if i == kStart {
			if charClassTable[b]&charKeyStart == 0 {
				return "", 0, false
			}
		} else if charClassTable[b]&charKeyBody == 0 {
			return "", 0, false
		}
		i++
	}
	if i >= len(raw) || i == kStart || i-kStart > MaxKeyBytes {
		return "", 0, false
	}
	return raw[kStart:i], i + 1, true
}

func buildDecodedMap(entries []kvEntry) (map[string]string, bool) {
	decoded := make(map[string]string, len(entries))
	for _, entry := range entries {
		if _, dup := decoded[entry.key]; dup {
			return nil, false
		}
		decoded[entry.key] = entry.val
	}
	return decoded, true
}

func isCleanFastJSONContent(s string) bool {
	i := 0
	for i+8 <= len(s) {
		w := loadUint64LE(s, i)
		if w&swarHiBits != 0 {
			return hasNoControlAndValidUTF8(s[i:])
		}
		if (w+swarCtrlAdd)&swarHiBits != swarHiBits {
			return false
		}
		i += 8
	}
	for ; i < len(s); i++ {
		b := s[i]
		if b < 0x20 {
			return false
		}
		if b >= utf8.RuneSelf {
			return hasNoControlAndValidUTF8(s[i:])
		}
	}
	return true
}

func hasNoControlAndValidUTF8(s string) bool {
	if !utf8.ValidString(s) {
		return false
	}
	for i := range len(s) {
		if s[i] < 0x20 {
			return false
		}
	}
	return true
}

func parseFastJSONString(raw string, quoteIdx int, unescBuf *[]byte) (string, int, bool) {
	start := quoteIdx + 1
	relQuote := strings.IndexByte(raw[start:], '"')
	if relQuote < 0 {
		return "", 0, false
	}
	candidate := raw[start : start+relQuote]
	if relEsc := strings.IndexByte(candidate, '\\'); relEsc >= 0 {
		if !isCleanFastJSONContent(candidate[:relEsc]) {
			return "", 0, false
		}
		return parseFastJSONStringEscaped(raw, start, start+relEsc, unescBuf)
	}
	if !isCleanFastJSONContent(candidate) {
		return "", 0, false
	}
	return candidate, start + relQuote + 1, true
}

func parseFastJSONStringEscaped(raw string, start, escIdx int, unescBuf *[]byte) (string, int, bool) {
	buf := (*unescBuf)[:0]
	buf = append(buf, raw[start:escIdx]...)
	i := escIdx
	hasNonASCII := false
	for i < len(raw) {
		b := raw[i]
		if b == '"' {
			if hasNonASCII && !utf8.Valid(buf) {
				return "", 0, false
			}
			*unescBuf = buf
			return string(buf), i + 1, true
		}
		if b < 0x20 {
			return "", 0, false
		}
		if b == '\\' {
			i++
			if i >= len(raw) {
				return "", 0, false
			}
			unesc, ok := decodeSimpleJSONEscape(raw[i])
			if !ok {
				return "", 0, false
			}
			buf = append(buf, unesc)
			i++
			continue
		}
		if b >= utf8.RuneSelf {
			hasNonASCII = true
		}
		buf = append(buf, b)
		i++
	}
	return "", 0, false
}

func decodeSimpleJSONEscape(c byte) (byte, bool) {
	switch c {
	case '"', '\\', '/':
		return c, true
	case 'b':
		return '\b', true
	case 'f':
		return '\f', true
	case 'n':
		return '\n', true
	case 'r':
		return '\r', true
	case 't':
		return '\t', true
	default:
		return 0, false
	}
}
