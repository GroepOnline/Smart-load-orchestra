package workflow

import (
	"path"
	"slices"
	"strings"
	"unicode/utf8"
)

type runeRange struct {
	lo rune
	hi rune
}

func tokenizeGlobSegment(seg string) ([]string, bool) {
	var atoms []string
	for i := 0; i < len(seg); {
		switch seg[i] {
		case '\\':
			if i+1 >= len(seg) {
				return nil, false
			}
			_, size := utf8.DecodeRuneInString(seg[i+1:])
			atoms = append(atoms, seg[i:i+1+size])
			i += 1 + size
		case '[':
			end := findGlobClassEnd(seg, i)
			if end < 0 {
				return nil, false
			}
			atoms = append(atoms, seg[i:end+1])
			i = end + 1
		default:
			_, size := utf8.DecodeRuneInString(seg[i:])
			atoms = append(atoms, seg[i:i+size])
			i += size
		}
	}
	return atoms, true
}

func findGlobClassEnd(seg string, start int) int {
	j := start + 1
	if j < len(seg) && seg[j] == '^' {
		j++
	}
	first := true
	for j < len(seg) {
		if seg[j] == '\\' {
			if j+1 >= len(seg) {
				return -1
			}
			_, size := utf8.DecodeRuneInString(seg[j+1:])
			j += 1 + size
			first = false
			continue
		}
		if seg[j] == ']' && !first {
			return j
		}
		_, size := utf8.DecodeRuneInString(seg[j:])
		j += size
		first = false
	}
	return -1
}

func intersectGlobAtoms(a, b string) (string, bool) {
	if a == "?" {
		if _, ok := parseGlobAtomRanges(b); !ok {
			return "", false
		}
		return b, true
	}
	if b == "?" {
		if _, ok := parseGlobAtomRanges(a); !ok {
			return "", false
		}
		return a, true
	}
	if a == b {
		if _, ok := parseGlobAtomRanges(a); !ok {
			return "", false
		}
		return a, true
	}
	ra, okA := parseGlobAtomRanges(a)
	rb, okB := parseGlobAtomRanges(b)
	if !okA || !okB {
		return "", false
	}
	inter := intersectRuneRanges(ra, rb)
	if len(inter) == 0 {
		return "", false
	}
	return formatRuneRanges(inter)
}

func parseGlobAtomRanges(atom string) ([]runeRange, bool) {
	if atom == "" {
		return nil, false
	}
	if atom == "?" {
		return []runeRange{{lo: 0, hi: '/' - 1}, {lo: '/' + 1, hi: utf8.MaxRune}}, true
	}
	if strings.HasPrefix(atom, "[") {
		return parseGlobClassRanges(atom)
	}
	s := strings.TrimPrefix(atom, `\`)
	r, size := utf8.DecodeRuneInString(s)
	if size == 0 || size != len(s) || r == '/' {
		return nil, false
	}
	return []runeRange{{lo: r, hi: r}}, true
}

func parseGlobClassRanges(atom string) ([]runeRange, bool) {
	if len(atom) < 3 || atom[0] != '[' || atom[len(atom)-1] != ']' {
		return nil, false
	}
	body := atom[1 : len(atom)-1]
	negated := false
	if strings.HasPrefix(body, "^") {
		negated = true
		body = body[1:]
	}
	if body == "" {
		return nil, false
	}
	var ranges []runeRange
	for len(body) > 0 {
		lo, rest, ok := nextGlobClassRune(body)
		if !ok {
			return nil, false
		}
		body = rest
		if strings.HasPrefix(body, "-") && len(body) > 1 {
			hi, after, ok := nextGlobClassRune(body[1:])
			if !ok || hi < lo {
				return nil, false
			}
			ranges = append(ranges, runeRange{lo: lo, hi: hi})
			body = after
		} else {
			ranges = append(ranges, runeRange{lo: lo, hi: lo})
		}
	}
	normalized := normalizeRuneRanges(ranges)
	if negated {
		normalized = complementRuneRanges(normalized)
	}
	normalized = excludeRuneFromRanges(normalized, '/')
	return normalized, len(normalized) > 0
}

func nextGlobClassRune(s string) (rune, string, bool) {
	if s == "" {
		return 0, "", false
	}
	if s[0] == '\\' {
		if len(s) < 2 {
			return 0, "", false
		}
		r, size := utf8.DecodeRuneInString(s[1:])
		if r == utf8.RuneError && size == 1 {
			return 0, "", false
		}
		return r, s[1+size:], true
	}
	r, size := utf8.DecodeRuneInString(s)
	if r == utf8.RuneError && size == 1 {
		return 0, "", false
	}
	return r, s[size:], true
}

func normalizeRuneRanges(in []runeRange) []runeRange {
	if len(in) == 0 {
		return nil
	}
	sorted := slices.Clone(in)
	slices.SortFunc(sorted, func(a, b runeRange) int {
		if a.lo != b.lo {
			if a.lo < b.lo {
				return -1
			}
			return 1
		}
		if a.hi < b.hi {
			return -1
		}
		if a.hi > b.hi {
			return 1
		}
		return 0
	})
	out := []runeRange{sorted[0]}
	for _, r := range sorted[1:] {
		last := &out[len(out)-1]
		if r.lo <= last.hi+1 {
			if r.hi > last.hi {
				last.hi = r.hi
			}
		} else {
			out = append(out, r)
		}
	}
	return out
}

func complementRuneRanges(in []runeRange) []runeRange {
	var out []runeRange
	cur := rune(0)
	for _, r := range in {
		if r.lo > cur {
			out = append(out, runeRange{lo: cur, hi: r.lo - 1})
		}
		if r.hi == utf8.MaxRune {
			return out
		}
		cur = r.hi + 1
	}
	if cur <= utf8.MaxRune {
		out = append(out, runeRange{lo: cur, hi: utf8.MaxRune})
	}
	return out
}

func excludeRuneFromRanges(in []runeRange, excl rune) []runeRange {
	out := make([]runeRange, 0, len(in))
	for _, r := range in {
		if excl < r.lo || excl > r.hi {
			out = append(out, r)
			continue
		}
		if r.lo < excl {
			out = append(out, runeRange{lo: r.lo, hi: excl - 1})
		}
		if excl < r.hi {
			out = append(out, runeRange{lo: excl + 1, hi: r.hi})
		}
	}
	return out
}

func intersectRuneRanges(a, b []runeRange) []runeRange {
	var out []runeRange
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		lo := max(a[i].lo, b[j].lo)
		hi := min(a[i].hi, b[j].hi)
		if lo <= hi {
			out = append(out, runeRange{lo: lo, hi: hi})
		}
		if a[i].hi < b[j].hi {
			i++
		} else {
			j++
		}
	}
	return out
}

func formatRuneRanges(ranges []runeRange) (string, bool) {
	if len(ranges) == 0 {
		return "", false
	}
	if isFullNonSlashRange(ranges) {
		return "?", true
	}
	if len(ranges) == 1 && ranges[0].lo == ranges[0].hi {
		return formatSingleGlobRune(ranges[0].lo)
	}
	if pos, ok := formatPositiveRuneClass(ranges, false); ok {
		return pos, true
	}
	comp := excludeRuneFromRanges(complementRuneRanges(ranges), '/')
	if len(comp) > 0 {
		return formatPositiveRuneClass(comp, true)
	}
	return "", false
}

func isFullNonSlashRange(ranges []runeRange) bool {
	return len(ranges) == 2 &&
		ranges[0].lo == 0 && ranges[0].hi == '/'-1 &&
		ranges[1].lo == '/'+1 && ranges[1].hi == utf8.MaxRune
}

func formatSingleGlobRune(r rune) (string, bool) {
	if !isSafeGlobPatternRune(r) {
		return "", false
	}
	switch r {
	case '*', '?', '[':
		return "[" + string(r) + "]", true
	case ']':
		return "", false
	default:
		return string(r), true
	}
}

func formatPositiveRuneClass(ranges []runeRange, negated bool) (string, bool) {
	var sb strings.Builder
	sb.WriteByte('[')
	if negated {
		sb.WriteByte('^')
	}
	for idx, r := range ranges {
		if !isSafeGlobPatternRune(r.lo) || !isSafeGlobPatternRune(r.hi) {
			return "", false
		}
		if r.lo == ']' || r.hi == ']' || r.lo == '-' || r.hi == '-' {
			return "", false
		}
		if idx == 0 && !negated && r.lo == '^' {
			return "", false
		}
		sb.WriteRune(r.lo)
		if r.hi > r.lo {
			sb.WriteByte('-')
			sb.WriteRune(r.hi)
		}
	}
	sb.WriteByte(']')
	out := sb.String()
	if _, err := path.Match(out, "x"); err != nil {
		return "", false
	}
	return out, true
}

func isSafeGlobPatternRune(r rune) bool {
	return r >= 0x20 && r != 0x7f && r != '\\' && r != '/'
}
