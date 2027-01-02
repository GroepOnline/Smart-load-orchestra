package redact

import (
	"bytes"
	"strings"
)

const (
	wmTableSize = 1024
	wmTableMask = wmTableSize - 1
	wmMaxWindow = 255
)

var (
	pemBeginBytes  = []byte("-----BEGIN ")
	githubPatBytes = []byte("github_pat_")
	ghPrefixBytes  = []byte("gh")
	awsAKIABytes   = []byte("AKIA")
	awsASIABytes   = []byte("ASIA")
	vaultDotBytes  = []byte("s.")
	jwtPrefixBytes = []byte("eyJ")
	urlSchemeBytes = []byte("://")
)

// exactMatcher is an immutable compiled Wu-Manber multi-pattern prefilter for
// registered exact secrets. All patterns are sorted longest-first, then
// lexicographically, and guaranteed to have length >= minExactSecretLen (3).
type exactMatcher struct {
	patterns  []string
	maxLen    int
	minLen    int
	window    int
	shift     [wmTableSize]uint8
	bucketOff [wmTableSize]uint32
	bucketLen [wmTableSize]uint16
	bucketIdx []int
}

func wmHash2(b0, b1 byte) uint16 {
	return ((uint16(b0) << 4) ^ uint16(b1) ^ (uint16(b0) >> 4)) & wmTableMask
}

func newExactMatcher(patterns []string, maxLen int) *exactMatcher {
	if len(patterns) == 0 {
		return nil
	}
	copied := make([]string, len(patterns))
	copy(copied, patterns)

	minLen := len(copied[0])
	for _, p := range copied[1:] {
		if len(p) < minLen {
			minLen = len(p)
		}
	}
	window := min(minLen, wmMaxWindow)

	m := &exactMatcher{
		patterns: copied,
		maxLen:   maxLen,
		minLen:   minLen,
		window:   window,
	}
	if len(copied) == 1 {
		return m
	}

	defaultShift := uint8(window - 1)
	for i := range m.shift {
		m.shift[i] = defaultShift
	}

	var counts [wmTableSize]uint16
	for _, pat := range copied {
		for j := 1; j < window; j++ {
			d := uint8(window - 1 - j)
			h := wmHash2(pat[j-1], pat[j])
			if d < m.shift[h] {
				m.shift[h] = d
			}
		}
		hEnd := wmHash2(pat[window-2], pat[window-1])
		counts[hEnd]++
	}

	m.bucketIdx = make([]int, len(copied))
	var offset uint32
	for h := range wmTableSize {
		m.bucketOff[h] = offset
		offset += uint32(counts[h])
	}
	var cursor [wmTableSize]uint32
	copy(cursor[:], m.bucketOff[:])
	for idx, pat := range copied {
		hEnd := wmHash2(pat[window-2], pat[window-1])
		pos := cursor[hEnd]
		m.bucketIdx[pos] = idx
		cursor[hEnd] = pos + 1
		m.bucketLen[hEnd]++
	}
	return m
}

func (m *exactMatcher) hasAnyMatch(s string) bool {
	if m == nil || len(s) < m.minLen {
		return false
	}
	if len(m.patterns) == 1 {
		return strings.Contains(s, m.patterns[0])
	}
	w := m.window
	for i := w - 1; i < len(s); {
		h := wmHash2(s[i-1], s[i])
		if step := int(m.shift[h]); step > 0 {
			i += step
			continue
		}
		start := i - (w - 1)
		off := int(m.bucketOff[h])
		end := off + int(m.bucketLen[h])
		for _, idx := range m.bucketIdx[off:end] {
			pat := m.patterns[idx]
			if start+len(pat) <= len(s) && s[start:start+len(pat)] == pat {
				return true
			}
		}
		i++
	}
	return false
}

func (m *exactMatcher) hasAnyMatchBytes(p []byte) bool {
	if m == nil || len(p) < m.minLen {
		return false
	}
	if len(m.patterns) == 1 {
		return bytes.Contains(p, []byte(m.patterns[0]))
	}
	w := m.window
	for i := w - 1; i < len(p); {
		h := wmHash2(p[i-1], p[i])
		if step := int(m.shift[h]); step > 0 {
			i += step
			continue
		}
		start := i - (w - 1)
		off := int(m.bucketOff[h])
		end := off + int(m.bucketLen[h])
		for _, idx := range m.bucketIdx[off:end] {
			pat := m.patterns[idx]
			if start+len(pat) <= len(p) && string(p[start:start+len(pat)]) == pat {
				return true
			}
		}
		i++
	}
	return false
}

func (m *exactMatcher) scrub(s string) string {
	if !m.hasAnyMatch(s) {
		return s
	}
	out := s
	for _, pat := range m.patterns {
		if strings.Contains(out, pat) {
			out = strings.ReplaceAll(out, pat, RedactedValue)
		}
	}
	return out
}

func mayContainGitHubToken(s string) bool {
	return strings.IndexByte(s, '_') >= 0 && (strings.Contains(s, "gh") || strings.Contains(s, "github_pat_"))
}

func mayContainCommonTokenBytes(p []byte) bool {
	if bytes.Contains(p, pemBeginBytes) {
		return true
	}
	if bytes.IndexByte(p, '_') >= 0 && (bytes.Contains(p, ghPrefixBytes) || bytes.Contains(p, githubPatBytes)) {
		return true
	}
	if bytes.Contains(p, awsAKIABytes) || bytes.Contains(p, awsASIABytes) {
		return true
	}
	if bytes.Contains(p, vaultDotBytes) || bytes.Contains(p, jwtPrefixBytes) {
		return true
	}
	if bytes.IndexByte(p, '@') >= 0 && bytes.Contains(p, urlSchemeBytes) {
		return true
	}
	return mayContainBearerBytes(p)
}
