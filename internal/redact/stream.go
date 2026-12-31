package redact

import (
	"bytes"
	"cmp"
	"encoding/base64"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"sync"
)

const (
	defaultPatternOverlap = 128
	minExactSecretLen     = 3
)

var (
	githubTokenRe  = regexp.MustCompile(`\b(?:gh[pousr]_[A-Za-z0-9_]{20,}|github_pat_[A-Za-z0-9_]{20,})\b`)
	awsAccessKeyRe = regexp.MustCompile(`\b(?:AKIA|ASIA)[0-9A-Z]{16}\b`)
	vaultTokenRe   = regexp.MustCompile(`\b(?:hvs\.[A-Za-z0-9_-]{20,}|s\.[A-Za-z0-9]{20,})\b`)
	jwtTokenRe     = regexp.MustCompile(`\beyJ[A-Za-z0-9_-]{10,}\.eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\b`)
	pemBlockRe     = regexp.MustCompile(`-----BEGIN [A-Z0-9 ]*` + `PRIVATE KEY-----[\s\S]*?-----END [A-Z0-9 ]*` + `PRIVATE KEY-----`)
	pemHeaderRe    = regexp.MustCompile(`-----BEGIN [A-Z0-9 ]*` + `PRIVATE KEY-----`)
)

// LogRedactor scrubs exact injected secret values (raw, base64, and URL-encoded)
// as well as common credential and token patterns from log text. It is safe for
// concurrent use.
type LogRedactor struct {
	mu            sync.RWMutex
	exactPatterns []string
	maxExactLen   int
}

var defaultPatternRedactor = NewLogRedactor(nil)

// DefaultPatternRedactor returns a shared LogRedactor that scrubs common token
// and credential patterns without per-attempt exact secrets.
func DefaultPatternRedactor() *LogRedactor {
	return defaultPatternRedactor
}

// NewLogRedactor builds a LogRedactor initialized with exact secret values.
// Callers may add additional secrets later via AddSecrets before execution.
func NewLogRedactor(secrets [][]byte) *LogRedactor {
	r := &LogRedactor{}
	r.AddSecrets(secrets...)
	return r
}

// AddSecrets registers exact secret values (and their base64 and URL-encoded
// representations) for redaction. Short values below minExactSecretLen bytes
// are ignored to avoid corrupting unrelated log text.
func (r *LogRedactor) AddSecrets(secrets ...[]byte) {
	if r == nil || len(secrets) == 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	seen := make(map[string]struct{}, len(r.exactPatterns)+len(secrets)*6)
	for _, existing := range r.exactPatterns {
		seen[existing] = struct{}{}
	}
	for _, raw := range secrets {
		if len(raw) < minExactSecretLen {
			continue
		}
		for _, variant := range expandSecretVariants(string(raw)) {
			if len(variant) < minExactSecretLen {
				continue
			}
			if _, ok := seen[variant]; ok {
				continue
			}
			seen[variant] = struct{}{}
			r.exactPatterns = append(r.exactPatterns, variant)
			if len(variant) > r.maxExactLen {
				r.maxExactLen = len(variant)
			}
		}
	}
	slices.SortFunc(r.exactPatterns, func(a, b string) int {
		if len(a) != len(b) {
			return cmp.Compare(len(b), len(a))
		}
		return cmp.Compare(a, b)
	})
}

func expandSecretVariants(secret string) []string {
	raw := []byte(secret)
	return []string{
		secret,
		base64.StdEncoding.EncodeToString(raw),
		base64.RawStdEncoding.EncodeToString(raw),
		base64.URLEncoding.EncodeToString(raw),
		base64.RawURLEncoding.EncodeToString(raw),
		url.QueryEscape(secret),
		url.PathEscape(secret),
	}
}

// MaxPatternLen returns the longest exact pattern length registered on r.
func (r *LogRedactor) MaxPatternLen() int {
	if r == nil {
		return 0
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.maxExactLen
}

// Scrub scrubs exact registered secrets and common token patterns from s.
func (r *LogRedactor) Scrub(s string) string {
	if s == "" {
		return s
	}
	out := s
	if r != nil {
		r.mu.RLock()
		patterns := r.exactPatterns
		r.mu.RUnlock()
		for _, pat := range patterns {
			if strings.Contains(out, pat) {
				out = strings.ReplaceAll(out, pat, RedactedValue)
			}
		}
	}
	out = scrubCommonTokens(out)
	return out
}

// ScrubBytes scrubs exact registered secrets and common token patterns from p.
func (r *LogRedactor) ScrubBytes(p []byte) []byte {
	if len(p) == 0 {
		return p
	}
	return []byte(r.Scrub(string(p)))
}

func scrubCommonTokens(s string) string {
	out := pemBlockRe.ReplaceAllString(s, RedactedValue)
	out = pemHeaderRe.ReplaceAllString(out, RedactedValue)
	out = githubTokenRe.ReplaceAllString(out, RedactedValue)
	out = awsAccessKeyRe.ReplaceAllString(out, RedactedValue)
	out = vaultTokenRe.ReplaceAllString(out, RedactedValue)
	out = jwtTokenRe.ReplaceAllString(out, RedactedValue)
	out = urlCredPattern.ReplaceAllString(out, "${1}"+RedactedValue+"@")
	out = bearerPattern.ReplaceAllString(out, "${1}${2}"+RedactedValue)
	return out
}

// RedactBatch scrubs every message in messages and also detects secret values
// or common tokens split across consecutive message boundaries in the batch.
// It returns a fresh slice with identical length, capping each entry at
// maxMessageBytes when positive.
func (r *LogRedactor) RedactBatch(messages []string, maxMessageBytes int64) []string {
	if len(messages) == 0 {
		return nil
	}
	out := make([]string, len(messages))
	copy(out, messages)
	for i := 0; i < len(out)-1; i++ {
		out[i], out[i+1] = r.scrubAdjacentPair(out[i], out[i+1])
	}
	for i, msg := range out {
		scrubbed := r.Scrub(msg)
		if maxMessageBytes > 0 && int64(len(scrubbed)) > maxMessageBytes {
			scrubbed = scrubbed[:maxMessageBytes]
		}
		out[i] = scrubbed
	}
	return out
}

func (r *LogRedactor) scrubAdjacentPair(left, right string) (string, string) {
	if left == "" || right == "" {
		return left, right
	}
	overlap := max(r.MaxPatternLen(), defaultPatternOverlap)
	leftTailStart := max(len(left)-overlap, 0)
	rightHeadEnd := min(len(right), overlap)
	leftTail := left[leftTailStart:]
	rightHead := right[:rightHeadEnd]
	combined := leftTail + rightHead
	scrubbed := r.Scrub(combined)
	if scrubbed == combined {
		return left, right
	}
	// Check whether scrubbing only changed inside leftTail or rightHead alone.
	if r.Scrub(leftTail)+r.Scrub(rightHead) == scrubbed {
		return left, right
	}
	// A secret crossed the boundary between left and right. Emit the scrubbed
	// boundary window at the end of left and drop the consumed rightHead prefix.
	return left[:leftTailStart] + scrubbed, right[rightHeadEnd:]
}

// StreamRedactor performs bounded-memory streaming redaction across arbitrary
// chunk boundaries. Its pending overlap buffer is bounded by maxPendingBytes
// (derived from OfflineLogBufferBytes).
type StreamRedactor struct {
	redactor        *LogRedactor
	maxPendingBytes int

	mu      sync.Mutex
	pending []byte
}

// NewStreamRedactor creates a bounded streaming redactor backed by redactor.
// maxPendingBytes bounds the internal holdback window (must be >= 1).
func NewStreamRedactor(redactor *LogRedactor, maxPendingBytes int) *StreamRedactor {
	if redactor == nil {
		redactor = DefaultPatternRedactor()
	}
	if maxPendingBytes < 1 {
		maxPendingBytes = 1
	}
	return &StreamRedactor{
		redactor:        redactor,
		maxPendingBytes: maxPendingBytes,
	}
}

func (s *StreamRedactor) overlapBytes() int {
	overlap := max(s.redactor.MaxPatternLen()-1, defaultPatternOverlap)
	maxOverlap := s.maxPendingBytes / 2
	if maxOverlap < 1 {
		return 0
	}
	return min(overlap, maxOverlap)
}

// Write ingests p and returns the scrubbed bytes that are safe to emit without
// risking a split secret across the next chunk boundary.
func (s *StreamRedactor) Write(p []byte) []byte {
	if len(p) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pending = append(s.pending, p...)
	scrubbed := s.redactor.ScrubBytes(s.pending)
	overlap := s.overlapBytes()
	if overlap == 0 || len(scrubbed) <= overlap {
		if len(scrubbed) > s.maxPendingBytes {
			emit := bytes.Clone(scrubbed[:len(scrubbed)-overlap])
			s.pending = append(s.pending[:0], scrubbed[len(scrubbed)-overlap:]...)
			return emit
		}
		s.pending = append(s.pending[:0], scrubbed...)
		return nil
	}
	// If there is a newline beyond the overlap window (and no unclosed PEM block),
	// emit cleanly up to the newline or keep the trailing overlap bytes.
	cut := len(scrubbed) - overlap
	if nl := bytes.LastIndexByte(scrubbed, '\n'); nl >= 0 && nl+1 >= cut {
		if !bytes.Contains(scrubbed[nl+1:], []byte("-----BEGIN ")) {
			cut = nl + 1
		}
	}
	emit := bytes.Clone(scrubbed[:cut])
	s.pending = append(s.pending[:0], scrubbed[cut:]...)
	return emit
}

// Flush scrubs and returns any remaining held bytes, resetting the stream state.
func (s *StreamRedactor) Flush() []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.pending) == 0 {
		return nil
	}
	out := s.redactor.ScrubBytes(s.pending)
	clear(s.pending)
	s.pending = s.pending[:0]
	return out
}

// PeekRedacted returns a scrubbed snapshot of any currently held bytes without
// advancing the stream state.
func (s *StreamRedactor) PeekRedacted() []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.pending) == 0 {
		return nil
	}
	return s.redactor.ScrubBytes(s.pending)
}
