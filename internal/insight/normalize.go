package insight

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"regexp"
	"strings"
)

const (
	messageLimit = 500
	fieldLimit   = 300
	titleLimit   = 120
	maxLinks     = 5
	maxTraceIDs  = 3
	maxEvidence  = 100
)

var (
	uuidPattern    = regexp.MustCompile(`(?i)\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b`)
	ulidPattern    = regexp.MustCompile(`\b[0-9A-HJKMNP-TV-Z]{26}\b`)
	hexPattern     = regexp.MustCompile(`(?i)\b[0-9a-f]{16,}\b`)
	ipPattern      = regexp.MustCompile(`\b(?:\d{1,3}\.){3}\d{1,3}\b`)
	timePattern    = regexp.MustCompile(`\b\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})\b`)
	pointerPattern = regexp.MustCompile(`\b0x[0-9a-fA-F]+\b`)
	goLinePattern  = regexp.MustCompile(`\.go:\d+`)
	revisionRegexp = regexp.MustCompile(`\brev-\d+\b`)
	spacePattern   = regexp.MustCompile(`\s+`)
)

// Normalize removes volatile identifiers from text so the same failure maps to
// one fingerprint across runs, replicas and process restarts.
func Normalize(text string) string {
	text = strings.TrimSpace(text)
	if text == "" {
		return ""
	}
	text = uuidPattern.ReplaceAllString(text, "<uuid>")
	text = ulidPattern.ReplaceAllString(text, "<ulid>")
	text = hexPattern.ReplaceAllString(text, "<hex>")
	text = ipPattern.ReplaceAllString(text, "<ip>")
	text = timePattern.ReplaceAllString(text, "<timestamp>")
	text = pointerPattern.ReplaceAllString(text, "<ptr>")
	text = goLinePattern.ReplaceAllString(text, ".go:<line>")
	text = revisionRegexp.ReplaceAllString(text, "rev-<n>")
	return strings.ToLower(spacePattern.ReplaceAllString(text, " "))
}

// Fingerprint returns the stable grouping key for an event. It deliberately
// excludes timestamps, links and counts: those describe an occurrence, not the
// underlying failure.
func Fingerprint(event Event) string {
	component := normalizeComponent(event.Component)
	if component == "" {
		component = inferComponent(event)
	}
	signal := Normalize(event.Signal)
	message := Normalize(event.Message)
	if message == "" {
		message = signal
	}
	if signal == "" {
		signal = message
	}
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "%s|%s|%s|%s", event.Source, component, signal, message)
	return hex.EncodeToString(h.Sum(nil))[:16]
}

func truncateRunes(text string, limit int) string {
	text = spacePattern.ReplaceAllString(strings.TrimSpace(text), " ")
	if limit <= 0 {
		return ""
	}
	runes := []rune(text)
	if len(runes) <= limit {
		return text
	}
	if limit <= 3 {
		return string(runes[:limit])
	}
	return string(runes[:limit-3]) + "..."
}
