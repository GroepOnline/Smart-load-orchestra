package insight

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
)

// Source identifies the system that produced an error signal.
type Source string

// Supported signal sources. The string values are part of the CLI contract
// (`--input <source>=<path>`) and the GitHub Actions workflow.
const (
	SourceAuto     Source = "auto"
	SourceAlert    Source = "alertmanager"
	SourceWorkflow Source = "workflow"
	SourceSentry   Source = "sentry"
	SourceLog      Source = "log"
)

// Severity is a normalised severity level across all sources.
type Severity int

// Severity levels ordered from least to most urgent.
const (
	SeverityInfo Severity = iota
	SeverityWarning
	SeverityError
	SeverityCritical
)

// String returns the lower-case severity name used in issue bodies.
func (s Severity) String() string {
	switch s {
	case SeverityCritical:
		return "critical"
	case SeverityError:
		return "error"
	case SeverityWarning:
		return "warning"
	default:
		return "info"
	}
}

// ParseSeverity maps provider-specific level names onto [Severity].
func ParseSeverity(raw string) Severity {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "critical", "fatal", "panic", "dpanic", "emergency", "alert":
		return SeverityCritical
	case "error", "err", "high":
		return SeverityError
	case "warning", "warn", "medium":
		return SeverityWarning
	default:
		return SeverityInfo
	}
}

const (
	evidenceIDLimit   = 160
	evidenceLinkLimit = 500
)

var evidenceIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.:/+=@-]{0,159}$`)

// Event is one normalised error occurrence from any supported source.
type Event struct {
	Source     Source
	ID         string
	Signal     string
	Component  string
	Severity   Severity
	Message    string
	Link       string
	TraceID    string
	OccurredAt time.Time
	Count      int
	Fields     map[string]string
}

// Validate rejects events that cannot be fingerprinted or rendered.
func (e Event) Validate() error {
	switch e.Source {
	case SourceAlert, SourceWorkflow, SourceSentry, SourceLog:
	default:
		return fmt.Errorf("unsupported event source %q", e.Source)
	}
	if strings.TrimSpace(e.Signal) == "" && strings.TrimSpace(e.Message) == "" {
		return errors.New("event requires a signal or message")
	}
	return nil
}

// EvidenceID returns a stable identifier for this occurrence. Explicit
// provider IDs win; otherwise the identifier hashes the fields that make an
// occurrence unique (timestamp and link), not the volatile message alone.
func (e Event) EvidenceID() string {
	if id := strings.TrimSpace(e.ID); id != "" {
		if len(id) <= evidenceIDLimit && evidenceIDPattern.MatchString(id) && !strings.Contains(id, markerEnd) {
			return id
		}
		h := sha256.Sum256([]byte(id))
		return hex.EncodeToString(h[:])[:16]
	}
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "%s|%s|%s|%s|%s", e.Source, e.Signal, e.Message,
		e.OccurredAt.UTC().Format(time.RFC3339Nano), e.Link)
	return hex.EncodeToString(h.Sum(nil))[:16]
}

// Insight is an aggregated, triage-ready incident candidate.
type Insight struct {
	Fingerprint string            `json:"fingerprint"`
	Source      Source            `json:"source"`
	Signal      string            `json:"signal"`
	Component   string            `json:"component"`
	Severity    Severity          `json:"-"`
	Message     string            `json:"message"`
	Count       int               `json:"count"`
	FirstSeen   time.Time         `json:"first_seen"`
	LastSeen    time.Time         `json:"last_seen"`
	Links       []string          `json:"links,omitempty"`
	TraceIDs    []string          `json:"trace_ids,omitempty"`
	Evidence    []string          `json:"evidence"`
	Fields      map[string]string `json:"fields,omitempty"`
}

// SeverityName exposes the severity as JSON-friendly text.
func (i Insight) SeverityName() string { return i.Severity.String() }

type insightBuilder struct {
	insight Insight
	seen    map[string]bool
	fields  map[string]string
}

// Build validates and groups events by fingerprint. The returned slice is
// sorted by severity (urgent first), then occurrence count, then title.
func Build(events []Event) ([]Insight, error) {
	builders := map[string]*insightBuilder{}
	order := make([]string, 0, len(events))
	for _, event := range events {
		if err := event.Validate(); err != nil {
			return nil, err
		}
		event = event.normalized()
		fingerprint := Fingerprint(event)
		builder, ok := builders[fingerprint]
		if !ok {
			builder = &insightBuilder{
				insight: Insight{
					Fingerprint: fingerprint,
					Source:      event.Source,
					Signal:      event.Signal,
					Component:   event.Component,
					Message:     truncateRunes(event.Message, messageLimit),
					Fields:      map[string]string{},
				},
				seen:   map[string]bool{},
				fields: map[string]string{},
			}
			builders[fingerprint] = builder
			order = append(order, fingerprint)
		}
		builder.add(event)
	}
	insights := make([]Insight, 0, len(order))
	for _, fingerprint := range order {
		builder := builders[fingerprint]
		builder.insight.Fields = builder.fields
		if len(builder.fields) == 0 {
			builder.insight.Fields = nil
		}
		insights = append(insights, builder.insight)
	}
	sort.SliceStable(insights, func(a, b int) bool {
		if insights[a].Severity != insights[b].Severity {
			return insights[a].Severity > insights[b].Severity
		}
		if insights[a].Count != insights[b].Count {
			return insights[a].Count > insights[b].Count
		}
		return insights[a].Title() < insights[b].Title()
	})
	return insights, nil
}

func (e Event) normalized() Event {
	e.Signal = observability.ScrubString(strings.TrimSpace(e.Signal))
	e.Message = observability.ScrubString(strings.TrimSpace(e.Message))
	e.Link = observability.ScrubString(strings.TrimSpace(e.Link))
	e.TraceID = observability.ScrubString(strings.TrimSpace(e.TraceID))
	if len(e.Fields) != 0 {
		fields := make(map[string]string, len(e.Fields))
		for key, value := range e.Fields {
			if observability.IsSensitiveKey(key) {
				fields[key] = "[REDACTED]"
				continue
			}
			fields[key] = observability.ScrubString(strings.TrimSpace(value))
		}
		e.Fields = fields
	}
	e.Component = normalizeComponent(e.Component)
	if e.Component == "" {
		e.Component = inferComponent(e)
	}
	if e.Count < 1 {
		e.Count = 1
	}
	if e.OccurredAt.IsZero() {
		e.OccurredAt = time.Time{}
	}
	return e
}

func (b *insightBuilder) add(event Event) {
	if event.Severity > b.insight.Severity {
		b.insight.Severity = event.Severity
	}
	if event.Message != "" && b.insight.Message == "" {
		b.insight.Message = truncateRunes(event.Message, messageLimit)
	}
	if !event.OccurredAt.IsZero() {
		if b.insight.FirstSeen.IsZero() || event.OccurredAt.Before(b.insight.FirstSeen) {
			b.insight.FirstSeen = event.OccurredAt
		}
		if event.OccurredAt.After(b.insight.LastSeen) {
			b.insight.LastSeen = event.OccurredAt
		}
	}
	b.addLink(event.Link)
	if event.TraceID != "" {
		b.insight.TraceIDs = appendUnique(b.insight.TraceIDs, event.TraceID, maxTraceIDs)
	}
	b.addFields(event.Fields)
	evidence := event.EvidenceID()
	if b.seen[evidence] {
		return
	}
	b.seen[evidence] = true
	b.insight.Count += event.Count
	if len(b.insight.Evidence) < maxEvidence {
		b.insight.Evidence = append(b.insight.Evidence, evidence)
	}
}

func (b *insightBuilder) addLink(link string) {
	link = strings.TrimSpace(link)
	if link == "" || len(link) > evidenceLinkLimit {
		return
	}
	parsed, err := url.Parse(link)
	if err != nil || parsed.Host == "" || (parsed.Scheme != "https" && parsed.Scheme != "http") {
		return
	}
	b.insight.Links = appendUnique(b.insight.Links, link, maxLinks)
}

func (b *insightBuilder) addFields(fields map[string]string) {
	keys := make([]string, 0, len(fields))
	for key := range fields {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		value := strings.TrimSpace(fields[key])
		if value == "" || b.fields[key] != "" {
			continue
		}
		b.fields[key] = truncateRunes(value, fieldLimit)
	}
}

func appendUnique(values []string, value string, limit int) []string {
	if len(values) >= limit {
		return values
	}
	for _, existing := range values {
		if existing == value {
			return values
		}
	}
	return append(values, value)
}
