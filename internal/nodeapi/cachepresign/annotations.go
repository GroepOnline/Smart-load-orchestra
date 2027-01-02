package cachepresign

import (
	"encoding/json"
	"fmt"
	"unicode/utf8"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	nodehttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/node"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redact"
)

// AttemptEvidence groups optional terminal step summary and structured annotations.
type AttemptEvidence struct {
	Summary     string                     `json:"summary,omitempty"`
	Annotations []domain.AttemptAnnotation `json:"annotations,omitempty"`
}

// PrepareAttemptEvidence validates and redacts optional summary and annotations for atomic Redis completion.
func PrepareAttemptEvidence(summary string, annotations []domain.AttemptAnnotation) (string, string, error) {
	sanitizedSummary, err := SanitizeAttemptSummary(summary)
	if err != nil {
		return "", "", err
	}
	annotationsJSON, err := EncodeSanitizedAnnotations(annotations)
	if err != nil {
		return "", "", err
	}
	return sanitizedSummary, annotationsJSON, nil
}

// ParseAttemptEvidence decodes and validates optional summary and annotations from Redis attempt hash fields.
func ParseAttemptEvidence(fields map[string]string, attemptID string) (AttemptEvidence, error) {
	var ev AttemptEvidence
	if v := fields["summary"]; v != "" {
		if err := domain.ValidateAttemptSummary(v); err != nil {
			return ev, fmt.Errorf("nodeapi: attempt %q has invalid summary: %w", attemptID, err)
		}
		ev.Summary = v
	}
	if v := fields["annotations_json"]; v != "" {
		anns, err := ParseAttemptAnnotations(v, attemptID)
		if err != nil {
			return ev, err
		}
		ev.Annotations = anns
	}
	return ev, nil
}

// SameAttemptAnnotations reports whether two annotation slices are identical.
func SameAttemptAnnotations(a, b []domain.AttemptAnnotation) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Level != b[i].Level || a[i].File != b[i].File || a[i].Title != b[i].Title || a[i].Message != b[i].Message ||
			!sameIntPtr(a[i].Line, b[i].Line) || !sameIntPtr(a[i].EndLine, b[i].EndLine) ||
			!sameIntPtr(a[i].Col, b[i].Col) || !sameIntPtr(a[i].EndColumn, b[i].EndColumn) {
			return false
		}
	}
	return true
}

// CloneAttemptAnnotations deep-copies an annotation slice.
func CloneAttemptAnnotations(anns []domain.AttemptAnnotation) []domain.AttemptAnnotation {
	if len(anns) == 0 {
		return nil
	}
	cloned := make([]domain.AttemptAnnotation, len(anns))
	for i, ann := range anns {
		cloned[i] = domain.AttemptAnnotation{
			Level:     ann.Level,
			File:      ann.File,
			Line:      cloneIntPtr(ann.Line),
			EndLine:   cloneIntPtr(ann.EndLine),
			Col:       cloneIntPtr(ann.Col),
			EndColumn: cloneIntPtr(ann.EndColumn),
			Title:     ann.Title,
			Message:   ann.Message,
		}
	}
	return cloned
}

func sameIntPtr(a, b *int) bool {
	return (a == nil && b == nil) || (a != nil && b != nil && *a == *b)
}

func cloneIntPtr(p *int) *int {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

// DecodeAttemptAnnotations converts HTTP API AttemptAnnotation items into domain values.
func DecodeAttemptAnnotations(raw *[]nodehttp.AttemptAnnotation) []domain.AttemptAnnotation {
	if raw == nil || len(*raw) == 0 {
		return nil
	}
	out := make([]domain.AttemptAnnotation, 0, len(*raw))
	for _, item := range *raw {
		ann := domain.AttemptAnnotation{
			Level:   domain.AnnotationLevel(item.Level),
			Message: item.Message,
		}
		if item.File != nil {
			ann.File = *item.File
		}
		if item.Title != nil {
			ann.Title = *item.Title
		}
		if item.Line != nil {
			v := *item.Line
			ann.Line = &v
		}
		if item.EndLine != nil {
			v := *item.EndLine
			ann.EndLine = &v
		}
		if item.Col != nil {
			v := *item.Col
			ann.Col = &v
		}
		if item.EndColumn != nil {
			v := *item.EndColumn
			ann.EndColumn = &v
		}
		out = append(out, ann)
	}
	return out
}

// SanitizeAttemptSummary validates and redacts an optional attempt Markdown summary.
func SanitizeAttemptSummary(raw string) (string, error) {
	if raw == "" {
		return "", nil
	}
	if err := domain.ValidateAttemptSummary(raw); err != nil {
		return "", fmt.Errorf("summary %w", err)
	}
	redactor := redact.DefaultPatternRedactor()
	scrubbed, _ := redact.ScrubStringValue(raw)
	scrubbed = redactor.Scrub(scrubbed)
	if len(scrubbed) > domain.MaxAttemptSummaryBytes {
		cut := domain.MaxAttemptSummaryBytes
		for cut > 0 && !utf8.RuneStart(scrubbed[cut]) {
			cut--
		}
		scrubbed = scrubbed[:cut]
	}
	if err := domain.ValidateAttemptSummary(scrubbed); err != nil {
		return "", fmt.Errorf("summary %w", err)
	}
	return scrubbed, nil
}

// EncodeSanitizedAnnotations validates, redacts, and JSON-encodes attempt annotations.
func EncodeSanitizedAnnotations(raw []domain.AttemptAnnotation) (string, error) {
	if len(raw) == 0 {
		return "", nil
	}
	if err := domain.ValidateAttemptAnnotations(raw); err != nil {
		return "", fmt.Errorf("annotations %w", err)
	}
	redactor := redact.DefaultPatternRedactor()
	sanitized := make([]domain.AttemptAnnotation, len(raw))
	for i, ann := range raw {
		ann.Message = redactBounded(ann.Message, domain.MaxAnnotationMessageBytes, redactor)
		ann.Title = redactBounded(ann.Title, domain.MaxAnnotationTitleBytes, redactor)
		ann.File = redactBounded(ann.File, domain.MaxAnnotationPathBytes, redactor)
		sanitized[i] = ann
	}
	if err := domain.ValidateAttemptAnnotations(sanitized); err != nil {
		return "", fmt.Errorf("annotations %w", err)
	}
	encoded, err := json.Marshal(sanitized)
	if err != nil {
		return "", err
	}
	return string(encoded), nil
}

// ParseAttemptAnnotations decodes and validates a JSON-encoded []domain.AttemptAnnotation.
func ParseAttemptAnnotations(raw, attemptID string) ([]domain.AttemptAnnotation, error) {
	if raw == "" {
		return nil, nil
	}
	var out []domain.AttemptAnnotation
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		return nil, fmt.Errorf("nodeapi: attempt %q has invalid annotations: %w", attemptID, err)
	}
	if err := domain.ValidateAttemptAnnotations(out); err != nil {
		return nil, fmt.Errorf("nodeapi: attempt %q has invalid annotations: %w", attemptID, err)
	}
	return out, nil
}

func redactBounded(val string, maxBytes int, redactor *redact.LogRedactor) string {
	if val == "" {
		return ""
	}
	scrubbed, _ := redact.ScrubStringValue(val)
	scrubbed = redactor.Scrub(scrubbed)
	if len(scrubbed) <= maxBytes {
		return scrubbed
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(scrubbed[cut]) {
		cut--
	}
	return scrubbed[:cut]
}
