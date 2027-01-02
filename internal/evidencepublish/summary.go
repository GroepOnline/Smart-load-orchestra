package evidencepublish

import (
	"context"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	githubbridge "github.com/GroepOnline/Smart-load-orchestra/internal/github"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redact"
)

// AttemptReader loads a terminal attempt's bounded summary and annotations.
type AttemptReader interface {
	GetAttempt(ctx context.Context, attemptID string) (domain.Attempt, error)
}

func redactEvidenceText(raw string) string {
	if raw == "" {
		return ""
	}
	scrubbed, _ := redact.ScrubStringValue(raw)
	return redact.DefaultPatternRedactor().Scrub(scrubbed)
}

func appendSummaryToCheckText(tb *strings.Builder, rawSummary string) {
	redacted := strings.TrimSpace(redactEvidenceText(rawSummary))
	if redacted == "" {
		return
	}
	tb.WriteString("\n\n## Step Summary\n\n")
	tb.WriteString(redacted)
}

func checkRunAnnotations(raw []domain.AttemptAnnotation, fallbackPath string) []githubbridge.CheckRunAnnotation {
	if len(raw) == 0 {
		return nil
	}
	limit := min(len(raw), domain.MaxAttemptAnnotations)
	defaultPath := strings.TrimSpace(fallbackPath)
	if defaultPath == "" {
		defaultPath = "."
	}
	out := make([]githubbridge.CheckRunAnnotation, 0, limit)
	for _, ann := range raw[:limit] {
		msg := strings.TrimSpace(redactEvidenceText(ann.Message))
		if msg == "" {
			continue
		}
		path := strings.TrimSpace(redactEvidenceText(ann.File))
		if path == "" {
			path = defaultPath
		}
		startLine := 1
		if ann.Line != nil && *ann.Line > 0 {
			startLine = *ann.Line
		}
		endLine := startLine
		if ann.EndLine != nil && *ann.EndLine >= startLine {
			endLine = *ann.EndLine
		}
		item := githubbridge.CheckRunAnnotation{
			Path:            path,
			StartLine:       startLine,
			EndLine:         endLine,
			AnnotationLevel: githubAnnotationLevel(ann.Level),
			Message:         msg,
			Title:           strings.TrimSpace(redactEvidenceText(ann.Title)),
		}
		if startLine == endLine && ann.Col != nil && *ann.Col > 0 {
			startCol := *ann.Col
			endCol := startCol
			if ann.EndColumn != nil && *ann.EndColumn >= startCol {
				endCol = *ann.EndColumn
			}
			item.StartColumn = &startCol
			item.EndColumn = &endCol
		}
		out = append(out, item)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func githubAnnotationLevel(level domain.AnnotationLevel) string {
	switch level {
	case domain.AnnotationLevelError:
		return "failure"
	case domain.AnnotationLevelWarning:
		return "warning"
	default:
		return "notice"
	}
}
