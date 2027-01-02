package outputs

import (
	"strconv"
	"strings"
	"sync"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redact"
)

// ParseWorkflowCommand parses a single stdout/stderr line for a GitHub Actions
// annotation workflow command (::error, ::warning, or ::notice). Stateful
// workflow commands such as ::add-mask::, ::save-state::, or ::group:: are
// intentionally ignored.
func ParseWorkflowCommand(line string) (domain.AttemptAnnotation, bool) {
	trimmed := strings.TrimSpace(strings.TrimSuffix(line, "\r"))
	if !strings.HasPrefix(trimmed, "::") {
		return domain.AttemptAnnotation{}, false
	}
	header, msgRaw, ok := strings.Cut(trimmed[2:], "::")
	if !ok {
		return domain.AttemptAnnotation{}, false
	}
	cmdName, propPart, _ := strings.Cut(header, " ")
	level, ok := parseAnnotationLevel(cmdName)
	if !ok {
		return domain.AttemptAnnotation{}, false
	}
	msg := strings.TrimSpace(unescapeWorkflowData(msgRaw))
	if msg == "" {
		return domain.AttemptAnnotation{}, false
	}
	ann := domain.AttemptAnnotation{Level: level, Message: msg}
	parseWorkflowProperties(propPart, &ann)
	normalizeAnnotationPosition(&ann)
	return ann, true
}

func parseAnnotationLevel(raw string) (domain.AnnotationLevel, bool) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "error":
		return domain.AnnotationLevelError, true
	case "warning":
		return domain.AnnotationLevelWarning, true
	case "notice":
		return domain.AnnotationLevelNotice, true
	default:
		return "", false
	}
}

func parseWorkflowProperties(propPart string, ann *domain.AttemptAnnotation) {
	propPart = strings.TrimSpace(propPart)
	if propPart == "" {
		return
	}
	for item := range strings.SplitSeq(propPart, ",") {
		key, val, ok := strings.Cut(item, "=")
		if !ok {
			continue
		}
		key = strings.TrimSpace(key)
		val = unescapeWorkflowProperty(strings.TrimSpace(val))
		switch key {
		case "file":
			ann.File = val
		case "title":
			ann.Title = val
		case "line":
			if n, ok := parsePositiveInt(val); ok {
				ann.Line = &n
			}
		case "endLine":
			if n, ok := parsePositiveInt(val); ok {
				ann.EndLine = &n
			}
		case "col":
			if n, ok := parsePositiveInt(val); ok {
				ann.Col = &n
			}
		case "endColumn":
			if n, ok := parsePositiveInt(val); ok {
				ann.EndColumn = &n
			}
		}
	}
}

func parsePositiveInt(raw string) (int, bool) {
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 {
		return 0, false
	}
	return n, true
}

func normalizeAnnotationPosition(ann *domain.AttemptAnnotation) {
	if ann.Line != nil && ann.EndLine != nil && *ann.EndLine < *ann.Line {
		end := *ann.Line
		ann.EndLine = &end
	}
	sameLine := ann.Line == nil || ann.EndLine == nil || *ann.Line == *ann.EndLine
	if sameLine && ann.Col != nil && ann.EndColumn != nil && *ann.EndColumn < *ann.Col {
		end := *ann.Col
		ann.EndColumn = &end
	}
}

func unescapeWorkflowData(s string) string {
	return strings.NewReplacer(
		"%0A", "\n", "%0a", "\n",
		"%0D", "\r", "%0d", "\r",
		"%25", "%",
	).Replace(s)
}

func unescapeWorkflowProperty(s string) string {
	return strings.NewReplacer(
		"%3A", ":", "%3a", ":",
		"%2C", ",", "%2c", ",",
		"%0A", "\n", "%0a", "\n",
		"%0D", "\r", "%0d", "\r",
		"%25", "%",
	).Replace(s)
}

// AnnotationCollector safely collects up to domain.MaxAttemptAnnotations from
// attempt stdout/stderr lines and returns a redacted, bounded snapshot.
type AnnotationCollector struct {
	mu    sync.Mutex
	items []domain.AttemptAnnotation
}

// ObserveLine inspects a single output line and records any valid annotation.
func (c *AnnotationCollector) ObserveLine(line string) {
	if c == nil || !strings.Contains(line, "::") {
		return
	}
	ann, ok := ParseWorkflowCommand(line)
	if !ok {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.items) >= domain.MaxAttemptAnnotations {
		return
	}
	c.items = append(c.items, ann)
}

// Snapshot returns a secret-redacted, UTF-8-bounded copy of collected annotations.
func (c *AnnotationCollector) Snapshot(extraSecrets [][]byte) []domain.AttemptAnnotation {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	raw := append([]domain.AttemptAnnotation(nil), c.items...)
	c.mu.Unlock()
	if len(raw) == 0 {
		return nil
	}
	redactor := redact.DefaultPatternRedactor()
	if len(extraSecrets) > 0 {
		redactor = redact.NewLogRedactor(extraSecrets)
	}
	out := make([]domain.AttemptAnnotation, 0, len(raw))
	for _, ann := range raw {
		ann.Message = sanitizeAnnotationField(ann.Message, domain.MaxAnnotationMessageBytes, redactor)
		if ann.Message == "" {
			continue
		}
		ann.Title = sanitizeAnnotationField(ann.Title, domain.MaxAnnotationTitleBytes, redactor)
		ann.File = sanitizeAnnotationField(ann.File, domain.MaxAnnotationPathBytes, redactor)
		out = append(out, ann)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// CollectAttemptEvidence collects redacted outputs, step summary, and annotations for a finished attempt.
func CollectAttemptEvidence(workspace, outputFile, summaryFile string, secrets [][]byte, annotations *AnnotationCollector) (map[string]string, string, []domain.AttemptAnnotation, []string) {
	var errs []string
	var outs map[string]string
	if outputFile != "" {
		var err error
		if outs, err = Collect(workspace, outputFile, secrets); err != nil {
			errs = append(errs, "outputs: collection failed: "+err.Error())
		}
	}
	var summary string
	if summaryFile != "" {
		var err error
		if summary, err = CollectSummary(workspace, summaryFile, secrets); err != nil {
			errs = append(errs, "summary: collection failed: "+err.Error())
		}
	}
	return outs, summary, annotations.Snapshot(secrets), errs
}

func sanitizeAnnotationField(val string, maxBytes int, redactor *redact.LogRedactor) string {
	if val == "" {
		return ""
	}
	cleaned := strings.ReplaceAll(val, "\x00", "")
	scrubbed, _ := redact.ScrubStringValue(cleaned)
	scrubbed = redactor.Scrub(scrubbed)
	return TruncateUTF8(scrubbed, maxBytes)
}
