package overview

import (
	"encoding/json"
	"fmt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
)

// ApplyRuntimeAttemptEvidence validates and attaches optional summary and annotations from Redis runtime fields.
func ApplyRuntimeAttemptEvidence(fields map[string]string, out *telemetryhttp.RuntimeAttempt) error {
	if summary := fields["summary"]; summary != "" {
		if err := domain.ValidateAttemptSummary(summary); err != nil {
			return fmt.Errorf("telemetryapi: runtime attempt invalid summary: %w", err)
		}
		out.Summary = &summary
	}
	if rawAnns := fields["annotations_json"]; rawAnns != "" {
		var anns []domain.AttemptAnnotation
		if err := json.Unmarshal([]byte(rawAnns), &anns); err != nil {
			return fmt.Errorf("telemetryapi: runtime attempt invalid annotations: %w", err)
		}
		if err := domain.ValidateAttemptAnnotations(anns); err != nil {
			return fmt.Errorf("telemetryapi: runtime attempt invalid annotations: %w", err)
		}
		converted := ConvertAnnotations(anns)
		out.Annotations = &converted
	}
	return nil
}

// ConvertAnnotations converts domain.AttemptAnnotation entries into telemetryhttp.AttemptAnnotation entries.
func ConvertAnnotations(anns []domain.AttemptAnnotation) []telemetryhttp.AttemptAnnotation {
	if len(anns) == 0 {
		return nil
	}
	out := make([]telemetryhttp.AttemptAnnotation, 0, len(anns))
	for _, a := range anns {
		item := telemetryhttp.AttemptAnnotation{
			Level:   telemetryhttp.AttemptAnnotationLevel(a.Level),
			Message: a.Message,
		}
		if a.File != "" {
			f := a.File
			item.File = &f
		}
		if a.Title != "" {
			t := a.Title
			item.Title = &t
		}
		if a.Line != nil {
			v := *a.Line
			item.Line = &v
		}
		if a.EndLine != nil {
			v := *a.EndLine
			item.EndLine = &v
		}
		if a.Col != nil {
			v := *a.Col
			item.Col = &v
		}
		if a.EndColumn != nil {
			v := *a.EndColumn
			item.EndColumn = &v
		}
		out = append(out, item)
	}
	return out
}
