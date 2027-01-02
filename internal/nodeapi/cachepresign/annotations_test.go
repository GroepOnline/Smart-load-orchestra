package cachepresign

import (
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	nodehttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/node"
)

func TestPrepareAndParseAttemptEvidence(t *testing.T) {
	t.Parallel()

	anns := []domain.AttemptAnnotation{
		{
			Level:     domain.AnnotationLevelError,
			File:      "main.go",
			Line:      new(10),
			EndLine:   new(12),
			Col:       new(2),
			EndColumn: new(8),
			Title:     "Compile error",
			Message:   "undefined symbol",
		},
	}

	summary, annsJSON, err := PrepareAttemptEvidence("# Build Report\nAll checks ok.", anns)
	if err != nil {
		t.Fatalf("PrepareAttemptEvidence returned error: %v", err)
	}
	if summary == "" || annsJSON == "" {
		t.Fatalf("expected non-empty summary and annotations JSON")
	}

	ev, err := ParseAttemptEvidence(map[string]string{
		"summary":          summary,
		"annotations_json": annsJSON,
	}, "att_1")
	if err != nil {
		t.Fatalf("ParseAttemptEvidence returned error: %v", err)
	}
	if ev.Summary != summary {
		t.Fatalf("summary mismatch: got %q want %q", ev.Summary, summary)
	}
	if !SameAttemptAnnotations(ev.Annotations, anns) {
		t.Fatalf("annotations mismatch: got %+v want %+v", ev.Annotations, anns)
	}
}

func TestPrepareAndParseAttemptEvidenceErrors(t *testing.T) {
	t.Parallel()

	if _, _, err := PrepareAttemptEvidence("bad\x00summary", nil); err == nil {
		t.Fatal("expected error for summary with NUL byte")
	}
	if _, _, err := PrepareAttemptEvidence("", []domain.AttemptAnnotation{{Level: "bogus", Message: "m"}}); err == nil {
		t.Fatal("expected error for invalid annotation level")
	}
	if _, err := ParseAttemptEvidence(map[string]string{"summary": "bad\x00summary"}, "att_bad"); err == nil {
		t.Fatal("expected error for invalid summary in fields")
	}
	if _, err := ParseAttemptEvidence(map[string]string{"annotations_json": "{not-json"}, "att_bad"); err == nil {
		t.Fatal("expected error for malformed annotations_json")
	}
	if _, err := ParseAttemptAnnotations(`[{"level":"bogus","message":"m"}]`, "att_bad"); err == nil {
		t.Fatal("expected error for invalid annotation payload")
	}
	if got, err := ParseAttemptAnnotations("", "att_empty"); err != nil || got != nil {
		t.Fatalf("expected nil,nil for empty annotations; got %v, %v", got, err)
	}
}

func TestSameAndCloneAttemptAnnotations(t *testing.T) {
	t.Parallel()

	if got := CloneAttemptAnnotations(nil); got != nil {
		t.Fatalf("expected nil clone for empty slice, got %+v", got)
	}
	orig := []domain.AttemptAnnotation{
		{
			Level:     domain.AnnotationLevelWarning,
			File:      "a.go",
			Line:      new(3),
			EndLine:   new(4),
			Col:       new(1),
			EndColumn: new(5),
			Title:     "Warn",
			Message:   "watch out",
		},
		{
			Level:   domain.AnnotationLevelNotice,
			Message: "info",
		},
	}
	cloned := CloneAttemptAnnotations(orig)
	if !SameAttemptAnnotations(orig, cloned) {
		t.Fatal("expected cloned annotations to match original")
	}
	*cloned[0].Line = 99
	if SameAttemptAnnotations(orig, cloned) {
		t.Fatal("expected mutating cloned pointer not to affect original")
	}
	if SameAttemptAnnotations(orig, orig[:1]) {
		t.Fatal("expected different lengths to compare false")
	}
}

func TestDecodeAttemptAnnotations(t *testing.T) {
	t.Parallel()

	if got := DecodeAttemptAnnotations(nil); got != nil {
		t.Fatalf("expected nil for nil input, got %+v", got)
	}
	empty := []nodehttp.AttemptAnnotation{}
	if got := DecodeAttemptAnnotations(&empty); got != nil {
		t.Fatalf("expected nil for empty input, got %+v", got)
	}

	raw := []nodehttp.AttemptAnnotation{
		{
			Level:     nodehttp.AttemptAnnotationLevelError,
			File:      new("pkg/x.go"),
			Title:     new("Title"),
			Line:      new(5),
			EndLine:   new(6),
			Col:       new(2),
			EndColumn: new(9),
			Message:   "boom",
		},
	}
	got := DecodeAttemptAnnotations(&raw)
	if len(got) != 1 || got[0].File != "pkg/x.go" || got[0].Title != "Title" || *got[0].Line != 5 || *got[0].EndColumn != 9 {
		t.Fatalf("unexpected decoded annotations: %+v", got)
	}
}

func TestSanitizeSummaryAndRedactBounded(t *testing.T) {
	t.Parallel()

	if got, err := SanitizeAttemptSummary(""); err != nil || got != "" {
		t.Fatalf("expected empty summary passthrough, got %q, %v", got, err)
	}
	if got, err := EncodeSanitizedAnnotations(nil); err != nil || got != "" {
		t.Fatalf("expected empty annotations passthrough, got %q, %v", got, err)
	}
	redactor := redactBounded("", 10, nil)
	if redactor != "" {
		t.Fatalf("expected empty string, got %q", redactor)
	}

	// Exercise UTF-8-safe truncation in redactBounded via EncodeSanitizedAnnotations.
	longMsg := strings.Repeat("é", 40)
	anns := []domain.AttemptAnnotation{{Level: domain.AnnotationLevelNotice, Message: longMsg}}
	encoded, err := EncodeSanitizedAnnotations(anns)
	if err != nil || encoded == "" {
		t.Fatalf("EncodeSanitizedAnnotations failed: %v", err)
	}
}
