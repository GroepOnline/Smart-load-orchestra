package domain

import (
	"strings"
	"testing"
	"time"
)

func TestValidateAttemptSummaryAndAnnotations(t *testing.T) {
	if err := ValidateAttemptSummary(""); err != nil {
		t.Fatalf("empty summary: %v", err)
	}
	if err := ValidateAttemptSummary("## Build Summary\n- all tests passed"); err != nil {
		t.Fatalf("valid summary: %v", err)
	}
	if err := ValidateAttemptSummary(strings.Repeat("a", MaxAttemptSummaryBytes+1)); err == nil {
		t.Fatal("expected error for oversized summary")
	}
	if err := ValidateAttemptSummary("bad\xffutf8"); err == nil {
		t.Fatal("expected error for invalid UTF-8 summary")
	}
	if err := ValidateAttemptSummary("nul\x00byte"); err == nil {
		t.Fatal("expected error for NUL byte summary")
	}

	line := 42
	endLine := 42
	col := 3
	endCol := 10
	valid := []AttemptAnnotation{{
		Level:     AnnotationLevelError,
		Message:   "assertion failed",
		File:      "pkg/foo.go",
		Line:      &line,
		EndLine:   &endLine,
		Col:       &col,
		EndColumn: &endCol,
		Title:     "TestFoo",
	}}
	if err := ValidateAttemptAnnotations(valid); err != nil {
		t.Fatalf("valid annotations: %v", err)
	}

	tooMany := make([]AttemptAnnotation, MaxAttemptAnnotations+1)
	for i := range tooMany {
		tooMany[i] = AttemptAnnotation{Level: AnnotationLevelNotice, Message: "ok"}
	}
	if err := ValidateAttemptAnnotations(tooMany); err == nil {
		t.Fatal("expected error for >50 annotations")
	}

	badEndLine := 40
	if err := ValidateAttemptAnnotations([]AttemptAnnotation{{
		Level: AnnotationLevelWarning, Message: "bad range", Line: &line, EndLine: &badEndLine,
	}}); err == nil {
		t.Fatal("expected error when end_line < line")
	}

	badEndCol := 1
	if err := ValidateAttemptAnnotations([]AttemptAnnotation{{
		Level: AnnotationLevelError, Message: "bad col", Line: &line, EndLine: &endLine, Col: &col, EndColumn: &badEndCol,
	}}); err == nil {
		t.Fatal("expected error when end_column < col on same line")
	}

	if err := ValidateAttemptAnnotations([]AttemptAnnotation{{Level: "fatal", Message: "x"}}); err == nil {
		t.Fatal("expected error for invalid level")
	}
	if err := ValidateAttemptAnnotations([]AttemptAnnotation{{Level: AnnotationLevelNotice, Message: ""}}); err == nil {
		t.Fatal("expected error for empty message")
	}
}

func TestAttemptValidateSummaryAndAnnotationsTerminalOnly(t *testing.T) {
	now := time.Date(2027, 1, 2, 0, 0, 0, 0, time.UTC)
	base := Attempt{
		ID: "att_01ARZ3NDEKTSV4RRFFQ69G5FAV", SchemaVersion: SchemaV1,
		Revision: 1, CreatedAt: now, UpdatedAt: now,
		JobID: "job_01ARZ3NDEKTSV4RRFFQ69G5FAV", SystemID: "sys_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		FenceToken: 1, LeaseExpiresAtMs: 1000, HandoffMode: HandoffJITEphemeral,
		IsolationClass: "host", EstimatedUnits: 1,
		State:       AttemptRunning,
		Summary:     "## in progress",
		Annotations: []AttemptAnnotation{{Level: AnnotationLevelNotice, Message: "hi"}},
	}
	if err := base.Validate(); err == nil {
		t.Fatal("expected running attempt with summary/annotations to fail validation")
	}
	base.State = AttemptSucceeded
	if err := base.Validate(); err != nil {
		t.Fatalf("expected terminal attempt with valid summary/annotations to pass: %v", err)
	}
}
