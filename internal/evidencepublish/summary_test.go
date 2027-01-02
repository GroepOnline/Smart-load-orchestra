package evidencepublish

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	githubbridge "github.com/GroepOnline/Smart-load-orchestra/internal/github"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redact"
)

func TestPublishCompletionIncludesRedactedSummaryAndAnnotations(t *testing.T) {
	line := 42
	endLine := 42
	col := 3
	endCol := 9
	multiEnd := 45
	checks := &fakeChecks{}
	att := domain.Attempt{
		ID:      "att_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		Summary: "## Test Results\nToken: ghp_1234567890abcdefghijklmnopqrstuvwxyz\n",
		Annotations: []domain.AttemptAnnotation{
			{
				Level:     domain.AnnotationLevelError,
				File:      "pkg/foo.go",
				Line:      &line,
				EndLine:   &endLine,
				Col:       &col,
				EndColumn: &endCol,
				Title:     "Assertion",
				Message:   "failed with ghp_1234567890abcdefghijklmnopqrstuvwxyz",
			},
			{
				Level:     domain.AnnotationLevelWarning,
				Line:      &line,
				EndLine:   &multiEnd,
				Col:       &col,
				EndColumn: &endCol,
				Message:   "multi-line warning omits columns and uses workflow path fallback",
			},
			{
				Level:   domain.AnnotationLevelNotice,
				Message: "all benchmarks ran",
			},
		},
	}
	pub := &Publisher{
		Control:        fakeControl{job: testJob(), attempt: att},
		Checks:         checks,
		DetailsBaseURL: "https://telemetry.example.test",
	}
	if err := pub.PublishCompletion(context.Background(), testCompletionEvent()); err != nil {
		t.Fatalf("PublishCompletion: %v", err)
	}
	if len(checks.calls) != 1 || checks.calls[0].kind != "create" {
		t.Fatalf("calls = %+v, want 1 create", checks.calls)
	}
	in := checks.calls[0].in.(githubbridge.CreateCheckRunInput)
	if in.Output == nil {
		t.Fatal("expected check output")
	}
	if !strings.Contains(in.Output.Text, "Exact local execution receipt metadata") {
		t.Fatalf("missing receipt metadata in text: %q", in.Output.Text)
	}
	if !strings.Contains(in.Output.Text, "## Step Summary") || !strings.Contains(in.Output.Text, "## Test Results") {
		t.Fatalf("missing step summary in text: %q", in.Output.Text)
	}
	if strings.Contains(in.Output.Text, "ghp_1234567890abcdefghijklmnopqrstuvwxyz") || !strings.Contains(in.Output.Text, redact.RedactedValue) {
		t.Fatalf("summary was not redacted: %q", in.Output.Text)
	}
	if len(in.Output.Annotations) != 3 {
		t.Fatalf("len(annotations) = %d, want 3", len(in.Output.Annotations))
	}
	first := in.Output.Annotations[0]
	if first.AnnotationLevel != "failure" || first.Path != "pkg/foo.go" || first.StartLine != 42 || first.EndLine != 42 || first.StartColumn == nil || *first.StartColumn != 3 || first.EndColumn == nil || *first.EndColumn != 9 {
		t.Fatalf("unexpected first annotation: %+v", first)
	}
	if strings.Contains(first.Message, "ghp_1234567890abcdefghijklmnopqrstuvwxyz") {
		t.Fatalf("annotation message was not redacted: %q", first.Message)
	}
	second := in.Output.Annotations[1]
	if second.AnnotationLevel != "warning" || second.StartColumn != nil || second.EndColumn != nil || second.Path == "" {
		t.Fatalf("unexpected second annotation: %+v", second)
	}
	third := in.Output.Annotations[2]
	if third.AnnotationLevel != "notice" || third.StartLine != 1 || third.EndLine != 1 {
		t.Fatalf("unexpected third annotation: %+v", third)
	}
}

func TestAPIClientGetAttempt(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/telemetry/attempts/att_01ARZ3NDEKTSV4RRFFQ69G5FAV" {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(domain.Attempt{
			Envelope: EnvelopeForTest(),
			Summary:  "## OK",
		})
	}))
	defer srv.Close()
	client, err := NewAPIClient(srv.URL, "tok", "v1", 2*time.Second)
	if err != nil {
		t.Fatalf("NewAPIClient: %v", err)
	}
	att, err := client.GetAttempt(context.Background(), "att_01ARZ3NDEKTSV4RRFFQ69G5FAV")
	if err != nil {
		t.Fatalf("GetAttempt: %v", err)
	}
	if att.Summary != "## OK" {
		t.Fatalf("Summary = %q, want ## OK", att.Summary)
	}
}

func EnvelopeForTest() domain.Envelope {
	return domain.Envelope{ID: "att_01ARZ3NDEKTSV4RRFFQ69G5FAV"}
}
