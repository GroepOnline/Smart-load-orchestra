package runtime

import (
	"fmt"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redact"
	runtimeoutputs "github.com/GroepOnline/Smart-load-orchestra/internal/runtime/outputs"
)

func TestParseWorkflowCommand(t *testing.T) {
	ann, ok := runtimeoutputs.ParseWorkflowCommand("::error file=pkg/foo.go,line=42,endLine=42,col=5,endColumn=12,title=Lint%3A rule%2C1::assertion failed%0Aline 2%25")
	if !ok {
		t.Fatal("expected ::error command to parse")
	}
	if ann.Level != domain.AnnotationLevelError || ann.File != "pkg/foo.go" || ann.Title != "Lint: rule,1" {
		t.Fatalf("unexpected annotation metadata: %+v", ann)
	}
	if ann.Line == nil || *ann.Line != 42 || ann.Col == nil || *ann.Col != 5 || ann.EndColumn == nil || *ann.EndColumn != 12 {
		t.Fatalf("unexpected annotation position: %+v", ann)
	}
	if ann.Message != "assertion failed\nline 2%" {
		t.Fatalf("message = %q", ann.Message)
	}

	if w, ok := runtimeoutputs.ParseWorkflowCommand("::warning ::deprecated API"); !ok || w.Level != domain.AnnotationLevelWarning || w.Message != "deprecated API" {
		t.Fatalf("warning parse = (%+v, %v)", w, ok)
	}
	if n, ok := runtimeoutputs.ParseWorkflowCommand("::notice file=README.md,line=1::check docs"); !ok || n.Level != domain.AnnotationLevelNotice {
		t.Fatalf("notice parse = (%+v, %v)", n, ok)
	}

	for _, ignored := range []string{
		"::add-mask::secret",
		"::save-state name=foo::bar",
		"::group::build",
		"::endgroup::",
		"::error::   ",
		"plain log line",
	} {
		if got, ok := runtimeoutputs.ParseWorkflowCommand(ignored); ok {
			t.Errorf("ParseWorkflowCommand(%q) = %+v, want ignored", ignored, got)
		}
	}
}

func TestAnnotationCollectorBoundsAndRedaction(t *testing.T) {
	var col runtimeoutputs.AnnotationCollector
	secret := "my-runtime-secret-99999"
	for i := 1; i <= domain.MaxAttemptAnnotations+15; i++ {
		col.ObserveLine(fmt.Sprintf("::error file=pkg/a.go,line=%d::failed with %s", i, secret))
	}
	got := col.Snapshot([][]byte{[]byte(secret)})
	if len(got) != domain.MaxAttemptAnnotations {
		t.Fatalf("len(got) = %d, want %d", len(got), domain.MaxAttemptAnnotations)
	}
	if strings.Contains(got[0].Message, secret) || !strings.Contains(got[0].Message, redact.RedactedValue) {
		t.Fatalf("annotation message not redacted: %q", got[0].Message)
	}
}
