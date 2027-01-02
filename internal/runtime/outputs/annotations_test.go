package outputs

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestParseWorkflowCommandValidAndInvalid(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		line      string
		wantOK    bool
		wantLevel domain.AnnotationLevel
		wantFile  string
		wantTitle string
		wantMsg   string
		wantLine  int
		wantEnd   int
		wantCol   int
		wantEndC  int
	}{
		{
			name:      "error with all properties and escapes",
			line:      "::error file=a%2Cb.go,line=10,endLine=12,col=2,endColumn=5,title=Title%3A1::line1%0Aline2%25\r",
			wantOK:    true,
			wantLevel: domain.AnnotationLevelError,
			wantFile:  "a,b.go",
			wantTitle: "Title:1",
			wantMsg:   "line1\nline2%",
			wantLine:  10,
			wantEnd:   12,
			wantCol:   2,
			wantEndC:  5,
		},
		{
			name:      "warning normalizes inverted endLine and endColumn",
			line:      "::warning file=f.go,line=8,endLine=4,col=6,endColumn=2,badprop,line=0::msg",
			wantOK:    true,
			wantLevel: domain.AnnotationLevelWarning,
			wantFile:  "f.go",
			wantMsg:   "msg",
			wantLine:  8,
			wantEnd:   8,
			wantCol:   6,
			wantEndC:  6,
		},
		{
			name:      "notice without properties",
			line:      "::NOTICE::hello world",
			wantOK:    true,
			wantLevel: domain.AnnotationLevelNotice,
			wantMsg:   "hello world",
		},
		{name: "plain log line", line: "hello world", wantOK: false},
		{name: "missing closing colons", line: "::error no closing", wantOK: false},
		{name: "ignored stateful command", line: "::add-mask::secret", wantOK: false},
		{name: "empty message", line: "::error ::   ", wantOK: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ann, ok := ParseWorkflowCommand(tc.line)
			if ok != tc.wantOK {
				t.Fatalf("ParseWorkflowCommand(%q) ok=%v want %v", tc.line, ok, tc.wantOK)
			}
			if !ok {
				return
			}
			if ann.Level != tc.wantLevel || ann.File != tc.wantFile || ann.Title != tc.wantTitle || ann.Message != tc.wantMsg {
				t.Fatalf("unexpected annotation: %+v", ann)
			}
			if tc.wantLine > 0 && (ann.Line == nil || *ann.Line != tc.wantLine) {
				t.Fatalf("line=%v want %d", ann.Line, tc.wantLine)
			}
			if tc.wantEnd > 0 && (ann.EndLine == nil || *ann.EndLine != tc.wantEnd) {
				t.Fatalf("endLine=%v want %d", ann.EndLine, tc.wantEnd)
			}
			if tc.wantCol > 0 && (ann.Col == nil || *ann.Col != tc.wantCol) {
				t.Fatalf("col=%v want %d", ann.Col, tc.wantCol)
			}
			if tc.wantEndC > 0 && (ann.EndColumn == nil || *ann.EndColumn != tc.wantEndC) {
				t.Fatalf("endColumn=%v want %d", ann.EndColumn, tc.wantEndC)
			}
		})
	}
}

func TestAnnotationCollectorCapAndRedaction(t *testing.T) {
	t.Parallel()

	var nilCollector *AnnotationCollector
	nilCollector.ObserveLine("::error::ignored")
	if got := nilCollector.Snapshot(nil); got != nil {
		t.Fatalf("expected nil snapshot from nil collector, got %+v", got)
	}

	c := &AnnotationCollector{}
	if got := c.Snapshot(nil); got != nil {
		t.Fatalf("expected nil snapshot from empty collector, got %+v", got)
	}
	c.ObserveLine("plain line without markers")
	c.ObserveLine("::group::ignored")
	c.ObserveLine("::error file=src.go,title=Check::leaked SUPER_SECRET_VAL here")
	c.ObserveLine("::warning::\x00")
	for range domain.MaxAttemptAnnotations + 5 {
		c.ObserveLine("::notice::item")
	}

	snap := c.Snapshot([][]byte{[]byte("SUPER_SECRET_VAL")})
	if len(snap) != domain.MaxAttemptAnnotations-1 {
		t.Fatalf("expected %d annotations (after dropping NUL-only message), got %d", domain.MaxAttemptAnnotations-1, len(snap))
	}
	if strings.Contains(snap[0].Message, "SUPER_SECRET_VAL") {
		t.Fatalf("expected secret to be redacted from annotation message, got %q", snap[0].Message)
	}
}

func TestCollectAttemptEvidence(t *testing.T) {
	t.Parallel()

	ws := t.TempDir()
	outPath, err := PrepareFile(ws)
	if err != nil {
		t.Fatalf("PrepareFile: %v", err)
	}
	sumPath, err := PrepareSummaryFile(ws)
	if err != nil {
		t.Fatalf("PrepareSummaryFile: %v", err)
	}
	if err := os.WriteFile(outPath, []byte("k=v\n"), 0o600); err != nil {
		t.Fatalf("write output: %v", err)
	}
	if err := os.WriteFile(sumPath, []byte("# Summary\nOK"), 0o600); err != nil {
		t.Fatalf("write summary: %v", err)
	}
	c := &AnnotationCollector{}
	c.ObserveLine("::notice::done")

	outs, summary, anns, errs := CollectAttemptEvidence(ws, outPath, sumPath, nil, c)
	if len(errs) != 0 {
		t.Fatalf("unexpected errors: %v", errs)
	}
	if outs["k"] != "v" || summary != "# Summary\nOK" || len(anns) != 1 {
		t.Fatalf("unexpected evidence: outs=%v summary=%q anns=%+v", outs, summary, anns)
	}

	// Error branch: paths outside workspace trigger containment errors.
	outside := filepath.Join(t.TempDir(), "escape.txt")
	_, _, _, colErrs := CollectAttemptEvidence(ws, outside, outside, nil, nil)
	if len(colErrs) != 2 {
		t.Fatalf("expected 2 collection errors for escaped paths, got %v", colErrs)
	}
}
