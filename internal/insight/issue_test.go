package insight

import (
	"slices"
	"strings"
	"testing"
	"time"
)

func sampleInsight() Insight {
	return Insight{
		Fingerprint: "0123456789abcdef",
		Source:      SourceWorkflow,
		Signal:      "M0 verification / verify (amd64)",
		Component:   ComponentCI,
		Severity:    SeverityError,
		Message:     "job \"verify (amd64)\" failed",
		Count:       2,
		FirstSeen:   time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC),
		LastSeen:    time.Date(2026, 11, 29, 11, 0, 0, 0, time.UTC),
		Links:       []string{"https://github.com/o/r/actions/runs/1"},
		TraceIDs:    []string{"4bf92f3577b34da6a3ce929d0e0e4736"},
		Evidence:    []string{"workflow-run:1:job:2", "workflow-run:1:job:3"},
		Fields:      map[string]string{"branch": "main", "note": "a|b"},
	}
}

func TestInsightTitle(t *testing.T) {
	t.Parallel()
	insight := sampleInsight()
	title := insight.Title()
	if !strings.Contains(title, "[auto-insight 0123456789abcdef]") {
		t.Fatalf("title lacks fingerprint token: %q", title)
	}
	if !strings.Contains(title, "ci: M0 verification / verify (amd64)") {
		t.Fatalf("title lacks component/signal: %q", title)
	}
	if len([]rune(title)) > titleLimit {
		t.Fatalf("title length %d exceeds %d", len([]rune(title)), titleLimit)
	}
	insight.Message = insight.Signal
	if strings.Count(insight.Title(), insight.Signal) != 1 {
		t.Fatalf("message repeated in title: %q", insight.Title())
	}
}

func TestInsightBodyRoundTrip(t *testing.T) {
	t.Parallel()
	insight := sampleInsight()
	body := insight.Body(RenderContext{RepoURL: "https://github.com/o/r", Branch: "main"})
	if ParseFingerprint(body) != insight.Fingerprint {
		t.Fatalf("fingerprint round-trip failed: %q", ParseFingerprint(body))
	}
	if got := EvidenceIDs(body); !slices.Equal(got, insight.Evidence) {
		t.Fatalf("evidence round-trip = %v, want %v", got, insight.Evidence)
	}
	for _, want := range []string{
		"## Signal", "Source", "workflow", "priority:p1", "area:ci",
		"## Evidence", "https://github.com/o/r/actions/runs/1",
		"4bf92f3577b34da6a3ce929d0e0e4736", "branch", "a\\|b",
		"https://github.com/o/r/blob/main/docs/runbooks/error-to-insight.md",
		"configured tracker connector",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("body missing %q", want)
		}
	}
	if strings.Contains(body, "1GR-xxxx") {
		t.Errorf("body must not contain hardcoded 1GR-xxxx instruction")
	}
}

func TestInsightBodyWithoutOptionalSections(t *testing.T) {
	t.Parallel()
	insight := Insight{Fingerprint: "f", Component: ComponentControl, Signal: "ChefServerDown", Severity: SeverityCritical}
	body := insight.Body(RenderContext{})
	if !strings.Contains(body, "No direct evidence link") {
		t.Fatal("missing no-evidence fallback")
	}
	if strings.Contains(body, "Payload fields") {
		t.Fatal("empty fields rendered a table")
	}
	if !strings.Contains(body, "(docs/runbooks/observability.md)") {
		t.Fatal("relative runbook link missing")
	}
}

func TestInsightBodyNeutralizesCodeFence(t *testing.T) {
	t.Parallel()
	insight := sampleInsight()
	insight.Message = "panic ``` boom"
	if !strings.Contains(insight.Body(RenderContext{}), "'''") {
		t.Fatal("code fence in message not neutralized")
	}
}

func TestInsightComment(t *testing.T) {
	t.Parallel()
	insight := sampleInsight()
	comment := insight.Comment([]string{"workflow-run:1:job:4"}, RenderContext{RepoURL: "https://github.com/o/r"})
	if ParseFingerprint(comment) != "" {
		t.Fatal("comment must not carry a fingerprint marker")
	}
	if got := EvidenceIDs(comment); !slices.Equal(got, []string{"workflow-run:1:job:4"}) {
		t.Fatalf("comment evidence = %v", got)
	}
	if !strings.Contains(comment, "## Recurrence") || !strings.Contains(comment, "Occurrences in this batch") {
		t.Fatal("comment lacks recurrence summary")
	}
	if !strings.Contains(comment, "https://github.com/o/r/blob/main/docs/runbooks/error-to-insight.md") {
		t.Fatal("comment lacks runbook link")
	}
}

func TestParseFingerprintFallbacks(t *testing.T) {
	t.Parallel()
	if got := ParseFingerprint("nothing here"); got != "" {
		t.Fatalf("unexpected fingerprint %q", got)
	}
	if got := ParseFingerprint("[auto-insight abcdef0123456789] ci: x"); got != "abcdef0123456789" {
		t.Fatalf("title fallback = %q", got)
	}
	if got := ParseFingerprint("<!-- insight:fingerprint broken"); got != "" {
		t.Fatalf("unterminated marker = %q", got)
	}
	if got := EvidenceIDs("<!-- insight:evidence unterminated"); len(got) != 0 {
		t.Fatalf("unterminated evidence marker = %v", got)
	}
}

func TestFormatTime(t *testing.T) {
	t.Parallel()
	if got := formatTime(time.Time{}); got != "unknown" {
		t.Fatalf("zero time = %q", got)
	}
	if got := formatTime(time.Date(2026, 11, 29, 12, 0, 0, 0, time.FixedZone("x", 3600))); got != "2026-11-29T11:00:00Z" {
		t.Fatalf("formatted time = %q", got)
	}
}
