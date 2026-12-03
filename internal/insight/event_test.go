package insight

import (
	"strings"
	"testing"
	"time"
)

func TestNormalizeRemovesVolatileTokens(t *testing.T) {
	t.Parallel()
	input := "FAILED 3f2504e0-4f89-11d3-9a0c-0305e82c3301 " +
		"01ARZ3NDEKTSV4RRFFQ69G5FAV deadbeefdeadbeefdeadbeef 10.20.30.40 " +
		"at 2026-11-29T10:00:00Z ptr 0xc0001234 internal/insight/parse.go:42 rev-17"
	got := Normalize(input)
	want := "failed <uuid> <ulid> <hex> <ip> at <timestamp> ptr <ptr> internal/insight/parse.go:<line> rev-<n>"
	if got != want {
		t.Fatalf("Normalize() = %q, want %q", got, want)
	}
}

func TestNormalizeEmpty(t *testing.T) {
	t.Parallel()
	if got := Normalize("   "); got != "" {
		t.Fatalf("Normalize(blank) = %q, want empty", got)
	}
}

func TestFingerprintIgnoresOccurrenceMetadata(t *testing.T) {
	t.Parallel()
	first := Event{
		Source:     SourceLog,
		ID:         "first",
		Signal:     "node-plane",
		Message:    "claim attempt failed for job 01ARZ3NDEKTSV4RRFFQ69G5FAV",
		Link:       "https://example.test/one",
		OccurredAt: time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC),
	}
	second := Event{
		Source:     SourceLog,
		ID:         "second",
		Signal:     "node-plane",
		Message:    "claim attempt failed for job 01ARZ3NDEKTSV4RRFFQ69G5FAW",
		Link:       "https://example.test/two",
		OccurredAt: time.Date(2026, 11, 29, 11, 0, 0, 0, time.UTC),
	}
	if Fingerprint(first) != Fingerprint(second) {
		t.Fatalf("fingerprints differ for the same normalized failure")
	}
	second.Message = "renew lease failed"
	if Fingerprint(first) == Fingerprint(second) {
		t.Fatalf("fingerprints collide for different failures")
	}
}

func TestFingerprintUsesSourceAndComponent(t *testing.T) {
	t.Parallel()
	base := Event{Source: SourceLog, Signal: "runner", Message: "lease expired"}
	otherSource := base
	otherSource.Source = SourceSentry
	otherComponent := base
	otherComponent.Component = ComponentStorage
	if Fingerprint(base) == Fingerprint(otherSource) {
		t.Fatal("source must contribute to the fingerprint")
	}
	if Fingerprint(base) == Fingerprint(otherComponent) {
		t.Fatal("component must contribute to the fingerprint")
	}
}

func TestEvidenceIDSanitizesMarkerUnsafeProviderIDs(t *testing.T) {
	t.Parallel()
	event := Event{Source: SourceAlert, Signal: "alert", ID: "provider -->\ninjected"}
	id := event.EvidenceID()
	if strings.Contains(id, "-->") || strings.ContainsAny(id, "\r\n\t ") || len(id) > 160 {
		t.Fatalf("unsafe evidence id %q", id)
	}
	if id == event.ID {
		t.Fatal("marker-unsafe provider id passed through unchanged")
	}
}

func TestBuildDropsInvalidOrOversizedLinks(t *testing.T) {
	t.Parallel()
	events, err := Build([]Event{{
		Source: SourceAlert,
		Signal: "alert",
		Link:   "notaurl",
	}})
	if err != nil {
		t.Fatal(err)
	}
	if len(events[0].Links) != 0 {
		t.Fatalf("invalid link retained: %v", events[0].Links)
	}
}

func TestTruncateRunes(t *testing.T) {
	t.Parallel()
	tests := []struct {
		input string
		limit int
		want  string
	}{
		{"abcdef", 10, "abcdef"},
		{"abcdef", 5, "ab..."},
		{"abcdef", 3, "abc"},
		{"abcdef", 0, ""},
		{"a\n b", 10, "a b"},
	}
	for _, test := range tests {
		if got := truncateRunes(test.input, test.limit); got != test.want {
			t.Errorf("truncateRunes(%q, %d) = %q, want %q", test.input, test.limit, got, test.want)
		}
	}
}

func TestSeverityStringAndParse(t *testing.T) {
	t.Parallel()
	tests := []struct {
		raw  string
		want Severity
	}{
		{"fatal", SeverityCritical},
		{"PANIC", SeverityCritical},
		{"error", SeverityError},
		{"high", SeverityError},
		{"warning", SeverityWarning},
		{"info", SeverityInfo},
		{"", SeverityInfo},
	}
	for _, test := range tests {
		if got := ParseSeverity(test.raw); got != test.want {
			t.Errorf("ParseSeverity(%q) = %v, want %v", test.raw, got, test.want)
		}
	}
	names := map[Severity]string{
		SeverityInfo: "info", SeverityWarning: "warning",
		SeverityError: "error", SeverityCritical: "critical",
	}
	for severity, want := range names {
		if got := severity.String(); got != want {
			t.Errorf("Severity(%d).String() = %q, want %q", severity, got, want)
		}
	}
}

func TestEventValidate(t *testing.T) {
	t.Parallel()
	if err := (Event{Source: SourceLog, Message: "boom"}).Validate(); err != nil {
		t.Fatalf("valid event rejected: %v", err)
	}
	if err := (Event{Source: SourceLog}).Validate(); err == nil {
		t.Fatal("event without signal or message accepted")
	}
	if err := (Event{Source: "pager", Signal: "x"}).Validate(); err == nil {
		t.Fatal("unknown source accepted")
	}
}

func TestEvidenceID(t *testing.T) {
	t.Parallel()
	explicit := Event{Source: SourceSentry, ID: "sentry:42"}
	if got := explicit.EvidenceID(); got != "sentry:42" {
		t.Fatalf("explicit evidence ID = %q", got)
	}
	base := Event{Source: SourceLog, Signal: "s", Message: "m", Link: "https://x"}
	derived := base.EvidenceID()
	if len(derived) != 16 || strings.ContainsAny(derived, "GHIJKLMNOPQRSTUVWXYZ") {
		t.Fatalf("derived evidence ID %q is not a 16-char lowercase hex digest", derived)
	}
	changed := base
	changed.Link = "https://y"
	if changed.EvidenceID() == derived {
		t.Fatal("derived evidence ID must include the evidence link")
	}
}

func TestBuildAggregatesRecurrences(t *testing.T) {
	t.Parallel()
	first := time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC)
	last := first.Add(2 * time.Hour)
	events := []Event{
		{Source: SourceLog, ID: "a", Signal: "runner", Message: "lease expired", Severity: SeverityWarning, OccurredAt: first, Link: "https://one", TraceID: "t1", Fields: map[string]string{"node": "n1", "secret": "x"}},
		{Source: SourceLog, ID: "b", Signal: "runner", Message: "lease expired", Severity: SeverityError, OccurredAt: last, Link: "https://two", TraceID: "t2", Count: 3, Fields: map[string]string{"node": "n2"}},
		{Source: SourceLog, ID: "b", Signal: "runner", Message: "lease expired", Severity: SeverityError, OccurredAt: last, Link: "https://two"},
		{Source: SourceAlert, ID: "c", Signal: "ChefServerDown", Message: "server down", Severity: SeverityCritical, OccurredAt: last},
	}
	insights, err := Build(events)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if len(insights) != 2 {
		t.Fatalf("got %d insights, want 2", len(insights))
	}
	if insights[0].Signal != "ChefServerDown" {
		t.Fatalf("critical insight not first: %+v", insights[0])
	}
	runner := insights[1]
	if runner.Count != 4 {
		t.Fatalf("count = %d, want 4 (duplicate evidence ignored)", runner.Count)
	}
	if !runner.FirstSeen.Equal(first) || !runner.LastSeen.Equal(last) {
		t.Fatalf("time range = %v..%v", runner.FirstSeen, runner.LastSeen)
	}
	if runner.Severity != SeverityError {
		t.Fatalf("severity = %v, want error", runner.Severity)
	}
	if len(runner.Links) != 2 || len(runner.TraceIDs) != 2 {
		t.Fatalf("links=%v traces=%v", runner.Links, runner.TraceIDs)
	}
	if runner.Fields["node"] != "n1" {
		t.Fatalf("fields = %v", runner.Fields)
	}
	if runner.Component != ComponentNode {
		t.Fatalf("component = %q, want node", runner.Component)
	}
	if len(runner.Evidence) != 2 {
		t.Fatalf("evidence = %v, want two distinct IDs", runner.Evidence)
	}
}

func TestBuildRejectsInvalidEvent(t *testing.T) {
	t.Parallel()
	if _, err := Build([]Event{{Source: "bogus", Signal: "x"}}); err == nil {
		t.Fatal("Build accepted an invalid event")
	}
}

func TestBuildEmpty(t *testing.T) {
	t.Parallel()
	insights, err := Build(nil)
	if err != nil || len(insights) != 0 {
		t.Fatalf("Build(nil) = %v, %v", insights, err)
	}
}

func TestBuildCapsLinksAndTraces(t *testing.T) {
	t.Parallel()
	events := make([]Event, 0, 10)
	for index := 0; index < 10; index++ {
		events = append(events, Event{
			Source: SourceLog, ID: string(rune('a' + index)), Signal: "s", Message: "m",
			Link: "https://example.test/" + string(rune('a'+index)), TraceID: "t" + string(rune('a'+index)),
		})
	}
	insights, err := Build(events)
	if err != nil {
		t.Fatal(err)
	}
	if len(insights) != 1 || len(insights[0].Links) != maxLinks || len(insights[0].TraceIDs) != maxTraceIDs {
		t.Fatalf("caps not applied: links=%d traces=%d", len(insights[0].Links), len(insights[0].TraceIDs))
	}
}
