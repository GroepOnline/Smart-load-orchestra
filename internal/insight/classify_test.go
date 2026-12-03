package insight

import (
	"slices"
	"testing"
)

func TestInferComponent(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		event Event
		want  string
	}{
		{"explicit known", Event{Component: "valkey"}, ComponentStorage},
		{"explicit alias", Event{Component: "chef-server"}, ComponentControl},
		{"unknown explicit falls back to text", Event{Component: "mystery", Message: "runner lease expired"}, ComponentNode},
		{"storage keyword", Event{Message: "NOSCRIPT after SCRIPT FLUSH"}, ComponentStorage},
		{"node keyword", Event{Message: "heartbeat missed for runner"}, ComponentNode},
		{"ilb keyword", Event{Message: "score_micro drift in detmath"}, ComponentILB},
		{"deps keyword", Event{Message: "govulncheck reports CVE-2026-1"}, ComponentDeps},
		{"ci keyword", Event{Message: "Hygiene Gates workflow failed"}, ComponentCI},
		{"telemetry keyword", Event{Message: "prometheus readiness check failed"}, ComponentTelemetry},
		{"default", Event{Message: "panic in handler"}, ComponentControl},
	}
	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			if got := inferComponent(test.event); got != test.want {
				t.Fatalf("inferComponent() = %q, want %q", got, test.want)
			}
		})
	}
}

func TestNormalizeComponent(t *testing.T) {
	t.Parallel()
	if got := normalizeComponent("  VALKEY "); got != ComponentStorage {
		t.Fatalf("normalizeComponent = %q", got)
	}
	if got := normalizeComponent("unknown"); got != "" {
		t.Fatalf("unknown component = %q, want empty", got)
	}
}

func TestPriorityAndAreaLabels(t *testing.T) {
	t.Parallel()
	tests := []struct {
		insight  Insight
		priority string
		area     string
	}{
		{Insight{Severity: SeverityCritical, Source: SourceAlert, Component: ComponentControl}, "priority:p0", "area:control"},
		{Insight{Severity: SeverityError, Source: SourceWorkflow, Component: ComponentCI}, "priority:p1", "area:ci"},
		{Insight{Severity: SeverityError, Source: SourceSentry, Component: ComponentNode}, "priority:p1", "area:node"},
		{Insight{Severity: SeverityError, Source: SourceLog, Component: ComponentStorage}, "priority:p2", "area:storage"},
		{Insight{Severity: SeverityWarning, Source: SourceAlert, Component: ComponentILB}, "priority:p2", "area:ilb"},
		{Insight{Severity: SeverityInfo, Source: SourceLog, Component: ComponentDeps}, "priority:p3", "area:deps"},
		{Insight{Severity: SeverityInfo, Source: SourceLog, Component: ComponentTelemetry}, "priority:p3", "area:telemetry"},
		{Insight{Severity: SeverityInfo, Source: SourceLog, Component: "other"}, "priority:p3", "area:control"},
	}
	for _, test := range tests {
		if got := test.insight.PriorityLabel(); got != test.priority {
			t.Errorf("%+v priority = %q, want %q", test.insight, got, test.priority)
		}
		if got := test.insight.AreaLabel(); got != test.area {
			t.Errorf("%+v area = %q, want %q", test.insight, got, test.area)
		}
	}
}

func TestRunbookSelection(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		insight Insight
		want    string
	}{
		{"noscript", Insight{Signal: "NOSCRIPT"}, RunbookScriptFlush},
		{"dlq", Insight{Message: "webhook DLQ growing"}, RunbookDLQ},
		{"fence", Insight{Message: "lease fence mismatch"}, RunbookZombieFence},
		{"valkey", Insight{Message: "valkey failover"}, RunbookValkey},
		{"break glass", Insight{Message: "bootstrap OIDC lost"}, RunbookTier0},
		{"storage default", Insight{Component: ComponentStorage}, RunbookValkey},
		{"node default", Insight{Component: ComponentNode}, RunbookZombieFence},
		{"ci default", Insight{Component: ComponentCI}, RunbookPipeline},
		{"deps default", Insight{Component: ComponentDeps}, RunbookPipeline},
		{"control default", Insight{Component: ComponentControl}, RunbookObservability},
		{"telemetry default", Insight{Component: ComponentTelemetry}, RunbookObservability},
	}
	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			if got := test.insight.Runbook(); got != test.want {
				t.Fatalf("Runbook() = %q, want %q", got, test.want)
			}
		})
	}
}

func TestLabels(t *testing.T) {
	t.Parallel()
	insight := Insight{Severity: SeverityError, Source: SourceWorkflow, Component: ComponentCI}
	got := insight.Labels([]string{"type:bug", "area:ci", "custom", "  "})
	want := []string{"insight:auto", "type:bug", "priority:p1", "area:ci", "custom"}
	if !slices.Equal(got, want) {
		t.Fatalf("Labels() = %v, want %v", got, want)
	}
}
