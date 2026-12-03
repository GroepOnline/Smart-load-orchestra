package insight

import (
	"strings"
)

// Component names used in issue titles, area labels and runbook selection.
const (
	ComponentControl   = "control"
	ComponentNode      = "node"
	ComponentTelemetry = "telemetry"
	ComponentILB       = "ilb"
	ComponentStorage   = "storage"
	ComponentCI        = "ci"
	ComponentDeps      = "deps"
)

// Runbook files live in docs/runbooks and are linked from every issue.
const (
	RunbookObservability = "observability.md"
	RunbookTier0         = "tier0-break-glass.md"
	RunbookValkey        = "valkey-failover.md"
	RunbookScriptFlush   = "script-flush-recovery.md"
	RunbookDLQ           = "dlq-503-replay.md"
	RunbookZombieFence   = "zombie-fence-takeover.md"
	RunbookPipeline      = "error-to-insight.md"
)

var knownComponents = map[string]string{
	ComponentControl:   ComponentControl,
	ComponentNode:      ComponentNode,
	ComponentTelemetry: ComponentTelemetry,
	ComponentILB:       ComponentILB,
	ComponentStorage:   ComponentStorage,
	ComponentCI:        ComponentCI,
	ComponentDeps:      ComponentDeps,
	"chef-server":      ComponentControl,
	"server":           ComponentControl,
	"bridge":           ComponentControl,
	"runner":           ComponentNode,
	"valkey":           ComponentStorage,
	"redis":            ComponentStorage,
	"hygiene":          ComponentCI,
}

// componentKeywords maps text fragments to an ownership area. Order matters:
// the most specific subsystem wins.
var componentKeywords = []struct {
	component string
	keywords  []string
}{
	{ComponentStorage, []string{"valkey", "redis", "noscript", "lua", "aof", "script flush", "durabilitypin"}},
	{ComponentNode, []string{"fence", "lease", "heartbeat", "zombie", "self-fenc", "runner", "plane-2", "plane 2"}},
	{ComponentILB, []string{"ilb", "scorepool", "score_pool", "score_micro", "ewma", "ucb1", "pool ranking", "detmath"}},
	{ComponentDeps, []string{"govulncheck", "dependency", "go.mod", "go.sum", "dependabot", "cve-"}},
	{ComponentCI, []string{"verify", "hygiene", "nightly", "workflow", "github actions", "release artifact", "flaky", "test sweep"}},
	{ComponentTelemetry, []string{"telemetry", "prometheus", "alertmanager", "sentry", "opentelemetry", "otlp", "metrics", "readiness", "healthz", "trace_id"}},
}

// inferComponent derives an ownership area from the event text.
func inferComponent(event Event) string {
	if event.Component != "" {
		if component, ok := knownComponents[strings.ToLower(event.Component)]; ok {
			return component
		}
	}
	text := strings.ToLower(event.Signal + " " + event.Message + " " + strings.Join(fieldValues(event.Fields), " "))
	for _, rule := range componentKeywords {
		for _, keyword := range rule.keywords {
			if strings.Contains(text, keyword) {
				return rule.component
			}
		}
	}
	return ComponentControl
}

func normalizeComponent(component string) string {
	component = strings.ToLower(strings.TrimSpace(component))
	if known, ok := knownComponents[component]; ok {
		return known
	}
	return ""
}

func fieldValues(fields map[string]string) []string {
	values := make([]string, 0, len(fields))
	for key, value := range fields {
		values = append(values, key+"="+value)
	}
	return values
}

// PriorityLabel maps severity and source to the repository's priority taxonomy.
func (i Insight) PriorityLabel() string {
	switch i.Severity {
	case SeverityCritical:
		return "priority:p0"
	case SeverityError:
		if i.Source == SourceWorkflow || i.Source == SourceSentry {
			return "priority:p1"
		}
		return "priority:p2"
	case SeverityWarning:
		return "priority:p2"
	default:
		return "priority:p3"
	}
}

// AreaLabel returns the `area:*` label for the owning component.
func (i Insight) AreaLabel() string {
	switch i.Component {
	case ComponentNode:
		return "area:node"
	case ComponentTelemetry:
		return "area:telemetry"
	case ComponentILB:
		return "area:ilb"
	case ComponentStorage:
		return "area:storage"
	case ComponentCI:
		return "area:ci"
	case ComponentDeps:
		return "area:deps"
	default:
		return "area:control"
	}
}

// Runbook returns the most specific existing runbook for this insight.
func (i Insight) Runbook() string {
	text := strings.ToLower(i.Signal + " " + i.Message + " " + strings.Join(fieldValues(i.Fields), " "))
	switch {
	case containsAny(text, "noscript", "script flush"):
		return RunbookScriptFlush
	case containsAny(text, "dlq", "webhook"):
		return RunbookDLQ
	case containsAny(text, "fence", "lease", "heartbeat", "zombie"):
		return RunbookZombieFence
	case containsAny(text, "valkey", "redis", "aof", "failover"):
		return RunbookValkey
	case containsAny(text, "break-glass", "break glass", "bootstrap", "oidc", "jwks"):
		return RunbookTier0
	}
	switch i.Component {
	case ComponentStorage:
		return RunbookValkey
	case ComponentNode:
		return RunbookZombieFence
	case ComponentCI, ComponentDeps:
		return RunbookPipeline
	default:
		return RunbookObservability
	}
}

func containsAny(text string, fragments ...string) bool {
	for _, fragment := range fragments {
		if strings.Contains(text, fragment) {
			return true
		}
	}
	return false
}

// Labels returns the deduplicated label set for a new issue.
func (i Insight) Labels(extra []string) []string {
	labels := []string{"insight:auto", "type:bug", i.PriorityLabel(), i.AreaLabel()}
	for _, label := range extra {
		label = strings.TrimSpace(label)
		if label != "" {
			labels = appendUnique(labels, label, 20)
		}
	}
	return labels
}
