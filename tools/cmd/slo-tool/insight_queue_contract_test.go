package main

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

func insightQueueKeys(value any) int {
	count := 0
	switch v := value.(type) {
	case map[string]any:
		for key, child := range v {
			if key == "queue" {
				count++
			}
			count += insightQueueKeys(child)
		}
	case []any:
		for _, child := range v {
			count += insightQueueKeys(child)
		}
	}
	return count
}

func jobNeedsIncludes(job map[string]any, target string) bool {
	switch needs := job["needs"].(type) {
	case string:
		return needs == target
	case []any:
		for _, item := range needs {
			if s, _ := item.(string); s == target {
				return true
			}
		}
	}
	return false
}

func jobHasStepName(job map[string]any, stepName string) bool {
	steps, _ := job["steps"].([]any)
	for _, raw := range steps {
		step, _ := raw.(map[string]any)
		if name, _ := step["name"].(string); name == stepName {
			return true
		}
	}
	return false
}

const canonicalInsightTriageIf = "!cancelled() && ((github.event_name != 'workflow_run' && needs.classify.result == 'skipped') || (github.event_name == 'workflow_run' && !(needs.classify.result == 'success' && needs.classify.outputs.sentinel_only == 'true') && github.event.workflow_run.head_repository.full_name == github.repository && (github.event.workflow_run.conclusion == 'failure' || github.event.workflow_run.conclusion == 'timed_out' || github.event.workflow_run.conclusion == 'startup_failure' || github.event.workflow_run.conclusion == 'action_required')))"

func normalizeActionsIf(expr string) string {
	return strings.Join(strings.Fields(expr), " ")
}

func validateInsightQueue(doc map[string]any) error {
	if _, ok := doc["concurrency"]; ok {
		return fmt.Errorf("workflow-level concurrency queues skipped events")
	}
	jobs, _ := doc["jobs"].(map[string]any)
	classify, _ := jobs["classify"].(map[string]any)
	if classify == nil {
		return fmt.Errorf("missing unqueued classify pre-job")
	}
	if _, ok := classify["concurrency"]; ok {
		return fmt.Errorf("classify pre-job must not acquire a concurrency group")
	}
	if !jobHasStepName(classify, "Classify draft verification sentinel") {
		return fmt.Errorf("classify pre-job must run sentinel classification")
	}
	outputs, _ := classify["outputs"].(map[string]any)
	if outputs["sentinel_only"] != "${{ steps.draft_sentinel.outputs.sentinel_only }}" {
		return fmt.Errorf("classify pre-job must export sentinel_only output")
	}

	triage, _ := jobs["triage"].(map[string]any)
	if triage == nil {
		return fmt.Errorf("missing triage job")
	}
	if !jobNeedsIncludes(triage, "classify") {
		return fmt.Errorf("triage must depend on classify")
	}
	if jobHasStepName(triage, "Classify draft verification sentinel") {
		return fmt.Errorf("sentinel classification must not run inside serialized triage job")
	}
	triageIf, _ := triage["if"].(string)
	if normalizeActionsIf(triageIf) != canonicalInsightTriageIf {
		return fmt.Errorf("triage must enforce canonical fail-open admission expression before acquiring concurrency")
	}
	c, _ := triage["concurrency"].(map[string]any)
	if len(c) != 3 || c["group"] != "error-to-insight" || c["queue"] != "max" || c["cancel-in-progress"] != false {
		return fmt.Errorf("triage requires exactly a non-cancelling bounded FIFO group")
	}
	if insightQueueKeys(doc) != 1 {
		return fmt.Errorf("unexpected second queue key in workflow")
	}
	return nil
}

func TestInsightQueueOnlySerializesEligibleJobs(t *testing.T) {
	t.Parallel()
	path := filepath.Join(repoRoot(t), ".github/workflows/error-to-insight.yml")
	if err := validateInsightQueue(loadYAMLMap(t, path)); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		mutate func(map[string]any, map[string]any, map[string]any)
	}{
		{"unsupported value", func(_, _, c map[string]any) { c["queue"] = "other" }},
		{"wrong type", func(_, _, c map[string]any) { c["queue"] = 100 }},
		{"single pending", func(_, _, c map[string]any) { c["queue"] = "single" }},
		{"interrupt active", func(_, _, c map[string]any) { c["cancel-in-progress"] = true }},
		{"missing key", func(_, _, c map[string]any) { delete(c, "queue") }},
		{"unknown key", func(_, _, c map[string]any) { c["ordering"] = "whatever" }},
		{"unexpected path", func(_, jobs, _ map[string]any) {
			jobs["other"] = map[string]any{"concurrency": map[string]any{"queue": "max"}}
		}},
		{"early global queue", func(doc, _, _ map[string]any) { doc["concurrency"] = "error-to-insight" }},
		{"classify shares concurrency", func(_, jobs, _ map[string]any) {
			jobs["classify"].(map[string]any)["concurrency"] = map[string]any{
				"group":              "error-to-insight",
				"cancel-in-progress": false,
			}
		}},
		{"missing classify job", func(_, jobs, _ map[string]any) { delete(jobs, "classify") }},
		{"classify missing sentinel output", func(_, jobs, _ map[string]any) {
			delete(jobs["classify"].(map[string]any), "outputs")
		}},
		{"triage missing needs classify", func(_, jobs, _ map[string]any) {
			delete(jobs["triage"].(map[string]any), "needs")
		}},
		{"triage missing sentinel guard", func(_, jobs, _ map[string]any) {
			jobs["triage"].(map[string]any)["if"] = "github.event_name != 'workflow_run'"
		}},
		{"triage fail-closed on classify failure", func(_, jobs, _ map[string]any) {
			triage := jobs["triage"].(map[string]any)
			triage["if"] = strings.Replace(
				triage["if"].(string),
				"!(needs.classify.result == 'success' && needs.classify.outputs.sentinel_only == 'true')",
				"needs.classify.result == 'success' && needs.classify.outputs.sentinel_only != 'true'",
				1,
			)
		}},
		{"triage bypassing OR branch", func(_, jobs, _ map[string]any) {
			triage := jobs["triage"].(map[string]any)
			triage["if"] = triage["if"].(string) + " || (github.event_name == 'workflow_run' && github.event.workflow_run.conclusion == 'failure')"
		}},
		{"classifier inside serialized triage", func(_, jobs, _ map[string]any) {
			triage := jobs["triage"].(map[string]any)
			steps := triage["steps"].([]any)
			triage["steps"] = append(steps, map[string]any{"name": "Classify draft verification sentinel"})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			doc := loadYAMLMap(t, path)
			jobs := doc["jobs"].(map[string]any)
			c := jobs["triage"].(map[string]any)["concurrency"].(map[string]any)
			tc.mutate(doc, jobs, c)
			if validateInsightQueue(doc) == nil {
				t.Fatal("invalid queue contract passed")
			}
		})
	}
}
