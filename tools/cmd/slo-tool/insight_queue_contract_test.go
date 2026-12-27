package main

import (
	"fmt"
	"path/filepath"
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

func validateInsightQueue(doc map[string]any) error {
	if _, ok := doc["concurrency"]; ok {
		return fmt.Errorf("workflow-level concurrency queues skipped events")
	}
	jobs, _ := doc["jobs"].(map[string]any)
	job, _ := jobs["triage"].(map[string]any)
	c, _ := job["concurrency"].(map[string]any)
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
