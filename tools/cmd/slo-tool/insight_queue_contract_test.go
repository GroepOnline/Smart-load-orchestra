package main

import (
	"path/filepath"
	"testing"
)

func TestInsightQueueOnlySerializesEligibleJobs(t *testing.T) {
	t.Parallel()
	doc := loadYAMLMap(t, filepath.Join(repoRoot(t), ".github/workflows/error-to-insight.yml"))
	jobs, _ := doc["jobs"].(map[string]any)
	triageJob, _ := jobs["triage"].(map[string]any)
	// Run-level concurrency is applied even to completions that later skip triage.
	// Keep the single issue writer, but never let a healthy workflow evict an incident.
	if _, ok := doc["concurrency"]; ok {
		t.Error("workflow-level concurrency lets unrelated completions replace pending incident work")
	}
	concurrency, _ := triageJob["concurrency"].(map[string]any)
	if concurrency["group"] != "error-to-insight" || concurrency["queue"] != "max" {
		t.Errorf("eligible triage jobs must serialize with bounded FIFO queuing, got %#v", concurrency)
	}
	if cancel, ok := concurrency["cancel-in-progress"].(bool); !ok || cancel {
		t.Error("eligible incident jobs must not interrupt an active writer")
	}
}
