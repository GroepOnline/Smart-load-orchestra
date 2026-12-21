package main

import (
	"path/filepath"
	"strings"
	"testing"
)

func TestNightlyFlakyWorkflowInstallsToolingLintersBeforeTests(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	workflow := loadYAMLMap(t, filepath.Join(root, ".github", "workflows", "flaky-nightly.yml"))

	jobs, ok := workflow["jobs"].(map[string]any)
	if !ok {
		t.Fatal("flaky-nightly.yml missing jobs map")
	}
	flakyJob, ok := jobs["flaky"].(map[string]any)
	if !ok {
		t.Fatal("flaky-nightly.yml missing jobs.flaky")
	}
	steps, ok := flakyJob["steps"].([]any)
	if !ok {
		t.Fatal("flaky-nightly.yml missing jobs.flaky.steps")
	}

	usesIndices := make(map[string]int)
	sweepIdx := -1
	perfIdx := -1
	for idx, raw := range steps {
		step, _ := raw.(map[string]any)
		if uses, ok := step["uses"].(string); ok {
			usesIndices[uses] = idx
		}
		if sweepIdx == -1 && step["id"] == "sweep" {
			sweepIdx = idx
		}
		if run, ok := step["run"].(string); ok && perfIdx == -1 && strings.Contains(run, "tools/test-perf-report.sh") {
			perfIdx = idx
		}
	}

	if sweepIdx == -1 {
		t.Fatal("flaky-nightly.yml missing step with id=sweep")
	}
	if perfIdx == -1 {
		t.Fatal("flaky-nightly.yml missing step running tools/test-perf-report.sh")
	}

	for _, action := range []string{
		"./.github/actions/test-python",
		"./.github/actions/install-tooling-linters",
	} {
		actionIdx, exists := usesIndices[action]
		if !exists {
			t.Fatalf("flaky-nightly.yml missing step using %s", action)
		}
		if actionIdx >= sweepIdx {
			t.Errorf("expected %s (idx %d) before sweep step (idx %d)", action, actionIdx, sweepIdx)
		}
		if actionIdx >= perfIdx {
			t.Errorf("expected %s (idx %d) before perf step (idx %d)", action, actionIdx, perfIdx)
		}
	}
}
