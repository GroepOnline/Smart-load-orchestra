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

func TestNightlyILBAutoresearchLedgerArtifactsAreRefScoped(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	workflow := loadYAMLMap(t, filepath.Join(root, ".github", "workflows", "flaky-nightly.yml"))

	jobs, ok := workflow["jobs"].(map[string]any)
	if !ok {
		t.Fatal("flaky-nightly.yml missing jobs map")
	}
	job, ok := jobs["ilb-autoresearch"].(map[string]any)
	if !ok {
		t.Fatal("flaky-nightly.yml missing jobs.ilb-autoresearch")
	}
	steps, ok := job["steps"].([]any)
	if !ok {
		t.Fatal("flaky-nightly.yml missing jobs.ilb-autoresearch.steps")
	}

	var sawScope, sawResolve, sawRestore, sawUpload bool
	for _, raw := range steps {
		step, _ := raw.(map[string]any)
		id, _ := step["id"].(string)
		name, _ := step["name"].(string)
		runCmd, _ := step["run"].(string)
		withMap, _ := step["with"].(map[string]any)
		ifCond, _ := step["if"].(string)

		switch {
		case id == "ledger_scope":
			sawScope = true
			if !strings.Contains(runCmd, "GITHUB_REF_NAME") || !strings.Contains(runCmd, "GITHUB_REF") {
				t.Fatalf("ledger_scope must derive artifact name from ref, got %q", runCmd)
			}
		case id == "prior_ledger":
			sawResolve = true
			if !strings.Contains(runCmd, "head_branch == env.GITHUB_REF_NAME") {
				t.Fatalf("prior_ledger lookup must filter by head_branch == env.GITHUB_REF_NAME, got %q", runCmd)
			}
		case name == "Restore prior ledger artifact":
			sawRestore = true
			if artName, _ := withMap["name"].(string); artName != "${{ steps.ledger_scope.outputs.artifact_name }}" {
				t.Fatalf("restore artifact name must use ref-scoped ledger_scope output, got %q", artName)
			}
		case name == "Upload updated ledger artifact":
			sawUpload = true
			if artName, _ := withMap["name"].(string); artName != "${{ steps.ledger_scope.outputs.artifact_name }}" {
				t.Fatalf("upload artifact name must use ref-scoped ledger_scope output, got %q", artName)
			}
			if strings.Contains(ifCond, "failure") || !strings.Contains(ifCond, "steps.autoresearch.outcome == 'success'") {
				t.Fatalf("upload step must only run on autoresearch success, got if=%q", ifCond)
			}
		}
	}

	if !sawScope || !sawResolve || !sawRestore || !sawUpload {
		t.Fatalf("missing expected ilb-autoresearch steps: scope=%t resolve=%t restore=%t upload=%t",
			sawScope, sawResolve, sawRestore, sawUpload)
	}
}
