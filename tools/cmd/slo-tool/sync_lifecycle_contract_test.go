package main

import (
	"path/filepath"
	"strings"
	"testing"
)

func TestSyncLifecycleWorkflowContracts(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)

	// 1. sync-linear-notion.yml allows reruns and wires idempotency metadata + dynamic state vars.
	syncDoc := loadYAMLMap(t, filepath.Join(root, ".github/workflows/sync-linear-notion.yml"))
	syncJob := syncDoc["jobs"].(map[string]any)["sync"].(map[string]any)
	linearStep := workflowStepByID(t, syncJob, "linear")
	if linearIf, _ := linearStep["if"].(string); strings.Contains(linearIf, "github.run_attempt == 1") {
		t.Errorf("sync-linear-notion.yml linear step must allow reruns, got if=%q", linearIf)
	}
	linearEnv, _ := linearStep["env"].(map[string]any)
	for _, key := range []string{"EVENT_TYPE", "PR_STATE", "COMMIT_SHA", "IDEMPOTENCY_KEY", "LINEAR_STATE_IN_PROGRESS", "LINEAR_STATE_IN_REVIEW", "LINEAR_STATE_DONE"} {
		if _, ok := linearEnv[key]; !ok {
			t.Errorf("sync-linear-notion.yml linear step missing env %s", key)
		}
	}
	notionStep := workflowStepByID(t, syncJob, "notion")
	if notionIf, _ := notionStep["if"].(string); strings.Contains(notionIf, "github.run_attempt == 1") {
		t.Errorf("sync-linear-notion.yml notion step must allow reruns, got if=%q", notionIf)
	}
	notionEnv, _ := notionStep["env"].(map[string]any)
	if got, _ := notionEnv["IDEMPOTENCY_KEY"].(string); got != "${{ steps.meta.outputs.idempotency_key }}" {
		t.Errorf("sync-linear-notion.yml notion step IDEMPOTENCY_KEY=%q", got)
	}

	// 2. error-to-insight.yml routes triage dynamically to Linear via --tracker=linear.
	e2iDoc := loadYAMLMap(t, filepath.Join(root, ".github/workflows/error-to-insight.yml"))
	triageJob := e2iDoc["jobs"].(map[string]any)["triage"].(map[string]any)
	triageStep := workflowStepByName(t, triageJob, "Triage and sync issues")
	triageEnv, _ := triageStep["env"].(map[string]any)
	if got, _ := triageEnv["LINEAR_API_KEY"].(string); got != "${{ secrets.LINEAR_ACCESS_KEY || secrets.LINEAR_API_KEY }}" {
		t.Errorf("error-to-insight.yml Triage and sync issues must bind LINEAR_API_KEY, got %#v", triageEnv["LINEAR_API_KEY"])
	}
	for _, varKey := range []string{"LINEAR_TEAM_ID", "LINEAR_PROJECT_ID", "INSIGHT_CONNECTOR_CONFIG"} {
		if got, _ := triageEnv[varKey].(string); got != "${{ vars."+varKey+" }}" {
			t.Errorf("error-to-insight.yml Triage and sync issues must bind %s dynamically, got %#v", varKey, triageEnv[varKey])
		}
	}
	triageRun, _ := triageStep["run"].(string)
	for _, want := range []string{"--tracker=linear", "--token-env LINEAR_API_KEY", "--connector-config", "--linear-team-id", "--linear-project-id"} {
		if !strings.Contains(triageRun, want) {
			t.Errorf("error-to-insight.yml Triage and sync issues run script missing %q", want)
		}
	}

	// 3. release.yml invokes post-promotion release sync after promote-production.
	relDoc := loadYAMLMap(t, filepath.Join(root, ".github/workflows/release.yml"))
	relSyncJob, _ := relDoc["jobs"].(map[string]any)["sync-release-linear-notion"].(map[string]any)
	if relSyncJob == nil {
		t.Fatal("release.yml missing sync-release-linear-notion job")
	}
	for _, need := range []string{"publish-github-release", "publish-oci-image", "promote-production"} {
		if !jobNeedsIncludes(relSyncJob, need) {
			t.Errorf("release.yml sync-release-linear-notion must depend on %s", need)
		}
	}
}

func isAllowedErrorToInsightSecret(jobName, stepName, key string, allowedGH map[string]bool) bool {
	if jobName == "triage" && stepName == "Collect error events" && (key == "SENTRY_AUTH_TOKEN" || key == "GH_TOKEN") {
		return true
	}
	if jobName == "triage" && stepName == "Triage and sync issues" && key == "LINEAR_API_KEY" {
		return true
	}
	return allowedGH[stepName] && key == "GH_TOKEN"
}
