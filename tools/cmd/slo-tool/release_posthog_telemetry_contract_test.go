package main

import (
	"slices"
	"strings"
	"testing"
)

func TestReleaseWorkflowPostHogTelemetryContract(t *testing.T) {
	t.Parallel()
	wf := loadWorkflowMap(t, ".github/workflows/release.yml")
	jobs := workflowJobs(t, wf)

	gotJobIDs := make([]string, 0, len(jobs))
	for id := range jobs {
		gotJobIDs = append(gotJobIDs, id)
	}
	slices.Sort(gotJobIDs)
	wantJobIDs := []string{
		"notify-posthog-release",
		"promote-production",
		"publish-github-release",
		"publish-oci-image",
		"publish-sdks",
		"stage-m4-release",
		"sync-release-linear-notion",
		"validate-and-build",
	}
	if !slices.Equal(gotJobIDs, wantJobIDs) {
		t.Fatalf("release.yml jobs=%v, want exact set %v", gotJobIDs, wantJobIDs)
	}

	syncJob := jobs["sync-release-linear-notion"]
	if !isSLORunner(syncJob["runs-on"], false) {
		t.Errorf("sync-release-linear-notion runs-on=%#v, want self-hosted ARM64 labels", syncJob["runs-on"])
	}
	syncNeedsRaw, _ := syncJob["needs"].([]any)
	syncNeeds := make([]string, 0, len(syncNeedsRaw))
	for _, n := range syncNeedsRaw {
		if s, ok := n.(string); ok {
			syncNeeds = append(syncNeeds, s)
		}
	}
	wantSyncNeeds := []string{"validate-and-build", "publish-github-release", "publish-oci-image", "promote-production"}
	if !slices.Equal(syncNeeds, wantSyncNeeds) {
		t.Errorf("sync-release-linear-notion needs=%v, want %v", syncNeeds, wantSyncNeeds)
	}
	syncLinearStep := findStep(t, jobSteps(t, syncJob), "Sync release comment and Done state to Linear")
	syncLinearEnv, _ := syncLinearStep["env"].(map[string]any)
	if syncLinearEnv["RELEASE_PROMOTED"] != "true" {
		t.Errorf("sync-release-linear-notion linear step must set RELEASE_PROMOTED=true, got %#v", syncLinearEnv["RELEASE_PROMOTED"])
	}
	if got, _ := syncLinearEnv["LINEAR_STATE_DONE"].(string); !strings.Contains(got, "vars.LINEAR_STATE_DONE") {
		t.Errorf("sync-release-linear-notion linear step must bind LINEAR_STATE_DONE dynamically, got %#v", syncLinearEnv["LINEAR_STATE_DONE"])
	}

	job := jobs["notify-posthog-release"]
	if !isSLORunner(job["runs-on"], false) {
		t.Errorf("notify-posthog-release runs-on=%#v, want self-hosted ARM64 labels", job["runs-on"])
	}
	if perms, ok := job["permissions"].(map[string]any); !ok || len(perms) != 0 {
		t.Errorf("notify-posthog-release permissions=%#v, want empty map", job["permissions"])
	}
	if timeout, ok := job["timeout-minutes"].(int); !ok || timeout <= 0 || timeout > 5 {
		t.Errorf("notify-posthog-release timeout-minutes=%#v, want positive <= 5", job["timeout-minutes"])
	}

	rawNeeds, _ := job["needs"].([]any)
	gotNeeds := make([]string, 0, len(rawNeeds))
	for _, n := range rawNeeds {
		if s, ok := n.(string); ok {
			gotNeeds = append(gotNeeds, s)
		}
	}
	wantNeeds := []string{"validate-and-build", "publish-github-release", "publish-oci-image"}
	if !slices.Equal(gotNeeds, wantNeeds) {
		t.Errorf("notify-posthog-release needs=%v, want %v", gotNeeds, wantNeeds)
	}

	step := findStep(t, jobSteps(t, job), "Emit ci_release_published to PostHog webhook")
	if cont, ok := step["continue-on-error"].(bool); !ok || !cont {
		t.Errorf("notify-posthog-release step continue-on-error=%#v, want true", step["continue-on-error"])
	}
	runScript, _ := step["run"].(string)
	for _, want := range []string{
		`if [ -z "$POSTHOG_RELEASE_WEBHOOK_URL" ]; then`,
		`--arg event "ci_release_published"`,
		`--retry 3`,
		`--connect-timeout 10`,
		`--max-time 30`,
	} {
		if !strings.Contains(runScript, want) {
			t.Errorf("notify-posthog-release run script missing %q", want)
		}
	}
}
