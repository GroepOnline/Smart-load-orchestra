package main

import (
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestPrivateModulesTrustedDependencyStageContracts(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)

	workflows := []struct {
		relPath        string
		downstreamJobs []string
	}{
		{
			relPath:        ".github/workflows/hygiene.yml",
			downstreamJobs: []string{"hygiene"},
		},
		{
			relPath:        ".github/workflows/verify.yml",
			downstreamJobs: []string{"native-amd64", "native-arm64", "verify-cluster", "verify-cluster-arm64"},
		},
		{
			relPath:        ".github/workflows/flaky-nightly.yml",
			downstreamJobs: []string{"flaky", "deps-tidy", "ilb-autoresearch"},
		},
		{
			relPath:        ".github/workflows/codeql.yml",
			downstreamJobs: []string{"analyze"},
		},
	}

	for _, wf := range workflows {
		t.Run(wf.relPath, func(t *testing.T) {
			t.Parallel()
			doc := loadYAMLMap(t, filepath.Join(root, wf.relPath))
			jobs := workflowJobs(t, doc)

			stageJob, ok := jobs["private-modules"]
			if !ok {
				t.Fatalf("%s missing trusted private-modules job", wf.relPath)
			}
			verifyPrivateModulesStageJob(t, wf.relPath, stageJob)

			for _, jobID := range wf.downstreamJobs {
				job, ok := jobs[jobID]
				if !ok {
					t.Fatalf("%s missing downstream job %q", wf.relPath, jobID)
				}
				verifyDownstreamPrivateModulesConsumer(t, wf.relPath, jobID, job)
			}
		})
	}
}

func verifyPrivateModulesStageJob(t *testing.T, relPath string, job map[string]any) {
	t.Helper()
	steps := jobSteps(t, job)

	checkout := findStepByUsesPrefix(t, steps, "actions/checkout@")
	withMap, _ := checkout["with"].(map[string]any)
	if persist, ok := withMap["persist-credentials"].(bool); !ok || persist {
		t.Errorf("%s private-modules checkout must set persist-credentials: false, got %#v", relPath, withMap["persist-credentials"])
	}
	sparse, _ := withMap["sparse-checkout"].(string)
	if !strings.Contains(sparse, "go.mod") || !strings.Contains(sparse, "go.sum") {
		t.Errorf("%s private-modules checkout must sparse-checkout only go.mod and go.sum, got %q", relPath, sparse)
	}

	downloadStep := workflowStepByName(t, job, "Download and verify private Go modules")
	runScript, _ := downloadStep["run"].(string)
	cmd := exec.Command("bash", "-n")
	cmd.Stdin = strings.NewReader(runScript)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Errorf("%s private-modules bash -n failed: %v\n%s", relPath, err, out)
	}
	for _, want := range []string{
		"go mod edit -json",
		"go mod download -json",
		"go mod verify",
		"GOWORK=off",
		"GIT_TERMINAL_PROMPT=0",
		"GROEPONLINE_GOPROXY",
		"GROEPONLINE_GO_MODULES_TOKEN",
	} {
		if !strings.Contains(runScript, want) {
			t.Errorf("%s private-modules script missing %q", relPath, want)
		}
	}

	upload := findStepByUsesPrefix(t, steps, "actions/upload-artifact@")
	uploadWith, _ := upload["with"].(map[string]any)
	if uploadWith["name"] != "private-go-modules" {
		t.Errorf("%s private-modules upload artifact name=%v, want private-go-modules", relPath, uploadWith["name"])
	}
}

func verifyDownstreamPrivateModulesConsumer(t *testing.T, relPath, jobID string, job map[string]any) {
	t.Helper()
	if !jobNeedsContains(job["needs"], "private-modules") {
		t.Errorf("%s job %q must depend on private-modules via needs", relPath, jobID)
	}

	steps := jobSteps(t, job)
	hasDownload := false
	hasProxyConfig := false
	for _, step := range steps {
		if uses, _ := step["uses"].(string); strings.HasPrefix(uses, "actions/download-artifact@") {
			if withMap, _ := step["with"].(map[string]any); withMap["name"] == "private-go-modules" {
				hasDownload = true
			}
		}
		if runScript, ok := step["run"].(string); ok {
			if strings.Contains(runScript, "GOPROXY=file://${RUNNER_TEMP}/private-mod-proxy,https://proxy.golang.org,direct") &&
				strings.Contains(runScript, "GONOPROXY=") &&
				strings.Contains(runScript, "GONOSUMDB=github.com/GroepOnline/*") &&
				strings.Contains(runScript, "GOWORK=off") {
				hasProxyConfig = true
			}
		}
		if envMap, ok := step["env"].(map[string]any); ok {
			for k, v := range envMap {
				if s, ok := v.(string); ok && (strings.Contains(s, "GROEPONLINE_GO_MODULES_TOKEN") || strings.Contains(s, "GROEPONLINE_GOPROXY_TOKEN")) {
					t.Errorf("%s downstream job %q step env %s must not receive private module credentials: %q", relPath, jobID, k, s)
				}
			}
		}
	}
	if !hasDownload {
		t.Errorf("%s downstream job %q missing actions/download-artifact for private-go-modules", relPath, jobID)
	}
	if !hasProxyConfig {
		t.Errorf("%s downstream job %q missing preverified file:// GOPROXY configuration", relPath, jobID)
	}
}

func jobNeedsContains(raw any, target string) bool {
	switch v := raw.(type) {
	case string:
		return v == target
	case []any:
		for _, item := range v {
			if s, ok := item.(string); ok && s == target {
				return true
			}
		}
	}
	return false
}
