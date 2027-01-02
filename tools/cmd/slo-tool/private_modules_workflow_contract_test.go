package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

var privateModulesWorkflows = []struct {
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

func TestPrivateModulesTrustedDependencyStageContracts(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)

	for _, wf := range privateModulesWorkflows {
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

func TestPrivateModulesStagingScriptManifestRegression(t *testing.T) {
	t.Parallel()
	if _, err := exec.LookPath("jq"); err != nil {
		t.Fatalf("jq is required to run private-modules manifest regression: %v", err)
	}
	root := repoRoot(t)

	for _, wf := range privateModulesWorkflows {
		t.Run(wf.relPath, func(t *testing.T) {
			t.Parallel()
			script := extractPrivateModulesStageScript(t, filepath.Join(root, wf.relPath))
			runPrivateModulesManifestCases(t, script)
		})
	}
}

func extractPrivateModulesStageScript(t *testing.T, absPath string) string {
	t.Helper()
	doc := loadYAMLMap(t, absPath)
	jobs := workflowJobs(t, doc)
	stageJob, ok := jobs["private-modules"]
	if !ok {
		t.Fatalf("%s missing private-modules job", absPath)
	}
	downloadStep := workflowStepByName(t, stageJob, "Download and verify private Go modules")
	runScript, ok := downloadStep["run"].(string)
	if !ok || strings.TrimSpace(runScript) == "" {
		t.Fatalf("%s private-modules Download step missing run script", absPath)
	}
	return runScript
}

type manifestRegressionCase struct {
	name             string
	goMod            string
	goSum            string
	wantExitZero     bool
	wantOutputSubstr []string
	wantProxyEntries []string
}

func runPrivateModulesManifestCases(t *testing.T, script string) {
	t.Helper()
	cases := []manifestRegressionCase{
		{
			name:         "malformed_gomod_fails_closed",
			goMod:        "module example.com/broken\n\ngo 1.27.5\nrequire (\n",
			wantExitZero: false,
		},
		{
			name:             "valid_empty_writes_visible_marker",
			goMod:            "module example.com/empty\n\ngo 1.27.5\n",
			wantExitZero:     true,
			wantOutputSubstr: []string{"skipping private module staging"},
			wantProxyEntries: []string{"EMPTY_PROXY"},
		},
		{
			name: "forbidden_replace_fails_closed",
			goMod: strings.Join([]string{
				"module example.com/replaced",
				"",
				"go 1.27.5",
				"",
				"require github.com/GroepOnline/chefgroep-auth/packages/auth-go v0.1.0",
				"",
				"replace github.com/GroepOnline/chefgroep-auth/packages/auth-go => ./third_party/auth-go",
				"",
			}, "\n"),
			wantExitZero:     false,
			wantOutputSubstr: []string{"forbidden replace directive targeting github.com/GroepOnline/*"},
		},
		{
			name: "valid_private_missing_sums_fails_closed",
			goMod: strings.Join([]string{
				"module example.com/private-nosum",
				"",
				"go 1.27.5",
				"",
				"require github.com/GroepOnline/chefgroep-auth/packages/auth-go v0.1.0",
				"",
			}, "\n"),
			wantExitZero: false,
			wantOutputSubstr: []string{
				"go.sum is missing module zip hash",
				"go.sum is missing go.mod hash",
			},
		},
		{
			name: "valid_private_with_sums_reaches_credential_gate",
			goMod: strings.Join([]string{
				"module example.com/private-withsum",
				"",
				"go 1.27.5",
				"",
				"require github.com/GroepOnline/chefgroep-auth/packages/auth-go v0.1.0",
				"",
			}, "\n"),
			goSum: strings.Join([]string{
				"github.com/GroepOnline/chefgroep-auth/packages/auth-go v0.1.0 h1:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
				"github.com/GroepOnline/chefgroep-auth/packages/auth-go v0.1.0/go.mod h1:BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB=",
				"",
			}, "\n"),
			wantExitZero:     false,
			wantOutputSubstr: []string{"require either vars.GROEPONLINE_GOPROXY"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assertManifestRegressionCase(t, script, tc)
		})
	}
}

func assertManifestRegressionCase(t *testing.T, script string, tc manifestRegressionCase) {
	t.Helper()
	workDir := t.TempDir()
	runnerTemp := t.TempDir()
	if err := os.WriteFile(filepath.Join(workDir, "go.mod"), []byte(tc.goMod), 0o600); err != nil {
		t.Fatalf("write go.mod: %v", err)
	}
	if err := os.WriteFile(filepath.Join(workDir, "go.sum"), []byte(tc.goSum), 0o600); err != nil {
		t.Fatalf("write go.sum: %v", err)
	}

	cmd := exec.Command("bash", "-c", script)
	cmd.Dir = workDir
	cmd.Env = cleanPrivateModulesTestEnv(runnerTemp)
	outBytes, err := cmd.CombinedOutput()
	out := string(outBytes)

	if tc.wantExitZero && err != nil {
		t.Fatalf("expected exit 0, got %v\noutput:\n%s", err, out)
	}
	if !tc.wantExitZero && err == nil {
		t.Fatalf("expected non-zero exit, got 0\noutput:\n%s", out)
	}
	for _, substr := range tc.wantOutputSubstr {
		if !strings.Contains(out, substr) {
			t.Errorf("output missing %q\noutput:\n%s", substr, out)
		}
	}

	proxyDir := filepath.Join(runnerTemp, "private-mod-proxy")
	entries, readErr := os.ReadDir(proxyDir)
	if readErr != nil {
		t.Fatalf("read proxy dir %s: %v", proxyDir, readErr)
	}
	gotNames := make([]string, 0, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasPrefix(name, ".") {
			t.Errorf("proxy dir must not contain hidden file %q (excluded by upload-artifact v7 default)", name)
		}
		gotNames = append(gotNames, name)
	}
	slices.Sort(gotNames)
	wantNames := slices.Clone(tc.wantProxyEntries)
	slices.Sort(wantNames)
	if !slices.Equal(gotNames, wantNames) {
		t.Errorf("proxy dir entries = %v, want %v", gotNames, wantNames)
	}
}

func cleanPrivateModulesTestEnv(runnerTemp string) []string {
	var env []string
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "GROEPONLINE_GOPROXY=") ||
			strings.HasPrefix(kv, "GROEPONLINE_GOPROXY_TOKEN=") ||
			strings.HasPrefix(kv, "GROEPONLINE_GO_MODULES_TOKEN=") ||
			strings.HasPrefix(kv, "RUNNER_TEMP=") ||
			strings.HasPrefix(kv, "GOWORK=") {
			continue
		}
		env = append(env, kv)
	}
	return append(env,
		"RUNNER_TEMP="+runnerTemp,
		"GOWORK=off",
		"GOTOOLCHAIN=local",
		"GROEPONLINE_GOPROXY=",
		"GROEPONLINE_GOPROXY_TOKEN=",
		"GROEPONLINE_GO_MODULES_TOKEN=",
	)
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
		"EMPTY_PROXY",
	} {
		if !strings.Contains(runScript, want) {
			t.Errorf("%s private-modules script missing %q", relPath, want)
		}
	}
	if strings.Contains(runScript, "/.keep") {
		t.Errorf("%s private-modules script must not use hidden .keep marker (excluded by upload-artifact v7 default)", relPath)
	}

	upload := findStepByUsesPrefix(t, steps, "actions/upload-artifact@")
	uploadWith, _ := upload["with"].(map[string]any)
	if uploadWith["name"] != "private-go-modules" {
		t.Errorf("%s private-modules upload artifact name=%v, want private-go-modules", relPath, uploadWith["name"])
	}
	if uploadWith["if-no-files-found"] != "error" {
		t.Errorf("%s private-modules upload if-no-files-found=%v, want error", relPath, uploadWith["if-no-files-found"])
	}
	if includeHidden, _ := uploadWith["include-hidden-files"].(bool); includeHidden {
		t.Errorf("%s private-modules upload must preserve default hidden-file exclusion (include-hidden-files must not be true)", relPath)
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
