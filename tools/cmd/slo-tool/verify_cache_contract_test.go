package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestVerifyWorkflowHostedGoCachingContract(t *testing.T) {
	t.Parallel()
	jobs := workflowJobs(t, loadWorkflowMap(t, ".github/workflows/verify.yml"))

	const (
		selfHostedOnly  = "runner.environment == 'self-hosted'"
		selfHostedClean = "always() && runner.environment == 'self-hosted'"
		hostedTrusted   = "runner.environment != 'self-hosted' && (github.event_name == 'merge_group' || github.ref == 'refs/heads/main')"
		hostedSave      = "success() && runner.environment != 'self-hosted' && (github.event_name == 'merge_group' || github.ref == 'refs/heads/main')"
	)

	for _, key := range []string{"native-amd64", "native-arm64", "verify-cluster", "verify-cluster-arm64"} {
		steps := jobSteps(t, jobs[key])

		setupGo := findStepByUsesPrefix(t, steps, "actions/setup-go@")
		withMap, _ := setupGo["with"].(map[string]any)
		if got, ok := withMap["cache"].(bool); !ok || got {
			t.Errorf("%s actions/setup-go cache=%#v, want false (self-hosted ARC runners use host/R2 cache)", key, withMap["cache"])
		}

		restoreR2 := findStep(t, steps, "Restore Go caches from R2")
		if got := restoreR2["if"]; got != hostedTrusted {
			t.Errorf("%s r2-restore-cache if=%#v, want %q", key, got, hostedTrusted)
		}
		if got, _ := restoreR2["continue-on-error"].(bool); !got {
			t.Errorf("%s r2-restore-cache continue-on-error=%#v, want true", key, restoreR2["continue-on-error"])
		}
		if runText, _ := restoreR2["run"].(string); !strings.Contains(runText, "smart-load-orchestra/${EXPECTED_ARCH}/go-cache") {
			t.Errorf("%s r2-restore-cache missing expected R2 prefix", key)
		}

		saveR2 := findStep(t, steps, "Save Go caches to R2")
		if got := saveR2["if"]; got != hostedSave {
			t.Errorf("%s r2-save-cache if=%#v, want %q", key, got, hostedSave)
		}
		if got, _ := saveR2["continue-on-error"].(bool); !got {
			t.Errorf("%s r2-save-cache continue-on-error=%#v, want true", key, saveR2["continue-on-error"])
		}
		if runText, _ := saveR2["run"].(string); !strings.Contains(runText, `--also-key "build-${go_ver}-latest-${CACHE_LANE}.tar.gz"`) {
			t.Errorf("%s r2-save-cache missing build latest fallback key write", key)
		}

		scopeCache := findStep(t, steps, "Scope Go caches to shared host cache")
		if got := scopeCache["if"]; got != selfHostedOnly {
			t.Errorf("%s scope-cache if=%#v, want %q", key, got, selfHostedOnly)
		}

		diskBudget := findStep(t, steps, "Keep Go cache inside runner disk budget")
		if got := diskBudget["if"]; got != selfHostedOnly {
			t.Errorf("%s disk-budget if=%#v, want %q", key, got, selfHostedOnly)
		}

		releaseLease := findStep(t, steps, "Release shared host cache lease")
		if got := releaseLease["if"]; got != selfHostedClean {
			t.Errorf("%s release-cache-lease if=%#v, want %q", key, got, selfHostedClean)
		}
	}

	// Best-effort coverage.xml R2 mirror in native-amd64.
	covMirror := findStep(t, jobSteps(t, jobs["native-amd64"]), "Mirror coverage report to R2")
	if got, _ := covMirror["continue-on-error"].(bool); !got {
		t.Errorf("native-amd64 coverage mirror continue-on-error=%#v, want true", covMirror["continue-on-error"])
	}
	if runText, _ := covMirror["run"].(string); !strings.Contains(runText, "smart-load-orchestra/artifacts/${HEAD_SHA}/coverage.xml") {
		t.Errorf("native-amd64 coverage mirror missing expected artifact key")
	}

	verifyJob := jobs["verify"]
	if !isSLORunner(verifyJob["runs-on"], true) {
		t.Errorf("verify runs-on=%#v, want PR/self-hosted ARM64 routing", verifyJob["runs-on"])
	}
	verifySteps := jobSteps(t, verifyJob)
	verifySetupGo := findStepByUsesPrefix(t, verifySteps, "actions/setup-go@")
	verifyWith, _ := verifySetupGo["with"].(map[string]any)
	if got, ok := verifyWith["cache"].(bool); !ok || got {
		t.Errorf("verify actions/setup-go cache=%#v, want false", verifyWith["cache"])
	}

	// Best-effort milestone-evidence.json R2 mirror in verify.
	evidenceMirror := findStep(t, verifySteps, "Mirror milestone evidence to R2")
	if got, _ := evidenceMirror["continue-on-error"].(bool); !got {
		t.Errorf("verify milestone evidence mirror continue-on-error=%#v, want true", evidenceMirror["continue-on-error"])
	}
	if runText, _ := evidenceMirror["run"].(string); !strings.Contains(runText, "smart-load-orchestra/artifacts/${HEAD_SHA}/milestone-evidence.json") {
		t.Errorf("verify milestone evidence mirror missing expected artifact key")
	}
}

func TestMakefileGolangciLintCacheOverridesAndCGOContract(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	tmp := t.TempDir()
	customBin := filepath.Join(tmp, "golangci-lint-2.15.0")
	customCache := filepath.Join(tmp, "golangci-cache")
	customTmp := filepath.Join(tmp, "golangci-tmp")
	if err := os.WriteFile(customBin, []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	cmd := exec.Command("make", "-n", "verify-lint")
	cmd.Dir = root
	cmd.Env = []string{
		"PATH=" + os.Getenv("PATH"),
		"GOLANGCI_BIN=" + customBin,
		"GOLANGCI_CACHE=" + customCache,
		"GOLANGCI_TMP=" + customTmp,
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("make -n verify-lint failed: %v\n%s", err, out)
	}
	plan := string(out)
	for _, want := range []string{
		"GOLANGCI_LINT_CACHE=" + customCache,
		"TMPDIR=" + customTmp,
		customBin + " run ./...",
		customBin + " run --config",
	} {
		if !strings.Contains(plan, want) {
			t.Errorf("make -n verify-lint missing overridden token %q", want)
		}
	}
	if strings.Contains(plan, filepath.Join(root, customBin)) || strings.Contains(plan, root+"/"+customBin) {
		t.Errorf("make -n verify-lint must not prepend repo root to absolute GOLANGCI_BIN")
	}

	for _, tc := range []struct {
		name    string
		env     []string
		wantCGO string
	}{
		{name: "ci-default", env: []string{"PATH=" + os.Getenv("PATH"), "GITHUB_ACTIONS=true"}, wantCGO: "CGO_ENABLED=0"},
		{name: "race-off", env: []string{"PATH=" + os.Getenv("PATH"), "VERIFY_RACE=0"}, wantCGO: "CGO_ENABLED=0"},
		{name: "race-on", env: []string{"PATH=" + os.Getenv("PATH"), "VERIFY_RACE=1"}, wantCGO: "CGO_ENABLED=1"},
	} {
		covCmd := exec.Command("make", "-n", "coverage-profile")
		covCmd.Dir = root
		covCmd.Env = tc.env
		covOut, err := covCmd.CombinedOutput()
		if err != nil {
			t.Fatalf("%s: make -n coverage-profile failed: %v\n%s", tc.name, err, covOut)
		}
		if !strings.Contains(string(covOut), tc.wantCGO) {
			t.Errorf("%s: coverage-profile missing %s (out=%q)", tc.name, tc.wantCGO, strings.TrimSpace(string(covOut)))
		}
	}
}

func TestVerifyWorkflowGolangciCachePersistenceAndArm64PhaseScoping(t *testing.T) {
	t.Parallel()
	jobs := workflowJobs(t, loadWorkflowMap(t, ".github/workflows/verify.yml"))

	for _, key := range []string{"native-amd64", "native-arm64"} {
		steps := jobSteps(t, jobs[key])
		scopeRun, _ := findStep(t, steps, "Scope Go caches to shared host cache")["run"].(string)
		for _, want := range []string{
			`echo "GOLANGCI_BIN=$cache_root/golangci-lint/golangci-lint-${golangci_ver}"`,
			`echo "GOLANGCI_CACHE=$cache_root/golangci-lint/cache"`,
			`echo "GOLANGCI_TMP=$RUNNER_TEMP/golangci-tmp"`,
		} {
			if !strings.Contains(scopeRun, want) {
				t.Errorf("%s scope-cache missing %q", key, want)
			}
		}

		diskRun, _ := findStep(t, steps, "Keep Go cache inside runner disk budget")["run"].(string)
		if !strings.Contains(diskRun, `"$cache_fs/golangci-lint/cache"`) {
			t.Errorf("%s disk-budget must prune shared golangci-lint cache", key)
		}
	}

	amd64Run, _ := findStep(t, jobSteps(t, jobs["native-amd64"]), "Run non-cluster verification phases")["run"].(string)
	for _, want := range []string{"verify-openapi", "verify-lint", "verify-unit-pbt-cov", "verify-security", "TIMING:"} {
		if !strings.Contains(amd64Run, want) {
			t.Errorf("native-amd64 non-cluster step missing %q", want)
		}
	}

	arm64Run, _ := findStep(t, jobSteps(t, jobs["native-arm64"]), "Run non-cluster verification phases")["run"].(string)
	for _, want := range []string{"verify-unit-pbt-cov", "TIMING:"} {
		if !strings.Contains(arm64Run, want) {
			t.Errorf("native-arm64 non-cluster step missing %q", want)
		}
	}
	for _, redundant := range []string{"verify-openapi", "verify-lint", "verify-security"} {
		if strings.Contains(arm64Run, redundant) {
			t.Errorf("native-arm64 non-cluster step must not redundantly run arch-independent %q", redundant)
		}
	}
}
