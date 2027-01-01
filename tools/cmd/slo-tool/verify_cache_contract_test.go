package main

import (
	"strings"
	"testing"
)

func TestVerifyWorkflowHostedGoCachingContract(t *testing.T) {
	t.Parallel()
	jobs := workflowJobs(t, loadWorkflowMap(t, ".github/workflows/verify.yml"))

	const (
		hostedCacheExpr = "${{ runner.environment != 'self-hosted' && ((github.event_name != 'merge_group' && github.ref != 'refs/heads/main') || secrets.R2_CI_CACHE_ACCESS_KEY_ID == '' || secrets.R2_CI_CACHE_SECRET_ACCESS_KEY == '' || secrets.R2_CI_CACHE_ENDPOINT == '' || secrets.R2_CI_CACHE_BUCKET == '') }}"
		verifyCacheExpr = "${{ github.ref != 'refs/heads/main' || secrets.R2_CI_CACHE_ACCESS_KEY_ID == '' || secrets.R2_CI_CACHE_SECRET_ACCESS_KEY == '' || secrets.R2_CI_CACHE_ENDPOINT == '' || secrets.R2_CI_CACHE_BUCKET == '' }}"
		selfHostedOnly  = "runner.environment == 'self-hosted'"
		selfHostedClean = "always() && runner.environment == 'self-hosted'"
		hostedTrusted   = "runner.environment != 'self-hosted' && (github.event_name == 'merge_group' || github.ref == 'refs/heads/main')"
		hostedSave      = "success() && runner.environment != 'self-hosted' && (github.event_name == 'merge_group' || github.ref == 'refs/heads/main')"
	)

	for _, key := range []string{"native-amd64", "native-arm64", "verify-cluster", "verify-cluster-arm64"} {
		steps := jobSteps(t, jobs[key])

		setupGo := findStepByUsesPrefix(t, steps, "actions/setup-go@")
		withMap, _ := setupGo["with"].(map[string]any)
		if got := withMap["cache"]; got != hostedCacheExpr {
			t.Errorf("%s actions/setup-go cache=%#v, want %q", key, got, hostedCacheExpr)
		}
		if got := withMap["cache-dependency-path"]; got != "go.sum" {
			t.Errorf("%s actions/setup-go cache-dependency-path=%#v, want %q", key, got, "go.sum")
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
	if got := verifyJob["runs-on"]; got != "ubuntu-24.04" {
		t.Errorf("verify runs-on=%#v, want %q", got, "ubuntu-24.04")
	}
	verifySteps := jobSteps(t, verifyJob)
	verifySetupGo := findStepByUsesPrefix(t, verifySteps, "actions/setup-go@")
	verifyWith, _ := verifySetupGo["with"].(map[string]any)
	if got := verifyWith["cache"]; got != verifyCacheExpr {
		t.Errorf("verify actions/setup-go cache=%#v, want %q", got, verifyCacheExpr)
	}
	if got := verifyWith["cache-dependency-path"]; got != "go.sum" {
		t.Errorf("verify actions/setup-go cache-dependency-path=%#v, want %q", got, "go.sum")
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
