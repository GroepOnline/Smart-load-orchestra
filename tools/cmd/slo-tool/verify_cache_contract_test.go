package main

import "testing"

func TestVerifyWorkflowHostedGoCachingContract(t *testing.T) {
	t.Parallel()
	jobs := workflowJobs(t, loadWorkflowMap(t, ".github/workflows/verify.yml"))

	const (
		hostedCacheExpr = "${{ runner.environment != 'self-hosted' }}"
		selfHostedOnly  = "runner.environment == 'self-hosted'"
		selfHostedClean = "always() && runner.environment == 'self-hosted'"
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

	verifyJob := jobs["verify"]
	if got := verifyJob["runs-on"]; got != "ubuntu-24.04" {
		t.Errorf("verify runs-on=%#v, want %q", got, "ubuntu-24.04")
	}
	verifySetupGo := findStepByUsesPrefix(t, jobSteps(t, verifyJob), "actions/setup-go@")
	verifyWith, _ := verifySetupGo["with"].(map[string]any)
	if got, ok := verifyWith["cache"].(bool); !ok || !got {
		t.Errorf("verify actions/setup-go cache=%#v, want true", verifyWith["cache"])
	}
	if got := verifyWith["cache-dependency-path"]; got != "go.sum" {
		t.Errorf("verify actions/setup-go cache-dependency-path=%#v, want %q", got, "go.sum")
	}
}
