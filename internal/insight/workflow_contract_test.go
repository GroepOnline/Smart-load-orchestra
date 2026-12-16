package insight

import (
	"os"
	"strings"
	"testing"
)

// TestDraftVerificationSentinelWorkflowContract pins the parser-side draft
// sentinel to the exact verification workflow shape it intentionally ignores.
func TestDraftVerificationSentinelWorkflowContract(t *testing.T) {
	t.Parallel()
	raw, err := os.ReadFile("../../.github/workflows/verify.yml")
	if err != nil {
		t.Fatal(err)
	}
	workflow := string(raw)
	for _, want := range []string{
		"name: verify (amd64)",
		"name: verify (arm64)",
		"name: verify-cluster",
		"name: verify-cluster (arm64)",
		"name: verify\n",
		"name: Reject draft pull request",
		"ready_for_review reruns exact validation",
	} {
		if !strings.Contains(workflow, want) {
			t.Errorf("verify workflow missing draft-sentinel contract fragment %q", want)
		}
	}

	raw, err = os.ReadFile("../../.github/workflows/hygiene.yml")
	if err != nil {
		t.Fatal(err)
	}
	workflow = string(raw)
	for _, want := range []string{
		"name: Structural hygiene",
		"name: Reject draft pull request",
		"ready_for_review reruns exact validation",
	} {
		if !strings.Contains(workflow, want) {
			t.Errorf("hygiene workflow missing draft-sentinel contract fragment %q", want)
		}
	}
}

// TestErrorToInsightWorkflowContract guards the embedded collector contract
// that the Go unit tests cannot execute directly.
func TestErrorToInsightWorkflowContract(t *testing.T) {
	t.Parallel()
	raw, err := os.ReadFile("../../.github/workflows/error-to-insight.yml")
	if err != nil {
		t.Fatal(err)
	}
	workflow := string(raw)
	for _, want := range []string{
		"--token-env GH_TOKEN",
		"- Milestone verification",
		`slimmed["jobs"] = run["jobs"]`,
		`if "jobs_complete" in run:`,
		`slimmed["jobs_complete"] = run["jobs_complete"]`,
		`run["jobs_complete"] = jobs_complete`,
		`slimmed["steps"] = [slim_step(step) for step in job.get("steps", [])]`,
		`"status": "completed"`,
		`"failure", "timed_out", "startup_failure", "action_required"`,
		`("Hygiene Gates", "Structural hygiene")`,
		`"/jobs?filter=latest&per_page=100"`,
		`"X-GitHub-Api-Version": "2026-03-10"`,
		`"User-Agent": "chefgroep-exec-insight/0.1.0"`,
		"class NoRedirect(urllib.request.HTTPRedirectHandler):",
		"jobs response exceeds 8 MiB",
		"import http.client",
		"except (OSError, http.client.HTTPException, urllib.error.URLError, TimeoutError, ValueError, KeyError) as error:",
		"run[\"jobs\"], jobs_complete = jobs_for(run[\"id\"])",
		"if not jobs_complete or not draft_sentinel_only(run):",
		"if jobs_complete and draft_sentinel_only(run):",
		"jobs response is incomplete",
		"name: Classify draft verification sentinel",
		"write_output(\"true\" if sentinel_only else \"false\")",
		"if: steps.draft_sentinel.outputs.sentinel_only != 'true'",
		"if len(runs) >= 20:",
	} {
		if !strings.Contains(workflow, want) {
			t.Errorf("error-to-insight workflow missing contract fragment %q", want)
		}
	}
}

// TestCI03DraftAdmissionExclusionContract pins the deliberate boundary that
// GitHub-native draft admission is not portable CI-03 workload evidence.
func TestCI03DraftAdmissionExclusionContract(t *testing.T) {
	t.Parallel()
	raw, err := os.ReadFile("../../docs/ci03/workload-contract.md")
	if err != nil {
		t.Fatal(err)
	}
	contract := string(raw)
	for _, want := range []string{
		"GitHub-native draft-admission is geen portable workload",
		"GitHub-only/binding-blocked",
		"Polling discovery zonder exacte activity-provenance",
	} {
		if !strings.Contains(contract, want) {
			t.Errorf("ci03 workload contract missing draft-admission boundary fragment %q", want)
		}
	}
}
