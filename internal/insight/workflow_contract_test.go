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

// workflowStepIndex finds an active YAML-like step item by name. This narrow
// scanner deliberately ignores comments and deeper scalar text; the workflow
// runtime has no YAML parser dependency, but a substring search is not enough
// for an ordering guarantee.
func workflowStepIndex(workflow, stepName string) int {
	lines := strings.Split(workflow, "\n")
	offset := 0
	inSteps := false
	stepsIndent := -1
	for _, line := range lines {
		lineOffset := offset
		offset += len(line) + 1
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		indent := len(line) - len(strings.TrimLeft(line, " "))
		if !inSteps {
			if trimmed == "steps:" {
				inSteps = true
				stepsIndent = indent
			}
			continue
		}
		if indent <= stepsIndent {
			inSteps = false
			stepsIndent = -1
			continue
		}
		if indent != stepsIndent+2 || !strings.HasPrefix(trimmed, "- name: ") {
			continue
		}
		if strings.TrimPrefix(trimmed, "- name: ") == stepName {
			return lineOffset
		}
	}
	return -1
}

// TestErrorToInsightWorkflowContract guards the extracted sentinel classifier
// and the embedded collector contract that the Go unit tests cannot execute
// directly as a GitHub workflow.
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
		`slimmed["sentinel_trusted"] = run["sentinel_trusted"]`,
		`slimmed["sentinel_workflow_evidence_error"] = run["sentinel_workflow_evidence_error"]`,
		`run["jobs_complete"] = jobs_complete`,
		`slimmed["steps"] = [slim_step(step) for step in job.get("steps", [])]`,
		`"status": "completed"`,
		`"failure", "timed_out", "startup_failure", "action_required"`,
		"importlib.util.spec_from_file_location(\"error_to_insight_sentinel\", sentinel_path)",
		"bind_sentinel_trust(run)",
		`run["jobs"], jobs_complete = jobs_for(run["id"])`,
		`except (OSError, TypeError, ValueError, subprocess.CalledProcessError):`,
		"if not jobs_complete or not draft_sentinel_only(run):",
		"if jobs_complete and draft_sentinel_only(run):",
		"name: Checkout default branch",
		"name: Classify draft verification sentinel",
		"run: python3 scripts/error_to_insight_sentinel.py",
		"if: steps.draft_sentinel.outputs.sentinel_only != 'true'",
		"if len(runs) >= 20:",
	} {
		if !strings.Contains(workflow, want) {
			t.Errorf("error-to-insight workflow missing contract fragment %q", want)
		}
	}
	checkout := workflowStepIndex(workflow, "Checkout default branch")
	classify := workflowStepIndex(workflow, "Classify draft verification sentinel")
	if checkout < 0 || classify < 0 || checkout > classify {
		t.Error("trusted default-branch checkout must precede sentinel classification")
	}

	raw, err = os.ReadFile("../../scripts/error_to_insight_sentinel.py")
	if err != nil {
		t.Fatal(err)
	}
	classifier := string(raw)
	for _, want := range []string{
		`f"https://api.github.com/repos/{repo}/actions/runs/{quoted_run}/jobs?filter=latest&per_page=100"`,
		`"X-GitHub-Api-Version": "2026-03-10"`,
		`"User-Agent": "chefgroep-exec-insight/0.1.0"`,
		"class NoRedirect(urllib.request.HTTPRedirectHandler):",
		"MAX_JOBS_BYTES = 8 * 1024 * 1024",
		"import http.client",
		"except Exception as error:  # fail open: malformed sentinel evidence must not stop collection",
		"jobs response is incomplete",
		"def exact_failed_step_names(job):",
		"def validate_jobs_payload(data):",
		`def sentinel_trust_evidence(run, repo, token, root="."):`,
		`accept="application/vnd.github.raw+json"`,
		"return head_blob == default_blob",
		"def active_draft_sentinel_shape(text):",
		"if not active_draft_sentinel_shape(text):",
	} {
		if !strings.Contains(classifier, want) {
			t.Errorf("sentinel classifier missing contract fragment %q", want)
		}
	}
}

func TestWorkflowStepIndexIgnoresCommentsAndScalarText(t *testing.T) {
	t.Parallel()
	workflow := strings.Join([]string{
		"jobs:",
		"  triage:",
		"    steps:",
		"      # - name: Checkout default branch",
		"      - name: Prepare",
		"        run: |",
		"          echo '- name: Checkout default branch'",
		"      - name: Classify draft verification sentinel",
		"        run: python3 scripts/error_to_insight_sentinel.py",
		"      - name: Checkout default branch",
		"        run: git checkout default-branch",
	}, "\n")
	checkout := workflowStepIndex(workflow, "Checkout default branch")
	classify := workflowStepIndex(workflow, "Classify draft verification sentinel")
	if checkout < 0 || classify < 0 || checkout < classify {
		t.Fatalf("active scalar/comment decoys changed ordering evidence: checkout=%d classify=%d", checkout, classify)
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
