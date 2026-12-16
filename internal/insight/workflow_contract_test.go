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
		"name: verify-cluster\n",
		"name: verify-cluster (arm64)",
		"name: verify\n",
	} {
		if !activeWorkflowContains(workflow, want) {
			t.Errorf("verify workflow missing active verification contract fragment %q", want)
		}
	}
	if !workflowDraftSentinelShape(workflow) {
		t.Error("verify workflow missing the active draft-sentinel step shape")
	}

	raw, err = os.ReadFile("../../.github/workflows/hygiene.yml")
	if err != nil {
		t.Fatal(err)
	}
	workflow = string(raw)
	for _, want := range []string{
		"name: Structural hygiene",
	} {
		if !activeWorkflowContains(workflow, want) {
			t.Errorf("hygiene workflow missing active verification contract fragment %q", want)
		}
	}
	if !workflowDraftSentinelShape(workflow) {
		t.Error("hygiene workflow missing the active draft-sentinel step shape")
	}
}

type activeWorkflowStep struct {
	index  int
	offset int
	indent int
	name   string
}

// activeWorkflowStepItems finds YAML-like step items while deliberately
// ignoring comments and deeper scalar text; the workflow runtime has no YAML
// parser dependency, but a substring search is not enough for an ordering or
// active-shape guarantee.
func activeWorkflowStepItems(workflow string) []activeWorkflowStep {
	lines := strings.Split(workflow, "\n")
	offset := 0
	inSteps := false
	stepsIndent := -1
	items := []activeWorkflowStep{}
	for index, line := range lines {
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
		items = append(items, activeWorkflowStep{
			index:  index,
			offset: lineOffset,
			indent: indent,
			name:   strings.TrimPrefix(trimmed, "- name: "),
		})
	}
	return items
}

func workflowStepIndex(workflow, stepName string) int {
	for _, item := range activeWorkflowStepItems(workflow) {
		if item.name == stepName {
			return item.offset
		}
	}
	return -1
}

func workflowDraftSentinelShape(workflow string) bool {
	lines := strings.Split(workflow, "\n")
	for _, item := range activeWorkflowStepItems(workflow) {
		if item.name != "Reject draft pull request" {
			continue
		}
		keyIndent := item.indent + 2
		activeGuard := false
		sawError := false
		sawExit := false
		for _, candidate := range lines[item.index+1:] {
			trimmed := strings.TrimSpace(candidate)
			if trimmed == "" || strings.HasPrefix(trimmed, "#") {
				continue
			}
			indent := len(candidate) - len(strings.TrimLeft(candidate, " "))
			if indent <= item.indent {
				break
			}
			if indent == keyIndent && trimmed == "if: github.event_name == 'pull_request' && github.event.pull_request.draft == true" {
				activeGuard = true
			}
			if trimmed == `echo "::error::draft PR is not admitted; ready_for_review reruns exact validation"` {
				sawError = true
			}
			if trimmed == "exit 1" {
				sawExit = true
			}
		}
		if activeGuard && sawError && sawExit {
			return true
		}
	}
	return false
}

func activeWorkflowText(workflow string) string {
	lines := strings.Split(workflow, "\n")
	active := make([]string, 0, len(lines))
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		active = append(active, line)
	}
	return strings.Join(active, "\n")
}

func activeWorkflowContains(workflow, want string) bool {
	return strings.Contains(activeWorkflowText(workflow), want)
}

func errorToInsightWorkflowMissingFragments(workflow string) []string {
	missing := []string{}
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
		`raw_jobs = sentinel_contract.fetch_jobs(repo, run_id, os.environ["GH_TOKEN"])`,
		`except (OSError, http.client.HTTPException, urllib.error.URLError, TimeoutError, TypeError, ValueError, subprocess.CalledProcessError):`,
		"if not jobs_complete or not draft_sentinel_only(run):",
		"if jobs_complete and draft_sentinel_only(run):",
		"def possible_sentinel_candidate(run):",
		"def prioritize_probe_candidates(candidates):",
		"for run in prioritize_probe_candidates(candidates):",
		"job_lookups = 0",
		"if job_lookups >= 20:",
		"job_lookups += 1",
		"runs = runs[:20]",
	} {
		if !activeWorkflowContains(workflow, want) {
			missing = append(missing, want)
		}
	}
	return missing
}

func sentinelClassifierMissingFragments(classifier string) []string {
	missing := []string{}
	for _, want := range []string{
		`jobs?filter=latest&per_page=100&page={page}`,
		"MAX_JOBS_PAGES = 10",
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
		if !activeWorkflowContains(classifier, want) {
			missing = append(missing, want)
		}
	}
	return missing
}

func workflowStepHasKey(workflow, stepName, want string) bool {
	lines := strings.Split(workflow, "\n")
	for _, item := range activeWorkflowStepItems(workflow) {
		if item.name != stepName {
			continue
		}
		keyIndent := item.indent + 2
		for _, candidate := range lines[item.index+1:] {
			trimmed := strings.TrimSpace(candidate)
			if trimmed == "" || strings.HasPrefix(trimmed, "#") {
				continue
			}
			indent := len(candidate) - len(strings.TrimLeft(candidate, " "))
			if indent <= item.indent {
				break
			}
			if indent == keyIndent && trimmed == want {
				return true
			}
		}
	}
	return false
}

func errorToInsightWorkflowStructuralProblems(workflow string) []string {
	problems := []string{}
	if workflowStepIndex(workflow, "Checkout default branch") < 0 {
		problems = append(problems, "missing active step name: Checkout default branch")
	}
	if workflowStepIndex(workflow, "Classify draft verification sentinel") < 0 {
		problems = append(problems, "missing active step name: Classify draft verification sentinel")
	}
	if !workflowStepHasKey(workflow, "Classify draft verification sentinel", "run: python3 scripts/error_to_insight_sentinel.py") {
		problems = append(problems, "missing active classifier key run: python3 scripts/error_to_insight_sentinel.py")
	}
	guard := "if: steps.draft_sentinel.outputs.sentinel_only != 'true'"
	for _, stepName := range []string{
		"Ensure GitHub CLI",
		"Set up Go",
		"Build chef-cli",
		"Ensure insight label exists",
		"Collect error events",
		"Triage and sync issues",
	} {
		if workflowStepIndex(workflow, stepName) < 0 {
			problems = append(problems, "missing active step name: "+stepName)
			continue
		}
		if !workflowStepHasKey(workflow, stepName, guard) {
			problems = append(problems, "missing active sentinel guard on step name: "+stepName)
		}
	}
	return problems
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
	for _, want := range errorToInsightWorkflowMissingFragments(workflow) {
		t.Errorf("error-to-insight workflow missing active contract fragment %q", want)
	}
	for _, problem := range errorToInsightWorkflowStructuralProblems(workflow) {
		t.Errorf("error-to-insight workflow missing active structural contract: %s", problem)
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
	for _, want := range sentinelClassifierMissingFragments(classifier) {
		t.Errorf("sentinel classifier missing active contract fragment %q", want)
	}
}

func TestErrorToInsightWorkflowMissingFragmentsIgnoresCommentedDecoys(t *testing.T) {
	t.Parallel()
	raw, err := os.ReadFile("../../.github/workflows/error-to-insight.yml")
	if err != nil {
		t.Fatal(err)
	}
	commented := string(raw)
	commented = strings.ReplaceAll(commented,
		"      - name: Classify draft verification sentinel",
		"      # - name: Classify draft verification sentinel")
	commented = strings.ReplaceAll(commented,
		"        if: steps.draft_sentinel.outputs.sentinel_only != 'true'",
		"        # if: steps.draft_sentinel.outputs.sentinel_only != 'true'")
	problems := strings.Join(errorToInsightWorkflowStructuralProblems(commented), "\n")
	for _, want := range []string{
		"missing active step name: Classify draft verification sentinel",
		"missing active sentinel guard on step name: Collect error events",
	} {
		if !strings.Contains(problems, want) {
			t.Errorf("commented workflow structural fragment %q still satisfied the active contract", want)
		}
	}
	scalarFake := strings.ReplaceAll(string(raw),
		"      - name: Classify draft verification sentinel",
		"          echo '- name: Classify draft verification sentinel'")
	problems = strings.Join(errorToInsightWorkflowStructuralProblems(scalarFake), "\n")
	if !strings.Contains(problems, "missing active step name: Classify draft verification sentinel") {
		t.Error("scalar-only classifier step text satisfied the active structural contract")
	}

	classifierRaw, err := os.ReadFile("../../scripts/error_to_insight_sentinel.py")
	if err != nil {
		t.Fatal(err)
	}
	commentedClassifier := strings.Replace(string(classifierRaw),
		"def exact_failed_step_names(job):",
		"# def exact_failed_step_names(job):", 1)
	missing := strings.Join(sentinelClassifierMissingFragments(commentedClassifier), "\n")
	if !strings.Contains(missing, "def exact_failed_step_names(job):") {
		t.Error("commented classifier fragment still satisfied the active contract")
	}
}

func TestWorkflowDraftSentinelShapeIgnoresCommentsAndScalarText(t *testing.T) {
	t.Parallel()
	valid := strings.Join([]string{
		"jobs:",
		"  verify:",
		"    steps:",
		"      - name: Reject draft pull request",
		"        if: github.event_name == 'pull_request' && github.event.pull_request.draft == true",
		"        run: |",
		`          echo "::error::draft PR is not admitted; ready_for_review reruns exact validation"`,
		"          exit 1",
	}, "\n")
	if !workflowDraftSentinelShape(valid) {
		t.Fatal("active draft sentinel shape was not recognized")
	}
	commentedLines := []string{}
	for _, line := range strings.Split(valid, "\n") {
		commentedLines = append(commentedLines, "# "+line)
	}
	if workflowDraftSentinelShape(strings.Join(commentedLines, "\n")) {
		t.Fatal("commented draft sentinel text satisfied the active contract")
	}
	detached := strings.Replace(valid, "        if: github.event_name", "          if: github.event_name", 1)
	if workflowDraftSentinelShape(detached) {
		t.Fatal("scalar-only guard text satisfied the active contract")
	}
	scalarFake := strings.Join([]string{
		"jobs:",
		"  verify:",
		"    steps:",
		"      - name: Prepare",
		"        run: |",
		"          - name: Reject draft pull request",
		"            if: github.event_name == 'pull_request' && github.event.pull_request.draft == true",
		`            echo "::error::draft PR is not admitted; ready_for_review reruns exact validation"`,
		"            exit 1",
	}, "\n")
	if workflowDraftSentinelShape(scalarFake) {
		t.Fatal("nested scalar draft sentinel text satisfied the active contract")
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
		"      - name: Checkout default branch",
		"        run: git checkout default-branch",
		"      - name: Classify draft verification sentinel",
		"        run: python3 scripts/error_to_insight_sentinel.py",
	}, "\n")
	checkout := workflowStepIndex(workflow, "Checkout default branch")
	classify := workflowStepIndex(workflow, "Classify draft verification sentinel")
	if checkout < 0 || classify < 0 || checkout > classify {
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
