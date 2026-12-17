package insight

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

type sentinelWorkflowTrustConfig struct {
	SchemaVersion     int               `json:"schema_version"`
	Workflows         map[string]string `json:"workflows"`
	ContractWorkflows map[string]string `json:"contract_workflows"`
}

func readSentinelWorkflowTrustConfig(t *testing.T) sentinelWorkflowTrustConfig {
	t.Helper()
	raw, err := os.ReadFile("../../configs/sentinel-workflow-trust.json")
	if err != nil {
		t.Fatal(err)
	}
	var config sentinelWorkflowTrustConfig
	if err := json.Unmarshal(raw, &config); err != nil {
		t.Fatal(err)
	}
	if config.SchemaVersion != 1 {
		t.Fatalf("sentinel workflow trust schema_version=%d, want 1", config.SchemaVersion)
	}
	return config
}

func sha256Hex(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func requirePinnedWorkflowDigest(t *testing.T, path, configKey, pinned string) {
	t.Helper()
	if len(pinned) != 64 {
		t.Fatalf("sentinel workflow trust config missing a 64-char digest for %s", configKey)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := sha256Hex(raw); got != pinned {
		t.Errorf("%s sha256=%s, want pinned trusted digest %s", path, got, pinned)
	}
}

// TestDraftVerificationSentinelWorkflowContract pins the exact trusted
// workflow bytes and canonical sentinel implementation. Suppression is only an
// optimization: semantic YAML-equivalent rewrites intentionally do not inherit
// trust unless a reviewer updates the digest and canonical block together.
func TestDraftVerificationSentinelWorkflowContract(t *testing.T) {
	t.Parallel()
	config := readSentinelWorkflowTrustConfig(t)
	if len(config.Workflows) != 2 {
		t.Fatalf("sentinel workflow trust config covers %d workflows, want exactly 2", len(config.Workflows))
	}
	for _, test := range []struct {
		path      string
		configKey string
		fragments []string
	}{
		{
			path:      "../../.github/workflows/verify.yml",
			configKey: ".github/workflows/verify.yml",
			fragments: []string{
				"name: verify (amd64)",
				"name: verify (arm64)",
				"name: verify-cluster\n",
				"name: verify-cluster (arm64)",
				"name: verify\n",
			},
		},
		{
			path:      "../../.github/workflows/hygiene.yml",
			configKey: ".github/workflows/hygiene.yml",
			fragments: []string{
				"name: Structural hygiene",
			},
		},
	} {
		pinned, ok := config.Workflows[test.configKey]
		if !ok {
			t.Fatalf("sentinel workflow trust config missing %s", test.configKey)
		}
		requirePinnedWorkflowDigest(t, test.path, test.configKey, pinned)
		raw, err := os.ReadFile(test.path)
		if err != nil {
			t.Fatal(err)
		}
		workflow := string(raw)
		for _, want := range test.fragments {
			if !strings.Contains(workflow, want) {
				t.Errorf("%s missing verification contract fragment %q", test.path, want)
			}
		}
		if count := strings.Count(workflow, canonicalDraftSentinelStep); count != 1 {
			t.Errorf("%s contains canonical draft sentinel step %d times, want exactly 1", test.path, count)
		}
		if count := strings.Count(workflow, "Reject draft pull request"); count != 1 {
			t.Errorf("%s contains draft sentinel step name %d times, want exactly 1", test.path, count)
		}
	}
}

const canonicalDraftSentinelStep = `      - name: Reject draft pull request
        if: github.event_name == 'pull_request' && github.event.pull_request.draft == true
        run: |
          echo "::error::draft PR is not admitted; ready_for_review reruns exact validation"
          exit 1`

func workflowSentinelWiringErrors(raw []byte) []string {
	var doc map[string]any
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return []string{"workflow is not valid YAML: " + err.Error()}
	}
	jobs, ok := doc["jobs"].(map[string]any)
	if !ok {
		return []string{"workflow jobs are not an object"}
	}
	triage, ok := jobs["triage"].(map[string]any)
	if !ok {
		return []string{"workflow is missing jobs.triage"}
	}
	rawSteps, ok := triage["steps"].([]any)
	if !ok {
		return []string{"workflow triage steps are not a list"}
	}

	steps := make([]map[string]any, 0, len(rawSteps))
	for index, rawStep := range rawSteps {
		step, ok := rawStep.(map[string]any)
		if !ok {
			return []string{fmt.Sprintf("workflow triage step %d is not an object", index)}
		}
		steps = append(steps, step)
	}

	var errors []string
	classifyIndex := -1
	checkoutIndex := -1
	collectIndex := -1
	triageIndex := -1
	classifyCount := 0
	collectCount := 0
	triageCount := 0
	for index, step := range steps {
		switch step["name"] {
		case "Checkout default branch":
			checkoutIndex = index
		case "Classify draft verification sentinel":
			classifyCount++
			classifyIndex = index
		case "Collect error events":
			collectCount++
			collectIndex = index
		case "Triage and sync issues":
			triageCount++
			triageIndex = index
		}
	}
	if classifyCount != 1 {
		errors = append(errors, fmt.Sprintf("workflow contains draft sentinel classifier step %d times, want exactly 1", classifyCount))
		return errors
	}
	if checkoutIndex < 0 || checkoutIndex > classifyIndex {
		errors = append(errors, "default-branch checkout must precede the draft sentinel classifier")
	}
	classifier := steps[classifyIndex]
	if classifier["id"] != "draft_sentinel" {
		errors = append(errors, "draft sentinel classifier step must use id draft_sentinel")
	}
	if classifier["run"] != "python3 scripts/error_to_insight_sentinel.py" {
		errors = append(errors, "draft sentinel classifier step must execute scripts/error_to_insight_sentinel.py")
	}
	if collectCount != 1 {
		errors = append(errors, fmt.Sprintf("workflow contains collect error events step %d times, want exactly 1", collectCount))
		return errors
	}
	if triageCount != 1 {
		errors = append(errors, fmt.Sprintf("workflow contains triage step %d times, want exactly 1", triageCount))
		return errors
	}
	if collectIndex <= classifyIndex {
		errors = append(errors, "collect error events step must run after sentinel classification")
	}

	const guard = "steps.draft_sentinel.outputs.sentinel_only != 'true'"
	const summaryGuard = "always() && " + guard
	publishSummaryCount := 0
	for index := classifyIndex + 1; index < len(steps); index++ {
		name, _ := steps[index]["name"].(string)
		want := guard
		if name == "Publish job summary" {
			publishSummaryCount++
			want = summaryGuard
		}
		if steps[index]["if"] != want {
			errors = append(errors, fmt.Sprintf("post-sentinel step %q must be guarded by %q", name, want))
		}
	}
	if publishSummaryCount != 1 {
		errors = append(errors, fmt.Sprintf("workflow contains %d publish summary steps, want exactly 1", publishSummaryCount))
	}

	collectRun, ok := steps[collectIndex]["run"].(string)
	if !ok || collectRun == "" {
		errors = append(errors, "collect error events step must embed Python collection logic")
		return errors
	}
	requiredFragments := []string{
		"importlib.util.spec_from_file_location(\"error_to_insight_sentinel\", sentinel_path)",
		"raw_jobs = sentinel_contract.fetch_jobs(repo, run_id, os.environ[\"GH_TOKEN\"])",
		"sentinel_contract.fetch_jobs",
		"sentinel_contract.sentinel_job",
		"sentinel_contract.sentinel_trust_evidence",
		"sentinel_contract.classify_sentinel_only",
		"def bind_sentinel_trust(run):\n    if exact_sentinel_step_evidence_present(run):\n        run.update(sentinel_contract.sentinel_trust_evidence(run, repo, os.environ[\"GH_TOKEN\"]))",
		"slimmed[\"steps\"] = [slim_step(step) for step in job.get(\"steps\", [])]",
		"slimmed[\"jobs_complete\"]",
		"slimmed[\"sentinel_trusted\"]",
		"slimmed[\"sentinel_workflow_path\"]",
		"slimmed[\"sentinel_workflow_sha256\"]",
		"slimmed[\"sentinel_workflow_evidence_error\"]",
		"if not jobs_complete or not draft_sentinel_only(run):",
		"if jobs_complete and draft_sentinel_only(run):",
		"def possible_sentinel_candidate(run):",
		"def prioritize_probe_candidates(candidates):",
		"for run in prioritize_probe_candidates(candidates):",
		"job_lookups = 0",
		"if job_lookups >= 20:",
		"job_lookups += 1",
		"runs = runs[:20]",
	}
	for _, fragment := range requiredFragments {
		if !strings.Contains(collectRun, fragment) {
			errors = append(errors, "collect error events step is missing sentinel wiring fragment "+fragment)
		}
	}
	for _, callSite := range []string{
		"\n    bind_sentinel_trust(run)\n",
		"\n        bind_sentinel_trust(run)\n",
	} {
		if count := strings.Count(collectRun, callSite); count != 1 {
			errors = append(errors, fmt.Sprintf("collect error events step contains sentinel trust call site %q %d times, want exactly 1", strings.TrimSpace(callSite), count))
		}
	}
	triageRun, _ := steps[triageIndex]["run"].(string)
	if !strings.Contains(triageRun, "--token-env GH_TOKEN") {
		errors = append(errors, "triage step must pass the token through --token-env GH_TOKEN")
	}
	if triageIndex <= classifyIndex {
		errors = append(errors, "triage step must run after sentinel classification")
	}
	return errors
}

// TestErrorToInsightWorkflowContract pins the workflow that embeds the Python
// collector. The embedded program cannot be executed as a GitHub workflow in
// unit tests, so exact bytes are the contract; changing them requires an
// explicit digest update in the same reviewed change.
func TestErrorToInsightWorkflowContract(t *testing.T) {
	t.Parallel()
	config := readSentinelWorkflowTrustConfig(t)
	const key = ".github/workflows/error-to-insight.yml"
	if len(config.ContractWorkflows) != 1 {
		t.Fatalf("sentinel workflow trust config covers %d contract workflows, want exactly 1", len(config.ContractWorkflows))
	}
	pinned, ok := config.ContractWorkflows[key]
	if !ok {
		t.Fatalf("sentinel workflow trust config missing contract workflow %s", key)
	}
	requirePinnedWorkflowDigest(t, "../../"+key, key, pinned)
	raw, err := os.ReadFile("../../" + key)
	if err != nil {
		t.Fatal(err)
	}
	if problems := workflowSentinelWiringErrors(raw); len(problems) != 0 {
		t.Fatalf("error-to-insight sentinel wiring drifted: %s", strings.Join(problems, "; "))
	}
}

func TestErrorToInsightWorkflowSentinelWiringRejectsDrift(t *testing.T) {
	t.Parallel()
	raw, err := os.ReadFile("../../.github/workflows/error-to-insight.yml")
	if err != nil {
		t.Fatal(err)
	}
	workflow := string(raw)
	const guard = "steps.draft_sentinel.outputs.sentinel_only != 'true'"
	const summaryGuard = "always() && " + guard
	for _, test := range []struct {
		name   string
		mutate func(string) string
	}{
		{
			name: "missing post sentinel guards",
			mutate: func(value string) string {
				return strings.ReplaceAll(value, "        if: "+guard+"\n", "")
			},
		},
		{
			name: "summary loses failure tolerant guard",
			mutate: func(value string) string {
				return strings.Replace(value, "      - name: Publish job summary\n        if: "+summaryGuard, "      - name: Publish job summary\n        if: "+guard, 1)
			},
		},
		{
			name: "unguarded summary shaped step",
			mutate: func(value string) string {
				return strings.Replace(value, "      - name: Publish job summary\n        if: "+summaryGuard, "      - name: Publish job summary\n        if: ${{ always() }}", 1)
			},
		},
		{
			name: "missing jobs api budget",
			mutate: func(value string) string {
				return strings.Replace(value, "if job_lookups >= 20:", "if job_lookups >= 2000:", 1)
			},
		},
		{
			name: "missing triage token forwarding",
			mutate: func(value string) string {
				return strings.Replace(value, "--token-env GH_TOKEN", "--token-env OTHER_TOKEN", 1)
			},
		},
		{
			name: "missing sentinel trust call sites",
			mutate: func(value string) string {
				return strings.ReplaceAll(value, "bind_sentinel_trust(run)\n", "")
			},
		},
		{
			name: "missing trust binding",
			mutate: func(value string) string {
				return strings.Replace(value, "sentinel_contract.sentinel_trust_evidence", "sentinel_contract.unrelated_trust_evidence", 1)
			},
		},
		{
			name: "missing sentinel classifier use",
			mutate: func(value string) string {
				return strings.Replace(value, "sentinel_contract.classify_sentinel_only", "sentinel_contract.unrelated_classifier", 1)
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			if problems := workflowSentinelWiringErrors([]byte(test.mutate(workflow))); len(problems) == 0 {
				t.Fatal("mutated error-to-insight workflow unexpectedly preserved the sentinel wiring contract")
			}
		})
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
