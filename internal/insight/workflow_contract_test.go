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
	ContractScripts   map[string]string `json:"contract_scripts"`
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

func stripLineHashComment(line string, requireSpaceBeforeHash bool) string {
	inSingle := false
	inDouble := false
	escaped := false
	for i := 0; i < len(line); i++ {
		ch := line[i]
		if escaped {
			escaped = false
			continue
		}
		if ch == '\\' && (inDouble || (inSingle && !requireSpaceBeforeHash)) {
			escaped = true
			continue
		}
		if ch == '\'' && !inDouble {
			inSingle = !inSingle
			continue
		}
		if ch == '"' && !inSingle {
			inDouble = !inDouble
			continue
		}
		if ch == '#' && !inSingle && !inDouble {
			if !requireSpaceBeforeHash || i == 0 || line[i-1] == ' ' || line[i-1] == '\t' {
				return strings.TrimRight(line[:i], " \t")
			}
		}
	}
	return strings.TrimRight(line, " \t")
}

func stripHashComments(script string, requireSpaceBeforeHash bool) string {
	rawLines := strings.Split(strings.ReplaceAll(script, "\r\n", "\n"), "\n")
	active := make([]string, 0, len(rawLines))
	for _, line := range rawLines {
		cleaned := stripLineHashComment(line, requireSpaceBeforeHash)
		if strings.TrimSpace(cleaned) == "" {
			continue
		}
		active = append(active, cleaned)
	}
	return "\n" + strings.Join(active, "\n") + "\n"
}

func stripShellComments(script string) string {
	return stripHashComments(script, true)
}

const canonicalDraftSentinelIf = "github.event_name == 'pull_request' && github.event.pull_request.draft == true"
const canonicalDraftSentinelRun = "echo \"::error::draft PR is not admitted; ready_for_review reruns exact validation\"\nexit 1\n"

func draftSentinelWorkflowContractErrors(raw []byte, expectedJobNames []string) []string {
	var doc map[string]any
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return []string{"workflow is not valid YAML: " + err.Error()}
	}
	jobs, ok := doc["jobs"].(map[string]any)
	if !ok {
		return []string{"workflow jobs are not an object"}
	}
	jobNames := make(map[string]int, len(jobs))
	sentinelStepCount := 0
	sentinelNameCount := 0
	var errors []string
	for jobID, rawJob := range jobs {
		job, ok := rawJob.(map[string]any)
		if !ok {
			errors = append(errors, fmt.Sprintf("workflow job %q is not an object", jobID))
			continue
		}
		if name, ok := job["name"].(string); ok {
			jobNames[name]++
		}
		rawSteps, _ := job["steps"].([]any)
		for _, rawStep := range rawSteps {
			step, ok := rawStep.(map[string]any)
			if !ok {
				continue
			}
			if step["name"] != "Reject draft pull request" {
				continue
			}
			sentinelNameCount++
			if step["if"] == canonicalDraftSentinelIf && step["run"] == canonicalDraftSentinelRun {
				sentinelStepCount++
			}
		}
	}
	for _, want := range expectedJobNames {
		if jobNames[want] != 1 {
			errors = append(errors, fmt.Sprintf("workflow missing active job name %q (count=%d)", want, jobNames[want]))
		}
	}
	if sentinelStepCount != 1 {
		errors = append(errors, fmt.Sprintf("workflow contains active canonical draft sentinel step %d times, want exactly 1", sentinelStepCount))
	}
	if sentinelNameCount != 1 {
		errors = append(errors, fmt.Sprintf("workflow contains active draft sentinel step name %d times, want exactly 1", sentinelNameCount))
	}
	activeText := stripHashComments(string(raw), true)
	if count := strings.Count(activeText, canonicalDraftSentinelStep); count != 1 {
		errors = append(errors, fmt.Sprintf("workflow active text contains canonical draft sentinel step %d times, want exactly 1", count))
	}
	return errors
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
		path             string
		configKey        string
		expectedJobNames []string
	}{
		{
			path:      "../../.github/workflows/verify.yml",
			configKey: ".github/workflows/verify.yml",
			expectedJobNames: []string{
				"verify (amd64)",
				"verify (arm64)",
				"verify-cluster",
				"verify-cluster (arm64)",
				"verify",
			},
		},
		{
			path:      "../../.github/workflows/hygiene.yml",
			configKey: ".github/workflows/hygiene.yml",
			expectedJobNames: []string{
				"Structural hygiene",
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
		if problems := draftSentinelWorkflowContractErrors(raw, test.expectedJobNames); len(problems) != 0 {
			t.Errorf("%s failed draft sentinel contract: %s", test.path, strings.Join(problems, "; "))
		}
	}
}

func TestDraftVerificationSentinelWorkflowContractRejectsCommentedDecoys(t *testing.T) {
	t.Parallel()
	verifyRaw, err := os.ReadFile("../../.github/workflows/verify.yml")
	if err != nil {
		t.Fatal(err)
	}
	commentedJob := strings.Replace(string(verifyRaw), "    name: verify (amd64)", "    # name: verify (amd64)", 1)
	if problems := draftSentinelWorkflowContractErrors([]byte(commentedJob), []string{"verify (amd64)", "verify (arm64)", "verify-cluster", "verify-cluster (arm64)", "verify"}); len(problems) == 0 {
		t.Fatal("commented-out verify job name unexpectedly passed draft sentinel workflow contract")
	}

	hygieneRaw, err := os.ReadFile("../../.github/workflows/hygiene.yml")
	if err != nil {
		t.Fatal(err)
	}
	commentedSentinel := strings.Replace(
		string(hygieneRaw),
		canonicalDraftSentinelStep,
		"# "+strings.ReplaceAll(canonicalDraftSentinelStep, "\n", "\n# "),
		1,
	)
	if problems := draftSentinelWorkflowContractErrors([]byte(commentedSentinel), []string{"Structural hygiene"}); len(problems) == 0 {
		t.Fatal("commented-out draft sentinel step unexpectedly passed draft sentinel workflow contract")
	}
}

const canonicalDraftSentinelStep = `      - name: Reject draft pull request
        if: github.event_name == 'pull_request' && github.event.pull_request.draft == true
        run: |
          echo "::error::draft PR is not admitted; ready_for_review reruns exact validation"
          exit 1`

func parseJobSteps(job map[string]any, jobName string) ([]map[string]any, []string) {
	rawSteps, ok := job["steps"].([]any)
	if !ok {
		return nil, []string{fmt.Sprintf("workflow %s steps are not a list", jobName)}
	}
	steps := make([]map[string]any, 0, len(rawSteps))
	for index, rawStep := range rawSteps {
		step, ok := rawStep.(map[string]any)
		if !ok {
			return nil, []string{fmt.Sprintf("workflow %s step %d is not an object", jobName, index)}
		}
		steps = append(steps, step)
	}
	return steps, nil
}

func validateTrustedCheckout(steps []map[string]any, jobName string) (int, []string) {
	checkoutCount := 0
	checkoutIndex := -1
	for index, step := range steps {
		if step["name"] == "Checkout default branch" {
			checkoutCount++
			checkoutIndex = index
		}
	}
	if checkoutCount != 1 {
		return -1, []string{fmt.Sprintf("%s contains default-branch checkout step %d times, want exactly 1", jobName, checkoutCount)}
	}
	var errs []string
	checkout := steps[checkoutIndex]
	if checkout["uses"] != "actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1" {
		errs = append(errs, jobName+": trusted checkout must use the pinned actions/checkout commit")
	}
	checkoutWith, _ := checkout["with"].(map[string]any)
	if checkoutWith["ref"] != "${{ github.event.repository.default_branch }}" {
		errs = append(errs, jobName+": trusted checkout must use the repository default branch ref")
	}
	if checkoutWith["persist-credentials"] != false {
		errs = append(errs, jobName+": trusted checkout must not persist credentials")
	}
	return checkoutIndex, errs
}

func jobNeedsTarget(job map[string]any, target string) bool {
	switch needs := job["needs"].(type) {
	case string:
		return needs == target
	case []any:
		for _, item := range needs {
			if s, _ := item.(string); s == target {
				return true
			}
		}
	}
	return false
}

const canonicalTriageIf = "!cancelled() && ((github.event_name != 'workflow_run' && needs.classify.result == 'skipped') || (github.event_name == 'workflow_run' && !(needs.classify.result == 'success' && needs.classify.outputs.sentinel_only == 'true') && github.event.workflow_run.head_repository.full_name == github.repository && (github.event.workflow_run.conclusion == 'failure' || github.event.workflow_run.conclusion == 'timed_out' || github.event.workflow_run.conclusion == 'startup_failure' || github.event.workflow_run.conclusion == 'action_required')))"

func normalizeWorkflowExpr(expr string) string {
	return strings.Join(strings.Fields(expr), " ")
}

func workflowSentinelWiringErrors(raw []byte) []string {
	var doc map[string]any
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return []string{"workflow is not valid YAML: " + err.Error()}
	}
	jobs, ok := doc["jobs"].(map[string]any)
	if !ok {
		return []string{"workflow jobs are not an object"}
	}
	classify, ok := jobs["classify"].(map[string]any)
	if !ok {
		return []string{"workflow is missing jobs.classify"}
	}
	triage, ok := jobs["triage"].(map[string]any)
	if !ok {
		return []string{"workflow is missing jobs.triage"}
	}
	classifySteps, errs := parseJobSteps(classify, "classify")
	if len(errs) > 0 {
		return errs
	}
	triageSteps, errs := parseJobSteps(triage, "triage")
	if len(errs) > 0 {
		return errs
	}

	var errors []string
	if _, hasConcurrency := classify["concurrency"]; hasConcurrency {
		errors = append(errors, "classify pre-job must not declare concurrency")
	}
	if perms, ok := classify["permissions"].(map[string]any); ok {
		if _, hasIssues := perms["issues"]; hasIssues {
			errors = append(errors, "classify pre-job must not request issues permission")
		}
	}
	classifyOutputs, _ := classify["outputs"].(map[string]any)
	if classifyOutputs["sentinel_only"] != "${{ steps.draft_sentinel.outputs.sentinel_only }}" {
		errors = append(errors, "classify pre-job must export sentinel_only output from draft_sentinel")
	}

	classifyCheckoutIdx, checkoutErrs := validateTrustedCheckout(classifySteps, "classify")
	errors = append(errors, checkoutErrs...)
	classifyIndex, classifyCount := -1, 0
	allowedPreSentinelSteps := map[string]bool{
		"Checkout default branch": true,
		"Detect preinstalled Go":  true,
		"Set up Go":               true,
		"Build slo-tool":          true,
	}
	for index, step := range classifySteps {
		name, _ := step["name"].(string)
		if name == "Classify draft verification sentinel" {
			classifyCount++
			classifyIndex = index
			continue
		}
		if !allowedPreSentinelSteps[name] {
			errors = append(errors, fmt.Sprintf("classify pre-job contains unexpected step %q", name))
		}
	}
	if classifyCount != 1 {
		errors = append(errors, fmt.Sprintf("classify job contains draft sentinel classifier step %d times, want exactly 1", classifyCount))
		return errors
	}
	if classifyCheckoutIdx < 0 || classifyCheckoutIdx > classifyIndex {
		errors = append(errors, "default-branch checkout must precede the draft sentinel classifier")
	}
	if classifyIndex != len(classifySteps)-1 {
		errors = append(errors, "draft sentinel classifier must be the final step of classify pre-job")
	}
	classifier := classifySteps[classifyIndex]
	if classifier["id"] != "draft_sentinel" {
		errors = append(errors, "draft sentinel classifier step must use id draft_sentinel")
	}
	if classifier["run"] != `"${RUNNER_TEMP}/bin/slo-tool" sentinel-classify` {
		errors = append(errors, "draft sentinel classifier step must execute slo-tool sentinel-classify")
	}

	if !jobNeedsTarget(triage, "classify") {
		errors = append(errors, "triage job must depend on classify")
	}
	triageIf, _ := triage["if"].(string)
	if normalizeWorkflowExpr(triageIf) != canonicalTriageIf {
		errors = append(errors, "triage job if: must match canonical fail-open admission expression")
	}

	triageCheckoutIdx, triageCheckoutErrs := validateTrustedCheckout(triageSteps, "triage")
	errors = append(errors, triageCheckoutErrs...)
	collectIndex := -1
	triageIndex := -1
	collectCount := 0
	triageCount := 0
	publishSummaryCount := 0
	requiredTriageSteps := []string{
		"Checkout default branch",
		"Set up Go",
		"Build slo-tool",
		"Ensure GitHub CLI",
		"Build chef-cli",
		"Collect error events",
		"Triage and sync issues",
		"Publish job summary",
	}
	stepCounts := make(map[string]int, len(requiredTriageSteps))
	for index, step := range triageSteps {
		name, _ := step["name"].(string)
		stepCounts[name]++
		switch name {
		case "Classify draft verification sentinel":
			errors = append(errors, "draft sentinel classifier must not run inside serialized triage job")
		case "Collect error events":
			collectCount++
			collectIndex = index
		case "Triage and sync issues":
			triageCount++
			triageIndex = index
		case "Publish job summary":
			publishSummaryCount++
			if step["if"] != "always()" {
				errors = append(errors, "Publish job summary step must be guarded by always()")
			}
		}
	}
	for _, stepName := range requiredTriageSteps {
		if stepCounts[stepName] != 1 {
			errors = append(errors, fmt.Sprintf("triage job contains step %q %d times, want exactly 1", stepName, stepCounts[stepName]))
		}
	}
	if collectCount != 1 || triageCount != 1 || publishSummaryCount != 1 {
		return errors
	}
	if triageCheckoutIdx < 0 || collectIndex <= triageCheckoutIdx || triageIndex <= collectIndex {
		errors = append(errors, "triage checkout, collect, and sync steps must run in order")
	}
	if triageSteps[collectIndex]["run"] != `"${RUNNER_TEMP}/bin/slo-tool" sentinel-collect` {
		errors = append(errors, "collect error events step must execute slo-tool sentinel-collect")
	}
	triageRun, _ := triageSteps[triageIndex]["run"].(string)
	activeTriageRun := stripShellComments(triageRun)
	if !strings.Contains(activeTriageRun, "--tracker=linear --token-env LINEAR_API_KEY") {
		errors = append(errors, "triage step must actively pass --tracker=linear --token-env LINEAR_API_KEY")
	}
	return errors
}

func stripGoLineComments(source string) string {
	lines := strings.Split(strings.ReplaceAll(source, "\r\n", "\n"), "\n")
	active := make([]string, 0, len(lines))
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "//") {
			continue
		}
		if idx := strings.Index(line, "//"); idx >= 0 && !strings.Contains(line[:idx], "://") {
			line = strings.TrimRight(line[:idx], " \t")
		}
		if strings.TrimSpace(line) != "" {
			active = append(active, line)
		}
	}
	return "\n" + strings.Join(active, "\n") + "\n"
}

func sentinelClassifierContractErrors(trustRaw, classifyRaw, collectRaw []byte) []string {
	active := stripGoLineComments(string(trustRaw) + "\n" + string(classifyRaw) + "\n" + string(collectRaw))
	requiredFragments := []string{
		`MaxWorkflowBytes = 1024 * 1024`,
		`MaxTrustConfigBytes = 64 * 1024`,
		`MaxJobsBytes = 8 * 1024 * 1024`,
		`MaxJobsPages = 10`,
		`MaxJobLookups = 20`,
		`GitHubAPIVersion = "2026-03-10"`,
		`UserAgent = "chefgroep-exec-insight/0.1.0"`,
		`CheckRedirect:`,
		`jobs?filter=latest&per_page=100&page=%d`,
		`application/vnd.github.raw+json`,
		`func ExactFailedStepNames(job map[string]any)`,
		`func ValidateJobsPayload(data any)`,
		`func ValidateTrustDigestMap(value any, expectedPaths map[string]struct{})`,
		`func VerifyPinnedFileDigest(relPath, expectedDigest, root, description string)`,
		`func TrustedWorkflowDigests(root string)`,
		`func SentinelTrustEvidence(ctx context.Context`,
		`return bytes.Equal(headBlob, defaultBlob)`,
		`jobs response is incomplete`,
		`PrioritizeProbeCandidates`,
		`if jobLookups >= MaxJobLookups`,
	}
	var errors []string
	for _, fragment := range requiredFragments {
		if !strings.Contains(active, fragment) {
			errors = append(errors, "sentinel Go package is missing active contract fragment "+fragment)
		}
	}
	return errors
}

// TestErrorToInsightWorkflowContract pins the workflow and Go sentinel package
// bytes. Changing them requires an explicit digest update in the same reviewed change.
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

	scriptKeys := []string{
		"tools/internal/sentinel/trust.go",
		"tools/internal/sentinel/classify.go",
		"tools/internal/sentinel/collect.go",
	}
	if len(config.ContractScripts) != len(scriptKeys) {
		t.Fatalf("sentinel workflow trust config covers %d contract scripts, want exactly %d", len(config.ContractScripts), len(scriptKeys))
	}
	scriptBytes := make([][]byte, 0, len(scriptKeys))
	for _, scriptKey := range scriptKeys {
		scriptPinned, ok := config.ContractScripts[scriptKey]
		if !ok {
			t.Fatalf("sentinel workflow trust config missing contract script %s", scriptKey)
		}
		requirePinnedWorkflowDigest(t, "../../"+scriptKey, scriptKey, scriptPinned)
		scriptRaw, err := os.ReadFile("../../" + scriptKey)
		if err != nil {
			t.Fatal(err)
		}
		scriptBytes = append(scriptBytes, scriptRaw)
	}
	if problems := sentinelClassifierContractErrors(scriptBytes[0], scriptBytes[1], scriptBytes[2]); len(problems) != 0 {
		t.Fatalf("sentinel classifier contract drifted: %s", strings.Join(problems, "; "))
	}
}

func TestSentinelClassifierContractRejectsDrift(t *testing.T) {
	t.Parallel()
	trustRaw, err := os.ReadFile("../../tools/internal/sentinel/trust.go")
	if err != nil {
		t.Fatal(err)
	}
	classifyRaw, err := os.ReadFile("../../tools/internal/sentinel/classify.go")
	if err != nil {
		t.Fatal(err)
	}
	collectRaw, err := os.ReadFile("../../tools/internal/sentinel/collect.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name   string
		mutate func(string, string, string) (string, string, string)
	}{
		{
			name: "missing head vs default equality check",
			mutate: func(tr, cl, co string) (string, string, string) {
				return strings.Replace(tr, "return bytes.Equal(headBlob, defaultBlob)", "return true", 1), cl, co
			},
		},
		{
			name: "commented out head vs default equality check",
			mutate: func(tr, cl, co string) (string, string, string) {
				return strings.Replace(tr, "return bytes.Equal(headBlob, defaultBlob)", "return true // return bytes.Equal(headBlob, defaultBlob)", 1), cl, co
			},
		},
		{
			name: "missing jobs api lookup budget",
			mutate: func(tr, cl, co string) (string, string, string) {
				return tr, cl, strings.Replace(co, "if jobLookups >= MaxJobLookups", "if jobLookups >= 2000", 1)
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			tr, cl, co := test.mutate(string(trustRaw), string(classifyRaw), string(collectRaw))
			if problems := sentinelClassifierContractErrors([]byte(tr), []byte(cl), []byte(co)); len(problems) == 0 {
				t.Fatal("mutated sentinel package unexpectedly preserved the contract")
			}
		})
	}
}

func TestErrorToInsightWorkflowSentinelWiringRejectsDrift(t *testing.T) {
	t.Parallel()
	raw, err := os.ReadFile("../../.github/workflows/error-to-insight.yml")
	if err != nil {
		t.Fatal(err)
	}
	workflow := string(raw)
	for _, test := range []struct {
		name   string
		mutate func(string) string
	}{
		{
			name: "missing sentinel_only guard on triage job",
			mutate: func(value string) string {
				return strings.ReplaceAll(value, "!(needs.classify.result == 'success' && needs.classify.outputs.sentinel_only == 'true') &&", "")
			},
		},
		{
			name: "fail-closed classify success requirement on triage job",
			mutate: func(value string) string {
				return strings.Replace(
					value,
					"!(needs.classify.result == 'success' && needs.classify.outputs.sentinel_only == 'true')",
					"needs.classify.result == 'success' && needs.classify.outputs.sentinel_only != 'true'",
					1,
				)
			},
		},
		{
			name: "bypassing OR branch appended to triage job if",
			mutate: func(value string) string {
				return strings.Replace(
					value,
					"github.event.workflow_run.conclusion == 'action_required')))",
					"github.event.workflow_run.conclusion == 'action_required')) || (github.event_name == 'workflow_run' && github.event.workflow_run.conclusion == 'failure'))",
					1,
				)
			},
		},
		{
			name: "missing needs classify on triage job",
			mutate: func(value string) string {
				return strings.Replace(value, "    needs: classify\n", "", 1)
			},
		},
		{
			name: "classify pre-job acquires concurrency group",
			mutate: func(value string) string {
				return strings.Replace(value, "    name: Classify draft verification sentinel\n", "    name: Classify draft verification sentinel\n    concurrency:\n      group: error-to-insight\n      cancel-in-progress: false\n", 1)
			},
		},
		{
			name: "classify pre-job requests issues permission",
			mutate: func(value string) string {
				return strings.Replace(value, "      actions: read\n    runs-on: [\"self-hosted\", \"Linux\", \"ARM64\", \"slo-arm64\", \"lanes-arm64\"]\n    timeout-minutes: 10", "      actions: read\n      issues: write\n    runs-on: [\"self-hosted\", \"Linux\", \"ARM64\", \"slo-arm64\", \"lanes-arm64\"]\n    timeout-minutes: 10", 1)
			},
		},
		{
			name: "unexpected step inserted in classify pre-job",
			mutate: func(value string) string {
				extra := "      - name: Extra unguarded setup\n        run: echo hi\n\n"
				return strings.Replace(value, "      - name: Classify draft verification sentinel\n", extra+"      - name: Classify draft verification sentinel\n", 1)
			},
		},
		{
			name: "summary loses failure tolerant guard",
			mutate: func(value string) string {
				return strings.Replace(value, "      - name: Publish job summary\n        if: always()", "      - name: Publish job summary\n        if: success()", 1)
			},
		},
		{
			name: "missing trusted checkout step",
			mutate: func(value string) string {
				return strings.Replace(value, "Checkout default branch", "Checkout trusted source", 1)
			},
		},
		{
			name: "trusted checkout repointed to workflow head",
			mutate: func(value string) string {
				return strings.Replace(value, "ref: ${{ github.event.repository.default_branch }}", "ref: ${{ github.event.workflow_run.head_sha }}", 1)
			},
		},
		{
			name: "classifier repointed away from slo-tool",
			mutate: func(value string) string {
				return strings.Replace(value, `sentinel-classify`, `other-command`, 1)
			},
		},
		{
			name: "collector repointed away from slo-tool",
			mutate: func(value string) string {
				return strings.Replace(value, `sentinel-collect`, `other-collect`, 1)
			},
		},
		{
			name: "missing triage token forwarding",
			mutate: func(value string) string {
				return strings.Replace(value, "--token-env LINEAR_API_KEY", "--token-env OTHER_TOKEN", 1)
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

type actionsExprEval struct {
	tokens    []string
	pos       int
	cancelled bool
	vars      map[string]string
}

func tokenizeActionsExpr(expr string) []string {
	var tokens []string
	for i := 0; i < len(expr); {
		ch := expr[i]
		if ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r' {
			i++
			continue
		}
		if i+1 < len(expr) {
			two := expr[i : i+2]
			if two == "&&" || two == "||" || two == "==" || two == "!=" {
				tokens = append(tokens, two)
				i += 2
				continue
			}
		}
		if ch == '(' || ch == ')' || ch == '!' {
			tokens = append(tokens, string(ch))
			i++
			continue
		}
		if ch == '\'' {
			end := i + 1
			for end < len(expr) && expr[end] != '\'' {
				end++
			}
			if end < len(expr) {
				end++
			}
			tokens = append(tokens, expr[i:end])
			i = end
			continue
		}
		start := i
		for i < len(expr) && (expr[i] == '.' || expr[i] == '_' || expr[i] == '-' ||
			(expr[i] >= 'a' && expr[i] <= 'z') || (expr[i] >= 'A' && expr[i] <= 'Z') ||
			(expr[i] >= '0' && expr[i] <= '9')) {
			i++
		}
		if i == start {
			tokens = append(tokens, string(expr[i]))
			i++
			continue
		}
		tokens = append(tokens, expr[start:i])
	}
	return tokens
}

func (e *actionsExprEval) peek() string {
	if e.pos >= len(e.tokens) {
		return ""
	}
	return e.tokens[e.pos]
}

func (e *actionsExprEval) parseOr() (bool, error) {
	left, err := e.parseAnd()
	if err != nil {
		return false, err
	}
	for e.peek() == "||" {
		e.pos++
		right, err := e.parseAnd()
		if err != nil {
			return false, err
		}
		left = left || right
	}
	return left, nil
}

func (e *actionsExprEval) parseAnd() (bool, error) {
	left, err := e.parseUnary()
	if err != nil {
		return false, err
	}
	for e.peek() == "&&" {
		e.pos++
		right, err := e.parseUnary()
		if err != nil {
			return false, err
		}
		left = left && right
	}
	return left, nil
}

func (e *actionsExprEval) parseUnary() (bool, error) {
	if e.peek() == "!" {
		e.pos++
		val, err := e.parseUnary()
		return !val, err
	}
	if e.peek() == "(" {
		e.pos++
		val, err := e.parseOr()
		if err != nil {
			return false, err
		}
		if e.peek() != ")" {
			return false, fmt.Errorf("expected ')', got %q", e.peek())
		}
		e.pos++
		return val, nil
	}
	if e.peek() == "cancelled" {
		e.pos++
		if e.peek() != "(" {
			return false, fmt.Errorf("expected '(' after cancelled")
		}
		e.pos++
		if e.peek() != ")" {
			return false, fmt.Errorf("expected ')' after cancelled(")
		}
		e.pos++
		return e.cancelled, nil
	}
	lhs, err := e.parseValue()
	if err != nil {
		return false, err
	}
	op := e.peek()
	if op != "==" && op != "!=" {
		return false, fmt.Errorf("expected comparison operator, got %q", op)
	}
	e.pos++
	rhs, err := e.parseValue()
	if err != nil {
		return false, err
	}
	if op == "==" {
		return lhs == rhs, nil
	}
	return lhs != rhs, nil
}

func (e *actionsExprEval) parseValue() (string, error) {
	tok := e.peek()
	if tok == "" {
		return "", fmt.Errorf("unexpected end of expression")
	}
	e.pos++
	if len(tok) >= 2 && tok[0] == '\'' && tok[len(tok)-1] == '\'' {
		return tok[1 : len(tok)-1], nil
	}
	return e.vars[tok], nil
}

func evalActionsIf(expr string, cancelled bool, vars map[string]string) (bool, error) {
	eval := &actionsExprEval{
		tokens:    tokenizeActionsExpr(expr),
		cancelled: cancelled,
		vars:      vars,
	}
	res, err := eval.parseOr()
	if err != nil {
		return false, err
	}
	if eval.pos != len(eval.tokens) {
		return false, fmt.Errorf("unexpected trailing token %q", eval.peek())
	}
	return res, nil
}

func TestErrorToInsightTriageAdmissionMatrix(t *testing.T) {
	t.Parallel()
	raw, err := os.ReadFile("../../.github/workflows/error-to-insight.yml")
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	jobs := doc["jobs"].(map[string]any)
	triage := jobs["triage"].(map[string]any)
	triageIf, _ := triage["if"].(string)

	const repo = "GroepOnline/Smart-load-orchestra"
	for _, tc := range []struct {
		name           string
		cancelled      bool
		eventName      string
		classifyResult string
		sentinelOnly   string
		headRepo       string
		conclusion     string
		want           bool
	}{
		{
			name:           "same-repo failure fails open when classify fails",
			eventName:      "workflow_run",
			classifyResult: "failure",
			sentinelOnly:   "",
			headRepo:       repo,
			conclusion:     "failure",
			want:           true,
		},
		{
			name:           "same-repo failure fails open when classify is unexpectedly skipped",
			eventName:      "workflow_run",
			classifyResult: "skipped",
			sentinelOnly:   "",
			headRepo:       repo,
			conclusion:     "failure",
			want:           true,
		},
		{
			name:           "classify failure never suppresses even with sentinel_only true",
			eventName:      "workflow_run",
			classifyResult: "failure",
			sentinelOnly:   "true",
			headRepo:       repo,
			conclusion:     "failure",
			want:           true,
		},
		{
			name:           "same-repo timed_out fails open when classify fails",
			eventName:      "workflow_run",
			classifyResult: "failure",
			headRepo:       repo,
			conclusion:     "timed_out",
			want:           true,
		},
		{
			name:           "same-repo startup_failure fails open when classify fails",
			eventName:      "workflow_run",
			classifyResult: "failure",
			headRepo:       repo,
			conclusion:     "startup_failure",
			want:           true,
		},
		{
			name:           "same-repo action_required fails open when classify fails",
			eventName:      "workflow_run",
			classifyResult: "failure",
			headRepo:       repo,
			conclusion:     "action_required",
			want:           true,
		},
		{
			name:           "positive sentinel_only draft run suppressed before queue",
			eventName:      "workflow_run",
			classifyResult: "success",
			sentinelOnly:   "true",
			headRepo:       repo,
			conclusion:     "failure",
			want:           false,
		},
		{
			name:           "mixed or non-sentinel failure admitted when classify succeeds false",
			eventName:      "workflow_run",
			classifyResult: "success",
			sentinelOnly:   "false",
			headRepo:       repo,
			conclusion:     "failure",
			want:           true,
		},
		{
			name:           "unknown empty output admitted when classify succeeds",
			eventName:      "workflow_run",
			classifyResult: "success",
			sentinelOnly:   "",
			headRepo:       repo,
			conclusion:     "failure",
			want:           true,
		},
		{
			name:           "healthy workflow completion excluded from incident queue",
			eventName:      "workflow_run",
			classifyResult: "skipped",
			headRepo:       repo,
			conclusion:     "success",
			want:           false,
		},
		{
			name:           "fork workflow failure blocked when classify skipped",
			eventName:      "workflow_run",
			classifyResult: "skipped",
			headRepo:       "external/Smart-load-orchestra",
			conclusion:     "failure",
			want:           false,
		},
		{
			name:           "fork workflow failure blocked even if classify failed",
			eventName:      "workflow_run",
			classifyResult: "failure",
			headRepo:       "external/Smart-load-orchestra",
			conclusion:     "failure",
			want:           false,
		},
		{
			name:           "cancelled workflow run blocked",
			cancelled:      true,
			eventName:      "workflow_run",
			classifyResult: "failure",
			headRepo:       repo,
			conclusion:     "failure",
			want:           false,
		},
		{
			name:           "schedule bypasses classify into triage",
			eventName:      "schedule",
			classifyResult: "skipped",
			want:           true,
		},
		{
			name:           "workflow_dispatch bypasses classify into triage",
			eventName:      "workflow_dispatch",
			classifyResult: "skipped",
			want:           true,
		},
		{
			name:           "repository_dispatch bypasses classify into triage",
			eventName:      "repository_dispatch",
			classifyResult: "skipped",
			want:           true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := evalActionsIf(triageIf, tc.cancelled, map[string]string{
				"github.event_name": tc.eventName,
				"github.repository": repo,
				"github.event.workflow_run.head_repository.full_name": tc.headRepo,
				"github.event.workflow_run.conclusion":                tc.conclusion,
				"needs.classify.result":                               tc.classifyResult,
				"needs.classify.outputs.sentinel_only":                tc.sentinelOnly,
			})
			if err != nil {
				t.Fatalf("evaluate triage if: %v", err)
			}
			if got != tc.want {
				t.Errorf("triage if evaluated to %v, want %v", got, tc.want)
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
