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
	checkoutCount := 0
	collectCount := 0
	triageCount := 0
	for index, step := range steps {
		switch step["name"] {
		case "Checkout default branch":
			checkoutCount++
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
	if checkoutCount != 1 {
		errors = append(errors, fmt.Sprintf("workflow contains default-branch checkout step %d times, want exactly 1", checkoutCount))
		return errors
	}
	if checkoutIndex < 0 || checkoutIndex > classifyIndex {
		errors = append(errors, "default-branch checkout must precede the draft sentinel classifier")
		return errors
	}
	checkout := steps[checkoutIndex]
	if checkout["uses"] != "actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1" {
		errors = append(errors, "trusted checkout must use the pinned actions/checkout commit")
	}
	checkoutWith, _ := checkout["with"].(map[string]any)
	if checkoutWith["ref"] != "${{ github.event.repository.default_branch }}" {
		errors = append(errors, "trusted checkout must use the repository default branch ref")
	}
	if checkoutWith["persist-credentials"] != false {
		errors = append(errors, "trusted checkout must not persist credentials")
	}
	classifier := steps[classifyIndex]
	if classifier["id"] != "draft_sentinel" {
		errors = append(errors, "draft sentinel classifier step must use id draft_sentinel")
	}
	if classifier["run"] != `"${RUNNER_TEMP}/bin/slo-tool" sentinel-classify` {
		errors = append(errors, "draft sentinel classifier step must execute slo-tool sentinel-classify")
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
	allowedPreSentinelSteps := map[string]bool{
		"Checkout default branch": true,
		"Set up Go":               true,
		"Build slo-tool":          true,
	}
	requiredGuardedSteps := []string{
		"Ensure GitHub CLI",
		"Build chef-cli",
		"Ensure insight label exists",
		"Collect error events",
		"Triage and sync issues",
		"Publish job summary",
	}
	guardedStepCounts := make(map[string]int, len(requiredGuardedSteps))
	publishSummaryCount := 0
	for index, step := range steps {
		if index == classifyIndex {
			continue
		}
		name, _ := step["name"].(string)
		if index < classifyIndex {
			if !allowedPreSentinelSteps[name] {
				errors = append(errors, fmt.Sprintf("pre-sentinel step %q must run after sentinel classification and be guarded by %q", name, guard))
			}
			continue
		}
		want := guard
		if name == "Publish job summary" {
			publishSummaryCount++
			want = summaryGuard
		}
		if step["if"] != want {
			errors = append(errors, fmt.Sprintf("post-sentinel step %q must be guarded by %q", name, want))
		}
		guardedStepCounts[name]++
	}
	for _, stepName := range requiredGuardedSteps {
		if guardedStepCounts[stepName] != 1 {
			errors = append(errors, fmt.Sprintf("workflow contains guarded post-sentinel step %q %d times, want exactly 1", stepName, guardedStepCounts[stepName]))
		}
	}
	if publishSummaryCount != 1 {
		errors = append(errors, fmt.Sprintf("workflow contains %d publish summary steps, want exactly 1", publishSummaryCount))
	}

	if steps[collectIndex]["run"] != `"${RUNNER_TEMP}/bin/slo-tool" sentinel-collect` {
		errors = append(errors, "collect error events step must execute slo-tool sentinel-collect")
	}
	triageRun, _ := steps[triageIndex]["run"].(string)
	activeTriageRun := stripShellComments(triageRun)
	if !strings.Contains(activeTriageRun, "--token-env GH_TOKEN") {
		errors = append(errors, "triage step must actively pass the token through --token-env GH_TOKEN")
	}
	if triageIndex <= classifyIndex {
		errors = append(errors, "triage step must run after sentinel classification")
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
			name: "guarded setup step moved before classifier without guard",
			mutate: func(value string) string {
				ensureGH := "      - name: Ensure GitHub CLI\n        if: " + guard + "\n        run: bash tools/ensure-gh.sh\n\n"
				ensureGHUnguarded := "      - name: Ensure GitHub CLI\n        run: bash tools/ensure-gh.sh\n\n"
				withoutStep := strings.Replace(value, ensureGH, "", 1)
				return strings.Replace(withoutStep, "      - name: Classify draft verification sentinel\n", ensureGHUnguarded+"      - name: Classify draft verification sentinel\n", 1)
			},
		},
		{
			name: "unexpected step inserted before classifier",
			mutate: func(value string) string {
				extra := "      - name: Extra unguarded setup\n        run: echo hi\n\n"
				return strings.Replace(value, "      - name: Classify draft verification sentinel\n", extra+"      - name: Classify draft verification sentinel\n", 1)
			},
		},
		{
			name: "summary loses failure tolerant guard",
			mutate: func(value string) string {
				return strings.Replace(value, "      - name: Publish job summary\n        if: "+summaryGuard, "      - name: Publish job summary\n        if: "+guard, 1)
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
				return strings.Replace(value, "--token-env GH_TOKEN", "--token-env OTHER_TOKEN", 1)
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
