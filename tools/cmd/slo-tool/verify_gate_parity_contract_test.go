package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestVerifyGateMatchesRequiredWorkflowChecks(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)

	assertVerifyWorkflowRequiresLocalGateChecks(t)
	hygieneScripts := assertHygieneWorkflowScripts(t)

	gateSrc := readRepoFile(t, filepath.Join(root, "tools", "internal", "verifygate", "gate.go"))
	for _, token := range []string{
		"./tools/ilb-autoresearch",
		"--deterministic-only",
		"--baseline",
		"configs/ilb-autoresearch-baseline.jsonl",
		`"ilb-autoresearch"`,
		`"make", "verify-ts-sdk"`,
		`"verify-ts-sdk"`,
		"packages/orchestra-sdk/package.json",
	} {
		if !strings.Contains(gateSrc, token) {
			t.Errorf("tools/internal/verifygate/gate.go missing required CI parity wiring %q", token)
		}
	}

	checksSrc := readRepoFile(t, filepath.Join(root, "tools", "internal", "verifygate", "checks.go"))
	for _, script := range hygieneScripts {
		if !strings.Contains(checksSrc, script) {
			t.Errorf("tools/internal/verifygate/checks.go missing required hygiene script %q", script)
		}
	}
	if strings.Contains(checksSrc, "isExecutable(") {
		t.Error("tools/internal/verifygate/checks.go must not silently skip hygiene scripts with isExecutable()")
	}
	if !strings.Contains(checksSrc, "info.Mode()&0o111 == 0") || !strings.Contains(checksSrc, "chmod +x") {
		t.Error("tools/internal/verifygate/checks.go must fail closed with chmod +x guidance on non-executable hygiene scripts")
	}
}

func assertVerifyWorkflowRequiresLocalGateChecks(t *testing.T) {
	t.Helper()
	vJobs := workflowJobs(t, loadWorkflowMap(t, ".github/workflows/verify.yml"))

	const wantILB = "go run ./tools/ilb-autoresearch --deterministic-only --baseline configs/ilb-autoresearch-baseline.jsonl"
	for _, jobName := range []string{"native-amd64", "native-arm64"} {
		job, ok := vJobs[jobName]
		if !ok {
			t.Fatalf("verify.yml missing job %q", jobName)
		}
		step := findStep(t, jobSteps(t, job), "Run deterministic ILB autoresearch gate")
		if got, _ := step["run"].(string); strings.TrimSpace(got) != wantILB {
			t.Errorf("verify.yml %s ilb-autoresearch run=%q, want %q", jobName, got, wantILB)
		}
	}

	tsJob, ok := vJobs["verify-ts-sdk"]
	if !ok {
		t.Fatal("verify.yml missing verify-ts-sdk job")
	}
	tsStep := findStep(t, jobSteps(t, tsJob), "Build and test @groeponline/orchestra-sdk")
	if got, _ := tsStep["run"].(string); strings.TrimSpace(got) != "make verify-ts-sdk" {
		t.Errorf("verify.yml verify-ts-sdk run=%q, want %q", got, "make verify-ts-sdk")
	}
}

func assertHygieneWorkflowScripts(t *testing.T) []string {
	t.Helper()
	hJobs := workflowJobs(t, loadWorkflowMap(t, ".github/workflows/hygiene.yml"))
	hygieneJob, ok := hJobs["hygiene"]
	if !ok {
		t.Fatal("hygiene.yml missing hygiene job")
	}
	steps := jobSteps(t, hygieneJob)

	required := []string{
		"tools/check-agents-md.sh",
		"tools/check-large-files.sh",
		"tools/check-todo-debt.sh",
		"tools/check-tooling-hygiene.sh",
		"tools/check-hygiene.sh",
	}
	var allRuns strings.Builder
	for _, step := range steps {
		if run, ok := step["run"].(string); ok {
			allRuns.WriteString(run)
			allRuns.WriteByte('\n')
		}
	}
	combined := allRuns.String()
	for _, script := range required {
		if !strings.Contains(combined, script) {
			t.Errorf("hygiene.yml hygiene job missing expected script %q", script)
		}
	}
	return required
}

func readRepoFile(t *testing.T, path string) string {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return string(raw)
}
