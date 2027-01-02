package main

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/tools/internal/verifygate"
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
		"packages/orchestra-sdk",
		`"make", "verify-mobile-ui"`,
		`"verify-mobile-ui"`,
		"web/mobile",
		"package.json",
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
}

func TestVerifyGateFailsClosedOnNonExecutableHygieneScript(t *testing.T) {
	dir := t.TempDir()
	receiptDir := filepath.Join(t.TempDir(), "receipts")

	writeFile := func(rel, content string, mode os.FileMode) {
		t.Helper()
		full := filepath.Join(dir, rel)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), mode); err != nil {
			t.Fatal(err)
		}
	}
	writeFile("go.mod", "module example.com/hygienecontract\n\ngo 1.24\n", 0o644)
	writeFile("main.go", "package main\n\nfunc main() {}\n", 0o644)
	writeFile("tools/check-agents-md.sh", "#!/bin/sh\nexit 0\n", 0o644)

	for _, args := range [][]string{
		{"init", "-b", "main"},
		{"config", "user.name", "Test Bot"},
		{"config", "user.email", "test@example.invalid"},
		{"add", "."},
		{"commit", "-m", "initial"},
	} {
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}

	t.Setenv("SLO_GATE_RECEIPT_DIR", receiptDir)
	t.Setenv("SLO_GATE_ALLOW_MISSING_GOVULNCHECK", "1")
	t.Chdir(dir)

	var stdout, stderr bytes.Buffer
	rc := verifygate.Run([]string{"run", "--skip-openapi", "--skip-lint", "--skip-cluster"}, &stdout, &stderr)
	if rc == 0 {
		t.Fatalf("expected verify-gate run to fail closed on non-executable hygiene script, stdout=%s", stdout.String())
	}
	if !strings.Contains(stderr.String(), "tools/check-agents-md.sh") || !strings.Contains(stderr.String(), "chmod +x") {
		t.Fatalf("expected chmod +x error for tools/check-agents-md.sh, got stderr=%q", stderr.String())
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

	mobileJob, ok := vJobs["verify-mobile-ui"]
	if !ok {
		t.Fatal("verify.yml missing verify-mobile-ui job")
	}
	mobileStep := findStep(t, jobSteps(t, mobileJob), "Lint, type-check, build, test, and verify mobile UI dist parity")
	if got, _ := mobileStep["run"].(string); strings.TrimSpace(got) != "make verify-mobile-ui" {
		t.Errorf("verify.yml verify-mobile-ui run=%q, want %q", got, "make verify-mobile-ui")
	}

	verifyJob := vJobs["verify"]
	requireStep := findStep(t, jobSteps(t, verifyJob), "Require both architectures and both cluster lanes")
	requireEnv, _ := requireStep["env"].(map[string]any)
	if requireEnv["MOBILE_UI_RESULT"] != "${{ needs['verify-mobile-ui'].result }}" {
		t.Errorf("verify require step MOBILE_UI_RESULT=%#v", requireEnv["MOBILE_UI_RESULT"])
	}
	if run, _ := requireStep["run"].(string); !strings.Contains(run, `test "$MOBILE_UI_RESULT" = success`) {
		t.Errorf("verify require step must assert MOBILE_UI_RESULT == success, got %q", run)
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
