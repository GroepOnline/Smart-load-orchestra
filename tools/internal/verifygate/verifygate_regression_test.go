package verifygate

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestScanFilesForPatternsFailsClosedOnOversizedLine(t *testing.T) {
	root := t.TempDir()
	longLine := strings.Repeat("a", 4*1024*1024+64)
	fakeToken := "ghp_" + strings.Repeat("ZyXwVu9876", 3)
	content := longLine + "\ntok=" + fakeToken + "\n"
	if err := os.WriteFile(filepath.Join(root, "huge.txt"), []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	err := scanFilesForPatterns(root, []string{"huge.txt"})
	if err == nil {
		t.Fatal("expected fail-closed error on oversized line exceeding scanner buffer, got nil")
	}
	if !strings.Contains(err.Error(), "secret/conflict scanner failed on huge.txt") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestExecuteGateChecksMakefileOmitsGoTestRace(t *testing.T) {
	dir, _ := initTempGitRepo(t)
	makefile := ".PHONY: verify-unit-pbt-cov\nverify-unit-pbt-cov:\n\t@echo ok-cov\n"
	if err := os.WriteFile(filepath.Join(dir, "GNUmakefile"), []byte(makefile), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"add", "GNUmakefile"},
		{"commit", "-m", "add makefile"},
	} {
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}

	t.Setenv("SLO_GATE_ALLOW_MISSING_GOVULNCHECK", "1")
	env := os.Environ()
	opts := runOptions{skipOpenAPI: true, skipLint: true, skipCluster: true}
	var stdout, stderr bytes.Buffer
	checks, err := executeGateChecks(dir, env, opts, &stdout, &stderr)
	if err != nil {
		t.Fatalf("executeGateChecks: %v\nstdout=%s\nstderr=%s", err, stdout.String(), stderr.String())
	}
	if strings.Contains(checks, "go-test-race") {
		t.Fatalf("expected Makefile branch to omit go-test-race from checks, got %q", checks)
	}
	if !strings.Contains(checks, "verify-unit-pbt-cov") {
		t.Fatalf("expected verify-unit-pbt-cov in checks, got %q", checks)
	}
	if strings.Contains(stdout.String(), "PASS: go-test-race") {
		t.Fatalf("expected stdout to omit PASS: go-test-race, got:\n%s", stdout.String())
	}
	if !strings.Contains(stdout.String(), "PASS: verify-unit-pbt-cov") {
		t.Fatalf("expected stdout to include PASS: verify-unit-pbt-cov, got:\n%s", stdout.String())
	}
}

func TestVerifyGateShimPrefersRepoSourceOverPathBinary(t *testing.T) {
	root, err := filepath.Abs("../../..")
	if err != nil {
		t.Fatal(err)
	}
	cleanRepo, _ := initTempGitRepo(t)
	fakeBinDir := t.TempDir()
	staleTool := filepath.Join(fakeBinDir, "slo-tool")
	if err := os.WriteFile(staleTool, []byte("#!/bin/sh\necho STALE_PATH_TOOL >&2\nexit 99\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	cmd := exec.Command("/bin/sh", filepath.Join(root, "scripts", "verify-gate.sh"), "check-clean")
	cmd.Dir = cleanRepo
	cmd.Env = envWithPrependedPath(fakeBinDir)
	out, err := cmd.CombinedOutput()
	if strings.Contains(string(out), "STALE_PATH_TOOL") {
		t.Fatalf("verify-gate.sh executed stale PATH slo-tool instead of building from repo source:\n%s", string(out))
	}
	if err != nil {
		t.Fatalf("expected repo-built slo-tool check-clean to succeed on clean repo: %v\n%s", err, string(out))
	}
	if !strings.Contains(string(out), "OK: working tree is clean") {
		t.Fatalf("expected positive output from repo-built slo-tool, got:\n%s", string(out))
	}
}

func TestVerifyGateShimFallsBackToPathWhenGoBuildFails(t *testing.T) {
	root, err := filepath.Abs("../../..")
	if err != nil {
		t.Fatal(err)
	}
	fakeBinDir := t.TempDir()
	failingGo := filepath.Join(fakeBinDir, "go")
	if err := os.WriteFile(failingGo, []byte("#!/bin/sh\nexit 1\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	fallbackTool := filepath.Join(fakeBinDir, "slo-tool")
	if err := os.WriteFile(fallbackTool, []byte("#!/bin/sh\necho PATH_FALLBACK_OK\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	cmd := exec.Command("/bin/sh", filepath.Join(root, "scripts", "verify-gate.sh"), "check-clean")
	cmd.Dir = root
	cmd.Env = envWithPrependedPath(fakeBinDir)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("expected PATH fallback when go build fails, got %v:\n%s", err, string(out))
	}
	if !strings.Contains(string(out), "PATH_FALLBACK_OK") {
		t.Fatalf("expected PATH fallback output, got:\n%s", string(out))
	}
}

func envWithPrependedPath(dir string) []string {
	var env []string
	for _, entry := range os.Environ() {
		if strings.HasPrefix(entry, "SLO_TOOL_BIN=") {
			continue
		}
		if strings.HasPrefix(entry, "PATH=") {
			env = append(env, "PATH="+dir+":"+strings.TrimPrefix(entry, "PATH="))
			continue
		}
		env = append(env, entry)
	}
	return env
}
