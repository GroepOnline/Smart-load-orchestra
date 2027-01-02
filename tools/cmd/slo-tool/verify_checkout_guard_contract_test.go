package main

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

const verifyCheckoutGuardStepName = "Verify checkout integrity"

func assertCheckoutHardeningOptions(t *testing.T, jobID string, step map[string]any) {
	t.Helper()
	withMap, _ := step["with"].(map[string]any)
	if clean, ok := withMap["clean"].(bool); !ok || !clean {
		t.Errorf("verify.yml job %s checkout must explicitly set clean: true, got %#v", jobID, withMap["clean"])
	}
	if safeDir, ok := withMap["set-safe-directory"].(bool); !ok || !safeDir {
		t.Errorf("verify.yml job %s checkout must explicitly set set-safe-directory: true, got %#v", jobID, withMap["set-safe-directory"])
	}
	if persist, ok := withMap["persist-credentials"].(bool); !ok || persist {
		t.Errorf("verify.yml job %s checkout must explicitly set persist-credentials: false, got %#v", jobID, withMap["persist-credentials"])
	}
}

func assertCheckoutGuardScript(t *testing.T, jobID, script string) {
	t.Helper()
	requiredFragments := []string{
		"go.mod",
		"pwd",
		"git status --short",
		"git rev-parse HEAD",
		"sparseCheckout",
		"git sparse-checkout disable || true",
		"git reset --hard HEAD && git clean -fdx",
		"test -f go.mod",
	}
	for _, frag := range requiredFragments {
		if !strings.Contains(script, frag) {
			t.Errorf("verify.yml job %s %q missing required fragment %q", jobID, verifyCheckoutGuardStepName, frag)
		}
	}
}

func TestVerifyWorkflowCheckoutIntegrityGuardContract(t *testing.T) {
	t.Parallel()
	jobs := workflowJobs(t, loadWorkflowMap(t, ".github/workflows/verify.yml"))
	checkedJobs := 0
	for jobID, job := range jobs {
		steps := jobSteps(t, job)
		for idx, step := range steps {
			uses, _ := step["uses"].(string)
			if !strings.HasPrefix(uses, "actions/checkout@") {
				continue
			}
			checkedJobs++
			assertCheckoutHardeningOptions(t, jobID, step)
			if idx+1 >= len(steps) {
				t.Fatalf("verify.yml job %s has no step after actions/checkout", jobID)
			}
			guard := steps[idx+1]
			if guard["name"] != verifyCheckoutGuardStepName {
				t.Fatalf("verify.yml job %s step after checkout = %v, want %q", jobID, guard["name"], verifyCheckoutGuardStepName)
			}
			if checkoutIf, _ := step["if"].(string); checkoutIf != "" {
				if guardIf, _ := guard["if"].(string); guardIf != checkoutIf {
					t.Errorf("verify.yml job %s %q if=%q, want %q", jobID, verifyCheckoutGuardStepName, guardIf, checkoutIf)
				}
			}
			script, _ := guard["run"].(string)
			assertCheckoutGuardScript(t, jobID, script)
		}
	}
	if checkedJobs < 7 {
		t.Fatalf("expected at least 7 verify.yml jobs with actions/checkout, found %d", checkedJobs)
	}
}

func runGitCommand(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME=Test",
		"GIT_AUTHOR_EMAIL=test@example.com",
		"GIT_COMMITTER_NAME=Test",
		"GIT_COMMITTER_EMAIL=test@example.com",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v failed: %v\n%s", args, err, out)
	}
	return string(out)
}

func initTestRepo(t *testing.T, withGoMod bool) string {
	t.Helper()
	dir := t.TempDir()
	runGitCommand(t, dir, "init", "-b", "main")
	if withGoMod {
		if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte("module example.com/test\n\ngo 1.27.5\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.MkdirAll(filepath.Join(dir, "tools"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "tools", "ensure-gh.sh"), []byte("#!/usr/bin/env bash\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	runGitCommand(t, dir, "add", ".")
	runGitCommand(t, dir, "commit", "-m", "initial commit")
	return dir
}

func runVerifyCheckoutScript(t *testing.T, dir, script string) (int, string) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "bash", "-c", script)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err == nil {
		return 0, string(out)
	}
	if exitErr, ok := errors.AsType[*exec.ExitError](err); ok {
		return exitErr.ExitCode(), string(out)
	}
	t.Fatalf("failed to execute verify checkout script: %v", err)
	return -1, ""
}

func TestVerifyCheckoutGuardRecoversSparseAndDirtyWorktrees(t *testing.T) {
	t.Parallel()
	jobs := workflowJobs(t, loadWorkflowMap(t, ".github/workflows/verify.yml"))
	guardStep := findStep(t, jobSteps(t, jobs["native-arm64"]), verifyCheckoutGuardStepName)
	script, _ := guardStep["run"].(string)

	t.Run("healthy checkout exits fast without warning", func(t *testing.T) {
		t.Parallel()
		dir := initTestRepo(t, true)
		code, out := runVerifyCheckoutScript(t, dir, script)
		if code != 0 {
			t.Fatalf("exit code=%d, want 0\n%s", code, out)
		}
		if strings.Contains(out, "::warning::") {
			t.Errorf("healthy checkout unexpectedly emitted warning:\n%s", out)
		}
	})

	t.Run("recovers from stale non-cone sparse-checkout", func(t *testing.T) {
		t.Parallel()
		dir := initTestRepo(t, true)
		runGitCommand(t, dir, "sparse-checkout", "set", "--no-cone", "tools/ensure-gh.sh")
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); !os.IsNotExist(err) {
			t.Fatalf("expected go.mod to be absent under sparse-checkout, stat err=%v", err)
		}
		code, out := runVerifyCheckoutScript(t, dir, script)
		if code != 0 {
			t.Fatalf("exit code=%d, want 0\n%s", code, out)
		}
		if !strings.Contains(out, "::warning::") || !strings.Contains(out, "core.sparseCheckout:") {
			t.Errorf("expected diagnostics output during recovery, got:\n%s", out)
		}
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err != nil {
			t.Fatalf("expected go.mod to be restored after recovery: %v", err)
		}
	})

	t.Run("recovers from missing working tree file and cleans untracked clutter", func(t *testing.T) {
		t.Parallel()
		dir := initTestRepo(t, true)
		if err := os.Remove(filepath.Join(dir, "go.mod")); err != nil {
			t.Fatal(err)
		}
		junk := filepath.Join(dir, "stale-artifact.tmp")
		if err := os.WriteFile(junk, []byte("junk"), 0o644); err != nil {
			t.Fatal(err)
		}
		code, out := runVerifyCheckoutScript(t, dir, script)
		if code != 0 {
			t.Fatalf("exit code=%d, want 0\n%s", code, out)
		}
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err != nil {
			t.Fatalf("expected go.mod to be restored: %v", err)
		}
		if _, err := os.Stat(junk); !os.IsNotExist(err) {
			t.Fatalf("expected untracked junk file to be cleaned, stat err=%v", err)
		}
	})

	t.Run("fails closed when go.mod does not exist in HEAD", func(t *testing.T) {
		t.Parallel()
		dir := initTestRepo(t, false)
		code, out := runVerifyCheckoutScript(t, dir, script)
		if code == 0 {
			t.Fatalf("expected non-zero exit code when go.mod is absent from HEAD, got 0\n%s", out)
		}
		if !strings.Contains(out, "::error::") {
			t.Errorf("expected ::error:: diagnostic on fail-closed exit, got:\n%s", out)
		}
	})
}
