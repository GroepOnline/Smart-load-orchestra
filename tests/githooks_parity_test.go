package tests

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

var (
	hookSloToolOnce sync.Once
	hookSloToolBin  string
	hookSloToolErr  error
)

func ensureHookSloToolBin(t *testing.T) string {
	t.Helper()
	hookSloToolOnce.Do(func() {
		repoRoot, err := filepath.Abs("..")
		if err != nil {
			hookSloToolErr = err
			return
		}
		tmpDir, err := os.MkdirTemp("", "slo-tool-hook-test-*")
		if err != nil {
			hookSloToolErr = err
			return
		}
		bin := filepath.Join(tmpDir, "slo-tool")
		cmd := exec.Command("go", "build", "-o", bin, "./tools/cmd/slo-tool")
		cmd.Dir = repoRoot
		if out, err := cmd.CombinedOutput(); err != nil {
			hookSloToolErr = fmt.Errorf("build slo-tool: %w\n%s", err, out)
			return
		}
		hookSloToolBin = bin
	})
	if hookSloToolErr != nil {
		t.Fatalf("%v", hookSloToolErr)
	}
	return hookSloToolBin
}

type hookTestRepo struct {
	t          *testing.T
	dir        string
	receiptDir string
}

func newHookTestRepo(t *testing.T, branch string) *hookTestRepo {
	t.Helper()
	repoRoot, err := filepath.Abs("..")
	if err != nil {
		t.Fatalf("resolve repository root: %v", err)
	}

	dir := t.TempDir()
	receiptDir := filepath.Join(t.TempDir(), "receipts")

	r := &hookTestRepo{t: t, dir: dir, receiptDir: receiptDir}
	r.mustGit("init", "-b", "main")
	r.mustGit("config", "user.name", "Test Bot")
	r.mustGit("config", "user.email", "test@example.invalid")

	copyExecFile(t, filepath.Join(repoRoot, ".githooks", "pre-commit"), filepath.Join(dir, ".githooks", "pre-commit"))
	copyExecFile(t, filepath.Join(repoRoot, ".githooks", "pre-push"), filepath.Join(dir, ".githooks", "pre-push"))
	copyExecFile(t, filepath.Join(repoRoot, "scripts", "verify-gate.sh"), filepath.Join(dir, "scripts", "verify-gate.sh"))
	copyExecFile(t, filepath.Join(repoRoot, "tools", "verify-manifest", "main.go"), filepath.Join(dir, "tools", "verify-manifest", "main.go"))
	copyExecFile(t, filepath.Join(repoRoot, "tools", "verify-manifest", "git_fs.go"), filepath.Join(dir, "tools", "verify-manifest", "git_fs.go"))

	r.writeFile("go.mod", "module example.com/hooktest\n\ngo 1.24\n")
	r.writeFile("main.go", "package main\n\nimport \"fmt\"\n\nfunc main() {\n\tfmt.Println(\"ok\")\n}\n")
	r.writeFile("main_test.go", "package main\n\nimport \"testing\"\n\nfunc TestSmoke(t *testing.T) {}\n")

	r.mustGit("add", ".")
	r.mustGit("commit", "-m", "initial commit")
	baseSHA := r.mustGit("rev-parse", "HEAD")
	r.mustGit("update-ref", "refs/remotes/origin/main", baseSHA)

	if branch != "main" {
		r.mustGit("checkout", "-b", branch)
	}
	r.mustGit("config", "core.hooksPath", ".githooks")
	return r
}

func copyExecFile(t *testing.T, src, dst string) {
	t.Helper()
	data, err := os.ReadFile(src)
	if err != nil {
		t.Fatalf("read %s: %v", src, err)
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", filepath.Dir(dst), err)
	}
	if err := os.WriteFile(dst, data, 0o755); err != nil {
		t.Fatalf("write %s: %v", dst, err)
	}
}

func (r *hookTestRepo) writeFile(rel, content string) {
	r.t.Helper()
	full := filepath.Join(r.dir, rel)
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		r.t.Fatalf("mkdir %s: %v", filepath.Dir(full), err)
	}
	if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
		r.t.Fatalf("write %s: %v", full, err)
	}
}

func (r *hookTestRepo) runCmd(env []string, stdin string, name string, args ...string) (string, error) {
	r.t.Helper()
	cmd := exec.Command(name, args...)
	cmd.Dir = r.dir
	cmd.Env = append(os.Environ(),
		"SLO_GATE_RECEIPT_DIR="+r.receiptDir,
		"SLO_TOOL_BIN="+ensureHookSloToolBin(r.t),
	)
	cmd.Env = append(cmd.Env, env...)
	if stdin != "" {
		cmd.Stdin = strings.NewReader(stdin)
	}
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func (r *hookTestRepo) mustGit(args ...string) string {
	r.t.Helper()
	out, err := r.runCmd(nil, "", "git", args...)
	if err != nil {
		r.t.Fatalf("git %v failed: %v\n%s", args, err, out)
	}
	return strings.TrimSpace(out)
}

func (r *hookTestRepo) runPrePush(remoteRef, localSHA string) (string, error) {
	r.t.Helper()
	stdin := fmt.Sprintf("refs/heads/feature %s %s 0000000000000000000000000000000000000000\n", localSHA, remoteRef)
	return r.runCmd(nil, stdin, filepath.Join(r.dir, ".githooks", "pre-push"))
}

func TestPreCommitHookFailClosed(t *testing.T) {
	t.Run("blocks direct commits to main", func(t *testing.T) {
		r := newHookTestRepo(t, "main")
		r.writeFile("note.txt", "hello\n")
		r.mustGit("add", "note.txt")
		out, err := r.runCmd(nil, "", "git", "commit", "-m", "should fail on main")
		if err == nil {
			t.Fatalf("expected commit on main to be blocked; output: %s", out)
		}
		if !strings.Contains(out, "direct commits to main are forbidden") {
			t.Fatalf("unexpected error output: %s", out)
		}
	})

	t.Run("blocks unformatted Go file", func(t *testing.T) {
		r := newHookTestRepo(t, "feat/gofmt")
		r.writeFile("badfmt.go", "package main\nfunc   badFmt(){}\n")
		r.mustGit("add", "badfmt.go")
		out, err := r.runCmd(nil, "", "git", "commit", "-m", "unformatted")
		if err == nil {
			t.Fatalf("expected unformatted Go file to be blocked; output: %s", out)
		}
		if !strings.Contains(out, "not gofmt'ed") {
			t.Fatalf("unexpected error output: %s", out)
		}
	})

	t.Run("blocks secret pattern in staged diff", func(t *testing.T) {
		r := newHookTestRepo(t, "feat/secret")
		fakeSecret := "ghp_" + strings.Repeat("AbCdEf0123", 3)
		r.writeFile("config.txt", "token="+fakeSecret+"\n")
		r.mustGit("add", "config.txt")
		out, err := r.runCmd(nil, "", "git", "commit", "-m", "secret")
		if err == nil {
			t.Fatalf("expected secret pattern to be blocked; output: %s", out)
		}
		if !strings.Contains(out, "potential hardcoded secret") {
			t.Fatalf("unexpected error output: %s", out)
		}
	})

	t.Run("blocks trailing whitespace and conflict markers", func(t *testing.T) {
		r := newHookTestRepo(t, "feat/ws")
		r.writeFile("ws.txt", "trailing space   \n")
		r.mustGit("add", "ws.txt")
		out, err := r.runCmd(nil, "", "git", "commit", "-m", "ws")
		if err == nil {
			t.Fatalf("expected trailing whitespace to be blocked; output: %s", out)
		}
		if !strings.Contains(out, "whitespace or conflict-marker") {
			t.Fatalf("unexpected error output: %s", out)
		}

		marker := strings.Repeat("<", 7) + " HEAD\nfoo\n" + strings.Repeat("=", 7) + "\nbar\n" + strings.Repeat(">", 7) + " branch\n"
		r.writeFile("ws.txt", marker)
		r.mustGit("add", "ws.txt")
		out, err = r.runCmd(nil, "", "git", "commit", "-m", "conflict")
		if err == nil {
			t.Fatalf("expected conflict marker to be blocked; output: %s", out)
		}
	})

	t.Run("blocks go vet failures", func(t *testing.T) {
		r := newHookTestRepo(t, "feat/vet")
		r.writeFile("vet_bad.go", "package main\n\nimport \"fmt\"\n\nfunc badVet() {\n\tfmt.Printf(\"%d\", \"not-an-int\")\n}\n")
		r.mustGit("add", "vet_bad.go")
		out, err := r.runCmd(nil, "", "git", "commit", "-m", "vet failure")
		if err == nil {
			t.Fatalf("expected go vet error to be blocked; output: %s", out)
		}
		if !strings.Contains(out, "go vet ./... failed") {
			t.Fatalf("unexpected error output: %s", out)
		}
	})

	t.Run("accepts clean formatted Go commit", func(t *testing.T) {
		r := newHookTestRepo(t, "feat/clean")
		r.writeFile("good.go", "package main\n\nfunc goodHelper() int {\n\treturn 42\n}\n")
		r.mustGit("add", "good.go")
		out, err := r.runCmd(nil, "", "git", "commit", "-m", "clean commit")
		if err != nil {
			t.Fatalf("expected clean commit to succeed: %v\n%s", err, out)
		}
	})
}

func TestPrePushHookTreeBoundReceipts(t *testing.T) {
	r := newHookTestRepo(t, "feat/prepush")
	headSHA := r.mustGit("rev-parse", "HEAD")

	// 1. Direct push to main is always blocked.
	out, err := r.runPrePush("refs/heads/main", headSHA)
	if err == nil || !strings.Contains(out, "direct pushes to main are forbidden") {
		t.Fatalf("expected direct push to main to fail, err=%v out=%s", err, out)
	}

	// 2. Missing receipts -> fail closed.
	out, err = r.runPrePush("refs/heads/feat/prepush", headSHA)
	if err == nil || !strings.Contains(out, "missing verification receipt") {
		t.Fatalf("expected missing verification receipt to fail, err=%v out=%s", err, out)
	}

	// 3. Run verify-gate to emit tree-bound verify.receipt; missing review.receipt still fails closed.
	out, err = r.runCmd([]string{"SLO_GATE_ALLOW_MISSING_GOVULNCHECK=1"}, "", "sh", "scripts/verify-gate.sh", "run")
	if err != nil {
		t.Fatalf("verify-gate.sh run failed: %v\n%s", err, out)
	}
	out, err = r.runPrePush("refs/heads/feat/prepush", headSHA)
	if err == nil || !strings.Contains(out, "missing independent pre-push review receipt") {
		t.Fatalf("expected missing review receipt to fail, err=%v out=%s", err, out)
	}

	// 4. Write review receipt matching exact HEAD^{tree} -> pre-push succeeds.
	out, err = r.runCmd(nil, "", "sh", "scripts/verify-gate.sh", "write-review", "--reviewer", "code-reviewer", "--summary", "LGTM")
	if err != nil {
		t.Fatalf("write-review failed: %v\n%s", err, out)
	}
	out, err = r.runPrePush("refs/heads/feat/prepush", headSHA)
	if err != nil {
		t.Fatalf("expected pre-push to pass with matching receipts: %v\n%s", err, out)
	}

	// 4b. Dirty working tree (untracked or modified file) MUST fail closed even when receipts match HEAD^{tree}.
	r.writeFile("uncommitted_proof.json", "{}\n")
	out, err = r.runPrePush("refs/heads/feat/prepush", headSHA)
	if err == nil || !strings.Contains(out, "working tree is not clean") {
		t.Fatalf("expected untracked file to fail closed on pre-push, err=%v out=%s", err, out)
	}
	if err := os.Remove(filepath.Join(r.dir, "uncommitted_proof.json")); err != nil {
		t.Fatal(err)
	}

	r.writeFile("main.go", "package main\n\nimport \"fmt\"\n\nfunc main() {\n\tfmt.Println(\"dirty\")\n}\n")
	out, err = r.runPrePush("refs/heads/feat/prepush", headSHA)
	if err == nil || !strings.Contains(out, "working tree is not clean") {
		t.Fatalf("expected modified tracked file to fail closed on pre-push, err=%v out=%s", err, out)
	}
	r.mustGit("checkout", "--", "main.go")

	out, err = r.runPrePush("refs/heads/feat/prepush", headSHA)
	if err != nil {
		t.Fatalf("expected pre-push to pass again after cleaning tree: %v\n%s", err, out)
	}

	// 5. New commit changes HEAD^{tree} -> stale receipts must be rejected!
	r.writeFile("delta.go", "package main\n\nfunc delta() int {\n\treturn 1\n}\n")
	r.mustGit("add", "delta.go")
	r.mustGit("commit", "-m", "change tree")
	newHeadSHA := r.mustGit("rev-parse", "HEAD")

	out, err = r.runPrePush("refs/heads/feat/prepush", newHeadSHA)
	if err == nil || !strings.Contains(out, "stale verification receipt") {
		t.Fatalf("expected stale verification receipt to be rejected, err=%v out=%s", err, out)
	}

	// Re-run verify-gate for new tree, but leave review.receipt stale -> rejected!
	out, err = r.runCmd([]string{"SLO_GATE_ALLOW_MISSING_GOVULNCHECK=1"}, "", "sh", "scripts/verify-gate.sh", "run")
	if err != nil {
		t.Fatalf("verify-gate.sh run on new tree failed: %v\n%s", err, out)
	}
	out, err = r.runPrePush("refs/heads/feat/prepush", newHeadSHA)
	if err == nil || !strings.Contains(out, "stale review receipt") {
		t.Fatalf("expected stale review receipt to be rejected, err=%v out=%s", err, out)
	}

	// Update review.receipt for new tree -> accepted!
	out, err = r.runCmd(nil, "", "sh", "scripts/verify-gate.sh", "write-review", "--reviewer", "code-reviewer", "--summary", "reviewed delta")
	if err != nil {
		t.Fatalf("write-review on new tree failed: %v\n%s", err, out)
	}
	out, err = r.runPrePush("refs/heads/feat/prepush", newHeadSHA)
	if err != nil {
		t.Fatalf("expected pre-push to pass after refreshing both receipts: %v\n%s", err, out)
	}
}

func TestVerifyGateScriptEndToEnd(t *testing.T) {
	r := newHookTestRepo(t, "feat/gate")

	// install-hooks configures core.hooksPath = .githooks.
	r.mustGit("config", "--unset", "core.hooksPath")
	out, err := r.runCmd(nil, "", "sh", "scripts/verify-gate.sh", "install-hooks")
	if err != nil {
		t.Fatalf("install-hooks failed: %v\n%s", err, out)
	}
	if got := r.mustGit("config", "--get", "core.hooksPath"); got != ".githooks" {
		t.Fatalf("core.hooksPath = %q, want .githooks", got)
	}

	// Dirty working tree fails closed on both check-clean and run.
	out, err = r.runCmd(nil, "", "sh", "scripts/verify-gate.sh", "check-clean")
	if err != nil {
		t.Fatalf("expected clean tree to pass check-clean: %v\n%s", err, out)
	}
	r.writeFile("untracked.txt", "dirty\n")
	out, err = r.runCmd(nil, "", "sh", "scripts/verify-gate.sh", "check-clean")
	if err == nil || !strings.Contains(out, "working tree is not clean") {
		t.Fatalf("expected dirty working tree to fail check-clean, err=%v out=%s", err, out)
	}
	out, err = r.runCmd([]string{"SLO_GATE_ALLOW_MISSING_GOVULNCHECK=1"}, "", "sh", "scripts/verify-gate.sh", "run")
	if err == nil || !strings.Contains(out, "working tree is not clean") {
		t.Fatalf("expected dirty working tree to fail closed, err=%v out=%s", err, out)
	}
	if err := os.Remove(filepath.Join(r.dir, "untracked.txt")); err != nil {
		t.Fatal(err)
	}

	// Invalid reviewer identity fails closed.
	out, err = r.runCmd(nil, "", "sh", "scripts/verify-gate.sh", "write-review", "--reviewer", "self-skip")
	if err == nil || !strings.Contains(out, "invalid reviewer identity") {
		t.Fatalf("expected self-skip reviewer to be rejected, err=%v out=%s", err, out)
	}

	// Missing govulncheck fails closed when SLO_GATE_ALLOW_MISSING_GOVULNCHECK is unset.
	goBin, err := exec.LookPath("go")
	if err != nil {
		t.Fatalf("look up go binary: %v", err)
	}
	minimalPath := fmt.Sprintf("PATH=%s:/usr/bin:/bin", filepath.Dir(goBin))
	out, err = r.runCmd([]string{minimalPath}, "", "sh", "scripts/verify-gate.sh", "run")
	if err == nil || !strings.Contains(out, "govulncheck is not installed or configured") {
		t.Fatalf("expected missing govulncheck to fail closed, err=%v out=%s", err, out)
	}
}

func TestStitchSystemPromptComplianceChecklist(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", ".stitch", "system-prompt.md"))
	if err != nil {
		t.Fatalf("read .stitch/system-prompt.md: %v", err)
	}
	content := string(data)
	required := []string{
		"make hooks-install",
		"git diff --name-only $(git merge-base origin/main HEAD)...HEAD",
		"git add",
		"git status --porcelain",
		"skipped = 0",
		".stitch/verified-manifest.json",
		"make verify-manifest",
		"--no-verify",
		"headRefOid",
		".github/workflows/**",
	}
	for _, needle := range required {
		if !strings.Contains(content, needle) {
			t.Errorf(".stitch/system-prompt.md missing required checklist item %q", needle)
		}
	}
}

func TestPrePushHookStitchManifestFailClosed(t *testing.T) {
	r := newHookTestRepo(t, "stitch/manifest-test")

	r.writeFile("feature.go", "package main\n\nfunc featureValue() int {\n\treturn 7\n}\n")
	r.mustGit("add", "feature.go")
	r.mustGit("commit", "-m", "add feature")
	headSHA := r.mustGit("rev-parse", "HEAD")

	// Emit both verify.receipt and review.receipt, but omit .stitch/verified-manifest.json.
	out, err := r.runCmd([]string{"SLO_GATE_ALLOW_MISSING_GOVULNCHECK=1"}, "", "sh", "scripts/verify-gate.sh", "run")
	if err != nil {
		t.Fatalf("verify-gate.sh run failed: %v\n%s", err, out)
	}
	out, err = r.runCmd(nil, "", "sh", "scripts/verify-gate.sh", "write-review", "--reviewer", "code-reviewer", "--summary", "LGTM")
	if err != nil {
		t.Fatalf("write-review failed: %v\n%s", err, out)
	}

	// 1. Missing .stitch/verified-manifest.json on stitch/* branch MUST fail closed.
	out, err = r.runPrePush("refs/heads/stitch/manifest-test", headSHA)
	if err == nil || !strings.Contains(out, "read verification manifest") {
		t.Fatalf("expected missing manifest on stitch/* to fail closed, err=%v out=%s", err, out)
	}

	// 2. Generate and commit .stitch/verified-manifest.json, refresh receipts -> pre-push MUST pass.
	out, err = r.runCmd(nil, "", "sh", "scripts/verify-gate.sh", "write-manifest")
	if err != nil {
		t.Fatalf("write-manifest failed: %v\n%s", err, out)
	}
	r.mustGit("add", ".stitch/verified-manifest.json")
	r.mustGit("commit", "-m", "commit verified manifest")
	manifestHeadSHA := r.mustGit("rev-parse", "HEAD")

	out, err = r.runCmd([]string{"SLO_GATE_ALLOW_MISSING_GOVULNCHECK=1"}, "", "sh", "scripts/verify-gate.sh", "run")
	if err != nil {
		t.Fatalf("verify-gate.sh run after manifest commit failed: %v\n%s", err, out)
	}
	out, err = r.runCmd(nil, "", "sh", "scripts/verify-gate.sh", "write-review", "--reviewer", "code-reviewer", "--summary", "LGTM with manifest")
	if err != nil {
		t.Fatalf("write-review after manifest commit failed: %v\n%s", err, out)
	}
	out, err = r.runPrePush("refs/heads/stitch/manifest-test", manifestHeadSHA)
	if err != nil {
		t.Fatalf("expected stitch/* pre-push to pass with valid manifest and receipts: %v\n%s", err, out)
	}

	// 3. Tamper with feature.go in a new commit without regenerating manifest -> MUST fail closed.
	r.writeFile("feature.go", "package main\n\nfunc featureValue() int {\n\treturn 99\n}\n")
	r.mustGit("add", "feature.go")
	r.mustGit("commit", "-m", "tamper feature without updating manifest")
	tamperedSHA := r.mustGit("rev-parse", "HEAD")

	out, err = r.runCmd([]string{"SLO_GATE_ALLOW_MISSING_GOVULNCHECK=1"}, "", "sh", "scripts/verify-gate.sh", "run")
	if err != nil {
		t.Fatalf("verify-gate.sh run on tampered commit failed: %v\n%s", err, out)
	}
	out, err = r.runCmd(nil, "", "sh", "scripts/verify-gate.sh", "write-review", "--reviewer", "code-reviewer", "--summary", "refresh")
	if err != nil {
		t.Fatalf("write-review on tampered commit failed: %v\n%s", err, out)
	}
	out, err = r.runPrePush("refs/heads/stitch/manifest-test", tamperedSHA)
	if err == nil || !strings.Contains(out, "sha256 mismatch") {
		t.Fatalf("expected tampered file on stitch/* to fail closed with sha256 mismatch, err=%v out=%s", err, out)
	}

	// 4. Add an uncovered file without regenerating manifest -> MUST fail closed.
	r.writeFile("feature.go", "package main\n\nfunc featureValue() int {\n\treturn 7\n}\n")
	r.writeFile("uncovered.go", "package main\n\nfunc uncovered() int {\n\treturn 1\n}\n")
	r.mustGit("add", "feature.go", "uncovered.go")
	r.mustGit("commit", "-m", "add uncovered file")
	uncoveredSHA := r.mustGit("rev-parse", "HEAD")

	out, err = r.runCmd([]string{"SLO_GATE_ALLOW_MISSING_GOVULNCHECK=1"}, "", "sh", "scripts/verify-gate.sh", "run")
	if err != nil {
		t.Fatalf("verify-gate.sh run on uncovered commit failed: %v\n%s", err, out)
	}
	out, err = r.runCmd(nil, "", "sh", "scripts/verify-gate.sh", "write-review", "--reviewer", "code-reviewer", "--summary", "refresh")
	if err != nil {
		t.Fatalf("write-review on uncovered commit failed: %v\n%s", err, out)
	}
	out, err = r.runPrePush("refs/heads/stitch/manifest-test", uncoveredSHA)
	if err == nil || !strings.Contains(out, "uncovered changed file") {
		t.Fatalf("expected uncovered file on stitch/* to fail closed, err=%v out=%s", err, out)
	}
}

func TestDevcontainerHooksBootstrap(t *testing.T) {
	t.Run("postCreateCommand activates git hooks", func(t *testing.T) {
		data, err := os.ReadFile(filepath.Join("..", ".devcontainer", "devcontainer.json"))
		if err != nil {
			t.Fatalf("read .devcontainer/devcontainer.json: %v", err)
		}
		var cfg struct {
			PostCreateCommand string `json:"postCreateCommand"`
		}
		if err := json.Unmarshal(data, &cfg); err != nil {
			t.Fatalf("parse .devcontainer/devcontainer.json: %v", err)
		}
		if !strings.Contains(cfg.PostCreateCommand, "make hooks-install") &&
			!strings.Contains(cfg.PostCreateCommand, "scripts/verify-gate.sh install-hooks") {
			t.Fatalf("postCreateCommand %q must invoke make hooks-install or scripts/verify-gate.sh install-hooks", cfg.PostCreateCommand)
		}
	})

	t.Run("install-hooks is idempotent", func(t *testing.T) {
		r := newHookTestRepo(t, "feat/hooks-idempotent")
		r.mustGit("config", "--unset", "core.hooksPath")
		for attempt := 1; attempt <= 2; attempt++ {
			out, err := r.runCmd(nil, "", "sh", "scripts/verify-gate.sh", "install-hooks")
			if err != nil {
				t.Fatalf("install-hooks attempt %d failed: %v\n%s", attempt, err, out)
			}
			if got := r.mustGit("config", "--get", "core.hooksPath"); got != ".githooks" {
				t.Fatalf("attempt %d: core.hooksPath = %q, want .githooks", attempt, got)
			}
		}
	})
}
