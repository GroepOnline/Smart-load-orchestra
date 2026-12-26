package hygiene

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func hygieneRepoRoot(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	return filepath.Clean(filepath.Join(wd, "..", "..", ".."))
}

func writeStubTool(t *testing.T, dir, name, body string) {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte("#!/bin/sh\n"+body), 0o755); err != nil {
		t.Fatalf("write stub %s: %v", name, err)
	}
}

func makeMinimalHygieneRepo(t *testing.T, root string) string {
	t.Helper()
	dir := t.TempDir()
	scriptBytes, err := os.ReadFile(filepath.Join(root, "tools", "check-hygiene.sh"))
	if err != nil {
		t.Fatalf("read tools/check-hygiene.sh: %v", err)
	}
	for _, rel := range []string{
		"tools/check-hygiene.sh",
		".pre-commit-config.yaml",
		".github/workflows/hygiene.yml",
		"configs/observability/alerts.yaml",
		"configs/observability/alerts-relay.yaml",
	} {
		full := filepath.Join(dir, rel)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", rel, err)
		}
		var data []byte
		var mode os.FileMode = 0o644
		if rel == "tools/check-hygiene.sh" {
			data = scriptBytes
			mode = 0o755
		} else {
			data = []byte("ok: true\n")
		}
		if err := os.WriteFile(full, data, mode); err != nil {
			t.Fatalf("write %s: %v", rel, err)
		}
	}
	return dir
}

func isolatedTestPATH(t *testing.T, stubDir string) string {
	t.Helper()
	sysDir := t.TempDir()
	for _, tool := range []string{"bash", "sh", "git", "grep", "uname", "dirname", "mktemp", "install", "mv", "rm", "mkdir"} {
		resolved, err := exec.LookPath(tool)
		if err != nil {
			continue
		}
		if err := os.Symlink(resolved, filepath.Join(sysDir, tool)); err != nil {
			t.Fatalf("symlink %s: %v", tool, err)
		}
	}
	return stubDir + string(os.PathListSeparator) + sysDir
}

func TestCheckHygieneFailsClosedWhenRequiredBinaryMissing(t *testing.T) {
	t.Parallel()
	root := hygieneRepoRoot(t)

	for _, missing := range []string{"gitleaks", "yq", "promtool"} {
		t.Run("missing_"+missing, func(t *testing.T) {
			t.Parallel()
			repoDir := makeMinimalHygieneRepo(t, root)
			stubDir := t.TempDir()
			binDir := t.TempDir()

			if missing != "gitleaks" {
				writeStubTool(t, stubDir, "gitleaks", "exit 0\n")
			}
			if missing != "yq" {
				writeStubTool(t, stubDir, "yq", "if [ \"$1\" = \"--version\" ]; then echo 'yq (https://github.com/mikefarah/yq/) version v4.54.3'; fi\nexit 0\n")
			}
			if missing != "promtool" {
				writeStubTool(t, stubDir, "promtool", "exit 0\n")
			}

			cmd := exec.Command("bash", filepath.Join(repoDir, "tools", "check-hygiene.sh"))
			cmd.Dir = repoDir
			cmd.Env = []string{
				"PATH=" + isolatedTestPATH(t, stubDir),
				"SLO_HYGIENE_BIN_DIR=" + binDir,
				"SLO_HYGIENE_NO_DOWNLOAD=1",
			}
			out, err := cmd.CombinedOutput()
			if err == nil {
				t.Fatalf("expected failure when %s is missing, got success:\n%s", missing, out)
			}
			if !strings.Contains(string(out), missing) {
				t.Fatalf("expected error mentioning %q, got:\n%s", missing, out)
			}
		})
	}
}

func TestCheckHygieneRejectsNonMikefarahYQ(t *testing.T) {
	t.Parallel()
	root := hygieneRepoRoot(t)
	repoDir := makeMinimalHygieneRepo(t, root)
	stubDir := t.TempDir()
	binDir := t.TempDir()

	writeStubTool(t, stubDir, "gitleaks", "exit 0\n")
	writeStubTool(t, stubDir, "yq", "echo 'yq 0.0.0'\nexit 0\n")
	writeStubTool(t, stubDir, "promtool", "exit 0\n")

	cmd := exec.Command("bash", filepath.Join(repoDir, "tools", "check-hygiene.sh"))
	cmd.Dir = repoDir
	cmd.Env = []string{
		"PATH=" + isolatedTestPATH(t, stubDir),
		"SLO_HYGIENE_BIN_DIR=" + binDir,
		"SLO_HYGIENE_NO_DOWNLOAD=1",
	}
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("expected failure when non-mikefarah yq is on PATH with downloads disabled:\n%s", out)
	}
	if !strings.Contains(string(out), "yq is not installed") {
		t.Fatalf("unexpected error output:\n%s", out)
	}
}

func TestCheckHygieneRunsAllChecksAndSharedCallersWired(t *testing.T) {
	t.Parallel()
	root := hygieneRepoRoot(t)
	repoDir := makeMinimalHygieneRepo(t, root)
	stubDir := t.TempDir()
	binDir := t.TempDir()
	logFile := filepath.Join(t.TempDir(), "calls.log")

	writeStubTool(t, stubDir, "gitleaks", fmt.Sprintf("printf 'gitleaks %%s\\n' \"$*\" >> %q\nexit 0\n", logFile))
	writeStubTool(t, stubDir, "yq", fmt.Sprintf("if [ \"$1\" = \"--version\" ]; then echo 'yq (https://github.com/mikefarah/yq/) version v4.54.3'; exit 0; fi\nprintf 'yq %%s\\n' \"$*\" >> %q\nexit 0\n", logFile))
	writeStubTool(t, stubDir, "promtool", fmt.Sprintf("printf 'promtool %%s\\n' \"$*\" >> %q\nexit 0\n", logFile))

	cmd := exec.Command("bash", filepath.Join(repoDir, "tools", "check-hygiene.sh"))
	cmd.Dir = repoDir
	cmd.Env = []string{
		"PATH=" + isolatedTestPATH(t, stubDir),
		"SLO_HYGIENE_BIN_DIR=" + binDir,
		"SLO_HYGIENE_NO_DOWNLOAD=1",
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("check-hygiene.sh failed: %v\n%s", err, out)
	}

	loggedBytes, err := os.ReadFile(logFile)
	if err != nil {
		t.Fatalf("read log file: %v", err)
	}
	logged := string(loggedBytes)
	for _, want := range []string{
		"gitleaks detect --source . --no-banner --redact --no-git",
		"yq . .pre-commit-config.yaml",
		"yq . .github/workflows/hygiene.yml",
		"yq . configs/observability/alerts.yaml",
		"yq . configs/observability/alerts-relay.yaml",
		"promtool check rules configs/observability/alerts.yaml configs/observability/alerts-relay.yaml",
	} {
		if !strings.Contains(logged, want) {
			t.Errorf("expected invocation %q not found in:\n%s", want, logged)
		}
	}

	for _, rel := range []string{"GNUmakefile", "tools/internal/verifygate/checks.go", ".github/workflows/hygiene.yml"} {
		raw, err := os.ReadFile(filepath.Join(root, rel))
		if err != nil {
			t.Fatalf("read %s: %v", rel, err)
		}
		if !strings.Contains(string(raw), "tools/check-hygiene.sh") {
			t.Errorf("%s does not invoke shared tools/check-hygiene.sh runner", rel)
		}
	}
}

func TestCheckHygieneCIModeScopesMergeGroupBaseSHA(t *testing.T) {
	t.Parallel()
	root := hygieneRepoRoot(t)
	repoDir := makeMinimalHygieneRepo(t, root)
	stubDir := t.TempDir()
	binDir := t.TempDir()
	logFile := filepath.Join(t.TempDir(), "calls.log")

	runGit := func(args ...string) string {
		t.Helper()
		c := exec.Command("git", args...)
		c.Dir = repoDir
		c.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=test",
			"GIT_AUTHOR_EMAIL=test@example.com",
			"GIT_COMMITTER_NAME=test",
			"GIT_COMMITTER_EMAIL=test@example.com",
		)
		out, err := c.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}

	runGit("init", "-q")
	runGit("add", ".")
	runGit("commit", "-q", "-m", "base")
	baseSHA := runGit("rev-parse", "HEAD")

	writeStubTool(t, stubDir, "gitleaks", fmt.Sprintf("printf 'gitleaks %%s\\n' \"$*\" >> %q\nexit 0\n", logFile))
	writeStubTool(t, stubDir, "yq", "if [ \"$1\" = \"--version\" ]; then echo 'yq (https://github.com/mikefarah/yq/) version v4.54.3'; fi\nexit 0\n")
	writeStubTool(t, stubDir, "promtool", "exit 0\n")

	cmd := exec.Command("bash", filepath.Join(repoDir, "tools", "check-hygiene.sh"), "--gitleaks-mode=ci")
	cmd.Dir = repoDir
	cmd.Env = []string{
		"PATH=" + isolatedTestPATH(t, stubDir),
		"SLO_HYGIENE_BIN_DIR=" + binDir,
		"SLO_HYGIENE_NO_DOWNLOAD=1",
		"MERGE_GROUP_BASE_SHA=" + baseSHA,
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("check-hygiene.sh --gitleaks-mode=ci failed: %v\n%s", err, out)
	}

	loggedBytes, err := os.ReadFile(logFile)
	if err != nil {
		t.Fatalf("read log file: %v", err)
	}
	want := fmt.Sprintf("gitleaks detect --source . --no-banner --redact --log-opts=%s..HEAD", baseSHA)
	if !strings.Contains(string(loggedBytes), want) {
		t.Fatalf("expected invocation %q in:\n%s", want, loggedBytes)
	}
}
