package hygiene

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func initTempGitRepo(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	run := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Test",
			"GIT_AUTHOR_EMAIL=test@example.com",
			"GIT_COMMITTER_NAME=Test",
			"GIT_COMMITTER_EMAIL=test@example.com",
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	run("init", "-q", "-b", "main")
	if err := os.MkdirAll(filepath.Join(dir, "configs"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, ".github", "workflows"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "legacy.py"), []byte("print('legacy')\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, ".github", "workflows", "ci.yml"), []byte("name: CI\non: push\njobs:\n  test:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo ok\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	manifest := PythonRatchetManifest{
		SchemaVersion: 1,
		MaxFiles:      1,
		AllowedFiles:  []string{"legacy.py"},
	}
	raw, _ := json.MarshalIndent(manifest, "", "  ")
	if err := os.WriteFile(filepath.Join(dir, "configs", "python-ratchet.json"), append(raw, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
	run("add", ".")
	run("commit", "-q", "-m", "init")
	return dir
}

func runGitCmd(t *testing.T, dir string, args ...string) {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME=Test",
		"GIT_AUTHOR_EMAIL=test@example.com",
		"GIT_COMMITTER_NAME=Test",
		"GIT_COMMITTER_EMAIL=test@example.com",
	)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git %v: %v\n%s", args, err, out)
	}
}

func TestCheckNoNewPythonPassesOnCleanRepo(t *testing.T) {
	t.Parallel()
	dir := initTempGitRepo(t)
	var stderr bytes.Buffer
	rc := CheckNoNewPython(PythonRatchetOptions{RepoRoot: dir, BaseRef: "main"}, &stderr)
	if rc != 0 {
		t.Fatalf("expected rc=0, got %d; stderr=%s", rc, stderr.String())
	}
}

func TestCheckNoNewPythonRejectsStagedNewPythonFile(t *testing.T) {
	t.Parallel()
	dir := initTempGitRepo(t)
	if err := os.WriteFile(filepath.Join(dir, "new_tool.py"), []byte("print('nope')\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGitCmd(t, dir, "add", "new_tool.py")

	var stderr bytes.Buffer
	rc := CheckNoNewPython(PythonRatchetOptions{RepoRoot: dir, Staged: true}, &stderr)
	if rc == 0 {
		t.Fatalf("expected non-zero exit when staging new .py file")
	}
	if !strings.Contains(stderr.String(), "new_tool.py") {
		t.Fatalf("expected stderr to mention new_tool.py, got: %s", stderr.String())
	}
}

func TestCheckNoNewPythonRejectsUnallowlistedTrackedPythonFile(t *testing.T) {
	t.Parallel()
	dir := initTempGitRepo(t)
	runGitCmd(t, dir, "checkout", "-q", "-b", "feat")
	if err := os.WriteFile(filepath.Join(dir, "extra.py"), []byte("print('extra')\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGitCmd(t, dir, "add", "extra.py")
	runGitCmd(t, dir, "commit", "-q", "-m", "add extra py")

	var stderr bytes.Buffer
	rc := CheckNoNewPython(PythonRatchetOptions{RepoRoot: dir, BaseRef: "main"}, &stderr)
	if rc == 0 {
		t.Fatalf("expected non-zero exit when branch adds .py file")
	}
	out := stderr.String()
	if !strings.Contains(out, "extra.py") || !strings.Contains(out, "exceeds ratchet ceiling") {
		t.Fatalf("expected ratchet failure for extra.py, got: %s", out)
	}
}

func TestCheckNoNewPythonRejectsWorkflowPythonInvocation(t *testing.T) {
	t.Parallel()
	dir := initTempGitRepo(t)
	wfPath := filepath.Join(dir, ".github", "workflows", "ci.yml")
	content := "name: CI\non: push\njobs:\n  test:\n    runs-on: ubuntu-latest\n    steps:\n      - run: python3 -c 'print(1)'\n"
	if err := os.WriteFile(wfPath, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	runGitCmd(t, dir, "add", wfPath)

	var stderr bytes.Buffer
	rc := CheckNoNewPython(PythonRatchetOptions{RepoRoot: dir, Staged: true}, &stderr)
	if rc == 0 {
		t.Fatalf("expected non-zero exit when staging python3 in workflow")
	}
	if !strings.Contains(stderr.String(), "new Python workflow invocation") {
		t.Fatalf("expected workflow python rejection, got: %s", stderr.String())
	}
}

func TestScanWorkflowDiffIgnoresCommentsAndAllowsNonPython(t *testing.T) {
	t.Parallel()
	diff := strings.Join([]string{
		"diff --git a/.github/workflows/ci.yml b/.github/workflows/ci.yml",
		"@@ -1,0 +2,3 @@",
		"+      # python3 was removed in Wave 1",
		"+      - run: jq -r '.name' manifest.json",
		"+      - run: slo-tool check-no-new-python",
	}, "\n")
	if hits := scanWorkflowDiffForPython(diff); len(hits) != 0 {
		t.Fatalf("expected 0 hits, got %+v", hits)
	}
}
