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

func TestCheckNoNewPythonRejectsRenamedNonPythonToPython(t *testing.T) {
	t.Parallel()
	dir := initTempGitRepo(t)
	if err := os.WriteFile(filepath.Join(dir, "helper.txt"), []byte("print('renamed')\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGitCmd(t, dir, "add", "helper.txt")
	runGitCmd(t, dir, "commit", "-q", "-m", "add helper.txt")

	runGitCmd(t, dir, "mv", "helper.txt", "helper.py")

	var stderr bytes.Buffer
	rc := CheckNoNewPython(PythonRatchetOptions{RepoRoot: dir, Staged: true}, &stderr)
	if rc == 0 {
		t.Fatalf("expected non-zero exit when renaming non-Python file to .py")
	}
	if !strings.Contains(stderr.String(), "helper.py") {
		t.Fatalf("expected stderr to mention helper.py, got: %s", stderr.String())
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

func TestCheckNoNewPythonHandlesShallowOriginMainWithoutMergeBase(t *testing.T) {
	t.Parallel()
	dir := initTempGitRepo(t)

	// Create a disjoint orphan commit and point refs/remotes/origin/main to it,
	// mimicking a shallow CI checkout where origin/main exists without a merge base.
	cmd := exec.Command("git", "commit-tree", "-m", "orphan origin/main", "HEAD^{tree}")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME=Test",
		"GIT_AUTHOR_EMAIL=test@example.com",
		"GIT_COMMITTER_NAME=Test",
		"GIT_COMMITTER_EMAIL=test@example.com",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git commit-tree: %v\n%s", err, out)
	}
	orphanSHA := strings.TrimSpace(string(out))
	runGitCmd(t, dir, "update-ref", "refs/remotes/origin/main", orphanSHA)

	var stderr bytes.Buffer
	rc := CheckNoNewPython(PythonRatchetOptions{RepoRoot: dir}, &stderr)
	if rc != 0 {
		t.Fatalf("expected rc=0 when origin/main has no merge base and tracked files match manifest, got %d; stderr=%s", rc, stderr.String())
	}

	// Tracked manifest ratchet must still fail closed if an unallowlisted .py file is added.
	if err := os.WriteFile(filepath.Join(dir, "unallowlisted.py"), []byte("print('nope')\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGitCmd(t, dir, "add", "unallowlisted.py")
	runGitCmd(t, dir, "commit", "-q", "-m", "add unallowlisted py")

	stderr.Reset()
	rc = CheckNoNewPython(PythonRatchetOptions{RepoRoot: dir}, &stderr)
	if rc == 0 {
		t.Fatalf("expected non-zero exit for unallowlisted .py even without origin/main merge base")
	}
	if !strings.Contains(stderr.String(), "unallowlisted.py") {
		t.Fatalf("expected stderr to mention unallowlisted.py, got: %s", stderr.String())
	}
}

func initZeroPythonGitRepo(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	runGitCmd(t, dir, "init", "-q", "-b", "main")
	for _, sub := range []string{
		"configs",
		filepath.Join("docs", "ci03"),
		filepath.Join(".agents", "learn"),
		filepath.Join(".agents", "skills", "continual-learn"),
	} {
		if err := os.MkdirAll(filepath.Join(dir, sub), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	manifest := PythonRatchetManifest{
		SchemaVersion: 1,
		MaxFiles:      0,
		AllowedFiles:  []string{},
	}
	raw, _ := json.MarshalIndent(manifest, "", "  ")
	if err := os.WriteFile(filepath.Join(dir, "configs", "python-ratchet.json"), append(raw, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
	files := map[string]string{
		"README.md": "# Project\n\nUse `go run ./tools/cmd/slo-tool` and `shellcheck`.\n",
		filepath.Join("docs", "ci03", "guide.md"):                         "# CI-03\n\nRun `go test ./tools/internal/ci03/...`.\n",
		filepath.Join(".agents", "learn", "CHANGELOG.md"):                 "# Changelog\n\nRetired `scripts/old.py` and `ruff`.\n",
		filepath.Join(".agents", "learn", "LEARNED.md"):                   "# Learned\n\nOld note mentioning `requirements.txt` and `pip install`.\n",
		filepath.Join(".agents", "skills", "continual-learn", "SKILL.md"): "# Skill\n\nRun `go run ./tools/cmd/slo-tool learn lint`.\n",
	}
	for rel, content := range files {
		if err := os.WriteFile(filepath.Join(dir, rel), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	runGitCmd(t, dir, "add", ".")
	runGitCmd(t, dir, "commit", "-q", "-m", "init zero python repo")
	return dir
}

func TestCheckNoNewPythonDocDriftPassesOnCleanDocsAndExcludesHistoryLogs(t *testing.T) {
	t.Parallel()
	dir := initZeroPythonGitRepo(t)
	var stderr bytes.Buffer
	rc := CheckNoNewPython(PythonRatchetOptions{RepoRoot: dir, BaseRef: "main"}, &stderr)
	if rc != 0 {
		t.Fatalf("expected rc=0 on clean docs with excluded history logs, got %d; stderr=%s", rc, stderr.String())
	}
}

func TestCheckNoNewPythonDocDriftRejectsPythonScriptInReadme(t *testing.T) {
	t.Parallel()
	dir := initZeroPythonGitRepo(t)
	readme := "# Project\n\nRun `python3 tools/next-semver.py` before tagging.\n"
	if err := os.WriteFile(filepath.Join(dir, "README.md"), []byte(readme), 0o644); err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	rc := CheckNoNewPython(PythonRatchetOptions{RepoRoot: dir, BaseRef: "main"}, &stderr)
	if rc == 0 {
		t.Fatalf("expected non-zero exit when README.md references a .py script")
	}
	out := stderr.String()
	if !strings.Contains(out, "README.md:3") || !strings.Contains(out, "tools/next-semver.py") {
		t.Fatalf("expected stderr to cite README.md:3 and tools/next-semver.py, got: %s", out)
	}
}

func TestCheckNoNewPythonDocDriftRejectsStalePipInstallInDocs(t *testing.T) {
	t.Parallel()
	dir := initZeroPythonGitRepo(t)
	docPath := filepath.Join(dir, "docs", "ci03", "guide.md")
	content := "# CI-03\n\nInstall deps with `python3 -m pip install -r scripts/tests/requirements.txt` and run `ruff`.\n"
	if err := os.WriteFile(docPath, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	rc := CheckNoNewPython(PythonRatchetOptions{RepoRoot: dir, BaseRef: "main"}, &stderr)
	if rc == 0 {
		t.Fatalf("expected non-zero exit when docs/ contains pip install / requirements.txt / ruff")
	}
	out := stderr.String()
	if !strings.Contains(out, "docs/ci03/guide.md:3") || !strings.Contains(out, "pip install") {
		t.Fatalf("expected stderr to cite docs/ci03/guide.md:3 and pip install, got: %s", out)
	}
}

func TestCheckNoNewPythonSkipsDocDriftWhenMaxFilesNonZero(t *testing.T) {
	t.Parallel()
	dir := initTempGitRepo(t)
	if err := os.WriteFile(filepath.Join(dir, "README.md"), []byte("Run `python3 legacy.py`.\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGitCmd(t, dir, "add", "README.md")
	runGitCmd(t, dir, "commit", "-q", "-m", "add readme referencing legacy.py")

	var stderr bytes.Buffer
	rc := CheckNoNewPython(PythonRatchetOptions{RepoRoot: dir, BaseRef: "main"}, &stderr)
	if rc != 0 {
		t.Fatalf("expected rc=0 when max_files > 0 even if README mentions .py, got %d; stderr=%s", rc, stderr.String())
	}
}
