package verifygate

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func initTempGitRepo(t *testing.T) (string, string) {
	t.Helper()
	dir := t.TempDir()
	receiptDir := filepath.Join(t.TempDir(), "receipts")

	runGit := func(args ...string) string {
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	runGit("init", "-b", "main")
	runGit("config", "user.name", "Test Bot")
	runGit("config", "user.email", "test@example.invalid")

	writeFile := func(rel, content string, mode os.FileMode) {
		full := filepath.Join(dir, rel)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), mode); err != nil {
			t.Fatal(err)
		}
	}
	writeFile(".githooks/pre-commit", "#!/bin/sh\nexit 0\n", 0o755)
	writeFile(".githooks/pre-push", "#!/bin/sh\nexit 0\n", 0o755)
	writeFile("go.mod", "module example.com/vgtest\n\ngo 1.24\n", 0o644)
	writeFile("main.go", "package main\n\nimport \"fmt\"\n\nfunc main() {\n\tfmt.Println(\"ok\")\n}\n", 0o644)
	writeFile("main_test.go", "package main\n\nimport \"testing\"\n\nfunc TestOK(t *testing.T) {}\n", 0o644)
	writeFile(".github/workflows/ci.yml", "name: CI\non: [push]\njobs: {}\n", 0o644)

	runGit("add", ".")
	runGit("commit", "-m", "initial")
	return dir, receiptDir
}

func chdirTemp(t *testing.T, dir string) {
	t.Helper()
	orig, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(dir); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chdir(orig) })
}

func TestReceiptWriteAndValidate(t *testing.T) {
	rdir := t.TempDir()
	treeA := strings.Repeat("a", 40)
	treeB := strings.Repeat("b", 40)
	head := strings.Repeat("1", 40)
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)

	if err := ValidateVerifyReceipt(rdir, treeA, nil); err == nil || !strings.Contains(err.Error(), "missing verification receipt") {
		t.Fatalf("expected missing verify receipt, got %v", err)
	}
	if err := ValidateReviewReceipt(rdir, treeA, nil); err == nil || !strings.Contains(err.Error(), "missing independent pre-push review receipt") {
		t.Fatalf("expected missing review receipt, got %v", err)
	}

	if err := WriteVerifyReceipt(rdir, treeA, head, "feat/x", "gofmt,go-vet", now); err != nil {
		t.Fatal(err)
	}
	if err := WriteReviewReceipt(rdir, treeA, head, "alice", "APPROVE", "looks\ngood", now); err != nil {
		t.Fatal(err)
	}

	var out bytes.Buffer
	if err := ValidateVerifyReceipt(rdir, treeA, &out); err != nil || !strings.Contains(out.String(), "matches tree") {
		t.Fatalf("validate verify err=%v out=%q", err, out.String())
	}
	out.Reset()
	if err := ValidateReviewReceipt(rdir, treeA, &out); err != nil || !strings.Contains(out.String(), "reviewer=alice") {
		t.Fatalf("validate review err=%v out=%q", err, out.String())
	}

	if err := ValidateVerifyReceipt(rdir, treeB, nil); err == nil || !strings.Contains(err.Error(), "stale verification receipt") {
		t.Fatalf("expected stale verify receipt, got %v", err)
	}
	if err := ValidateReviewReceipt(rdir, treeB, nil); err == nil || !strings.Contains(err.Error(), "stale review receipt") {
		t.Fatalf("expected stale review receipt, got %v", err)
	}

	if err := WriteReviewReceipt(rdir, treeA, head, "self-skip", "APPROVE", "bad", now); err != nil {
		t.Fatal(err)
	}
	if err := ValidateReviewReceipt(rdir, treeA, nil); err == nil || !strings.Contains(err.Error(), "invalid reviewer identity") {
		t.Fatalf("expected invalid reviewer error, got %v", err)
	}
}

func TestSecretAndConflictScanners(t *testing.T) {
	root := t.TempDir()
	fakeToken := "ghp_" + strings.Repeat("AbCdEf0123", 3)
	if err := os.WriteFile(filepath.Join(root, "secret.txt"), []byte("tok="+fakeToken+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := scanFilesForPatterns(root, []string{"secret.txt"}); err == nil || !strings.Contains(err.Error(), "potential hardcoded secret") {
		t.Fatalf("expected secret detection, got %v", err)
	}

	marker := strings.Repeat("<", 7) + " HEAD\na\n" + strings.Repeat("=", 7) + "\nb\n" + strings.Repeat(">", 7) + " branch\n"
	if err := os.WriteFile(filepath.Join(root, "conflict.txt"), []byte(marker), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := scanFilesForPatterns(root, []string{"conflict.txt"}); err == nil || !strings.Contains(err.Error(), "unresolved merge conflict markers") {
		t.Fatalf("expected conflict detection, got %v", err)
	}

	if err := os.WriteFile(filepath.Join(root, "clean.txt"), []byte("hello world\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := scanFilesForPatterns(root, []string{"clean.txt"}); err != nil {
		t.Fatalf("expected clean scan, got %v", err)
	}
}

func TestEndToEndSubcommands(t *testing.T) {
	dir, rdir := initTempGitRepo(t)
	t.Setenv("SLO_GATE_RECEIPT_DIR", rdir)
	t.Setenv("SLO_GATE_ALLOW_MISSING_GOVULNCHECK", "1")
	chdirTemp(t, dir)

	var out, errBuf bytes.Buffer
	if rc := Run(nil, &out, &errBuf); rc == 0 {
		t.Fatal("expected usage failure on empty args")
	}
	errBuf.Reset()
	if rc := Run([]string{"unknown"}, &out, &errBuf); rc == 0 || !strings.Contains(errBuf.String(), "unknown subcommand") {
		t.Fatalf("expected unknown subcommand error, rc=%d err=%q", rc, errBuf.String())
	}

	out.Reset()
	errBuf.Reset()
	if rc := Run([]string{"install-hooks"}, &out, &errBuf); rc != 0 || !strings.Contains(out.String(), "core.hooksPath=.githooks") {
		t.Fatalf("install-hooks rc=%d out=%q err=%q", rc, out.String(), errBuf.String())
	}

	out.Reset()
	errBuf.Reset()
	if rc := Run([]string{"check-clean"}, &out, &errBuf); rc != 0 {
		t.Fatalf("check-clean rc=%d err=%q", rc, errBuf.String())
	}

	// Run full gate on temp repo (skipping cluster/lint/openapi since temp repo has no GNUmakefile).
	out.Reset()
	errBuf.Reset()
	if rc := Run([]string{"run"}, &out, &errBuf); rc != 0 {
		t.Fatalf("run rc=%d out=%q err=%q", rc, out.String(), errBuf.String())
	}

	// Write review receipt and validate all check-* subcommands.
	out.Reset()
	errBuf.Reset()
	if rc := Run([]string{"write-review", "--reviewer", "reviewer-1", "--summary", "LGTM"}, &out, &errBuf); rc != 0 {
		t.Fatalf("write-review rc=%d err=%q", rc, errBuf.String())
	}
	for _, sub := range []string{"check-verify", "check-review", "check-receipts"} {
		out.Reset()
		errBuf.Reset()
		if rc := Run([]string{sub}, &out, &errBuf); rc != 0 {
			t.Fatalf("%s rc=%d err=%q", sub, rc, errBuf.String())
		}
	}

	// Dirty tree fails check-clean and run.
	if err := os.WriteFile(filepath.Join(dir, "dirty.txt"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	errBuf.Reset()
	if rc := Run([]string{"check-clean"}, &out, &errBuf); rc == 0 || !strings.Contains(errBuf.String(), "working tree is not clean") {
		t.Fatalf("expected dirty failure, rc=%d err=%q", rc, errBuf.String())
	}
	_ = os.Remove(filepath.Join(dir, "dirty.txt"))

	// Invalid reviewer rejected.
	errBuf.Reset()
	if rc := Run([]string{"write-review", "--reviewer", "self-skip"}, &out, &errBuf); rc == 0 || !strings.Contains(errBuf.String(), "invalid reviewer identity") {
		t.Fatalf("expected invalid reviewer, rc=%d err=%q", rc, errBuf.String())
	}
	// Invalid verdict rejected.
	errBuf.Reset()
	if rc := Run([]string{"write-review", "--reviewer", "alice", "--verdict", "REJECT"}, &out, &errBuf); rc == 0 || !strings.Contains(errBuf.String(), "must be APPROVE") {
		t.Fatalf("expected invalid verdict, rc=%d err=%q", rc, errBuf.String())
	}
}

func TestSafeTmpdirAndYAMLValidation(t *testing.T) {
	root := t.TempDir()
	inside := filepath.Join(root, "tmp")
	if err := os.MkdirAll(inside, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TMPDIR", inside)
	safe, cleanup, err := setupSafeTmpdir(root)
	if err != nil {
		t.Fatalf("setupSafeTmpdir: %v", err)
	}
	defer cleanup()
	if isInsideDir(safe, root) {
		t.Fatalf("expected safe tmpdir outside %s, got %s", root, safe)
	}

	// Invalid YAML fails validateRepoYAML.
	wfDir := filepath.Join(root, ".github", "workflows")
	if err := os.MkdirAll(wfDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wfDir, "bad.yml"), []byte("jobs:\n  - : [unclosed\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := validateRepoYAML(root, &out); err == nil || !strings.Contains(err.Error(), "invalid yaml") {
		t.Fatalf("expected invalid yaml error, got %v", err)
	}
}

func TestReceiptFieldErrorsAndFlagParsing(t *testing.T) {
	rdir := t.TempDir()
	tree := strings.Repeat("a", 40)

	cases := []struct {
		name    string
		file    string
		content string
		verify  bool
		wantErr string
	}{
		{"bad verify schema", "verify.receipt", "schema_version=2\nkind=verify\nstatus=PASS\ntree_sha=" + tree + "\n", true, "schema_version=2"},
		{"bad verify kind", "verify.receipt", "schema_version=1\nkind=other\nstatus=PASS\ntree_sha=" + tree + "\n", true, "kind=other"},
		{"bad verify status", "verify.receipt", "schema_version=1\nkind=verify\nstatus=FAIL\ntree_sha=" + tree + "\n", true, "status is not PASS"},
		{"bad verify sha", "verify.receipt", "schema_version=1\nkind=verify\nstatus=PASS\ntree_sha=short\n", true, "malformed tree_sha"},
		{"bad review schema", "review.receipt", "schema_version=9\nkind=review\nverdict=APPROVE\nreviewer=a\ntree_sha=" + tree + "\n", false, "schema_version=9"},
		{"bad review kind", "review.receipt", "schema_version=1\nkind=other\nverdict=APPROVE\nreviewer=a\ntree_sha=" + tree + "\n", false, "kind=other"},
		{"bad review verdict", "review.receipt", "schema_version=1\nkind=review\nverdict=NO\nreviewer=a\ntree_sha=" + tree + "\n", false, "verdict is not APPROVE"},
		{"missing reviewer", "review.receipt", "schema_version=1\nkind=review\nverdict=APPROVE\nreviewer=\ntree_sha=" + tree + "\n", false, "missing reviewer"},
		{"bad review sha", "review.receipt", "schema_version=1\nkind=review\nverdict=APPROVE\nreviewer=alice\ntree_sha=xyz\n", false, "malformed tree_sha"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(filepath.Join(rdir, tc.file), []byte(tc.content), 0o644); err != nil {
				t.Fatal(err)
			}
			var err error
			if tc.verify {
				err = ValidateVerifyReceipt(rdir, tree, nil)
			} else {
				err = ValidateReviewReceipt(rdir, tree, nil)
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("got err=%v, want substring %q", err, tc.wantErr)
			}
		})
	}

	if _, err := parseRunOptions([]string{"--skip-openapi", "--skip-lint", "--skip-cluster", "--write-manifest"}); err != nil {
		t.Fatalf("parseRunOptions valid flags failed: %v", err)
	}
	if _, err := parseRunOptions([]string{"--bogus"}); err == nil {
		t.Fatal("expected error for unknown run option")
	}
	if _, _, _, _, err := parseWriteReviewArgs([]string{"--reviewer"}); err == nil {
		t.Fatal("expected error for missing --reviewer value")
	}
	if _, _, _, _, err := parseWriteReviewArgs([]string{"--bogus"}); err == nil {
		t.Fatal("expected error for unknown write-review option")
	}
	if _, _, _, _, err := parseWriteReviewArgs([]string{"--reviewer", "alice", "--tree", tree, "--verdict", "APPROVE", "--summary", "ok"}); err != nil {
		t.Fatalf("parseWriteReviewArgs valid failed: %v", err)
	}
}

func TestGofmtHygieneManifestAndMakefileBranches(t *testing.T) {
	dir, rdir := initTempGitRepo(t)
	t.Setenv("SLO_GATE_RECEIPT_DIR", rdir)
	chdirTemp(t, dir)

	var out, errBuf bytes.Buffer

	// Missing tools/verify-manifest/main.go fails closed for write-manifest and check-manifest.
	if rc := Run([]string{"write-manifest"}, &out, &errBuf); rc == 0 || !strings.Contains(errBuf.String(), "verify-manifest/main.go is missing") {
		t.Fatalf("expected missing verify-manifest error, rc=%d err=%q", rc, errBuf.String())
	}
	errBuf.Reset()
	if rc := Run([]string{"check-manifest"}, &out, &errBuf); rc == 0 || !strings.Contains(errBuf.String(), "verify-manifest/main.go is missing") {
		t.Fatalf("expected missing verify-manifest error, rc=%d err=%q", rc, errBuf.String())
	}

	// Non-executable tools/check-tooling-hygiene.sh fails closed.
	hygienePath := filepath.Join(dir, "tools", "check-tooling-hygiene.sh")
	if err := os.MkdirAll(filepath.Dir(hygienePath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(hygienePath, []byte("#!/bin/sh\nexit 0\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := runOptionalHygieneScripts(dir, os.Environ(), &out, &errBuf); err == nil || !strings.Contains(err.Error(), "not executable") {
		t.Fatalf("expected non-executable error, got %v", err)
	}
	if err := os.Chmod(hygienePath, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := runOptionalHygieneScripts(dir, os.Environ(), &out, &errBuf); err != nil {
		t.Fatalf("expected executable hygiene script to pass, got %v", err)
	}
	_ = os.RemoveAll(filepath.Join(dir, "tools"))

	// Unformatted Go file fails checkGofmt.
	if err := os.WriteFile(filepath.Join(dir, "main.go"), []byte("package main\nfunc   bad(){}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := checkGofmt(dir, os.Environ(), &out); err == nil || !strings.Contains(err.Error(), "unformatted Go files") {
		t.Fatalf("expected unformatted Go error, got %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "main.go"), []byte("package main\n\nimport \"fmt\"\n\nfunc main() {\n\tfmt.Println(\"ok\")\n}\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// GNUmakefile phases (skip-cluster to avoid Docker dependency).
	makefile := "verify-unit-pbt-cov:\n\t@echo cov-ok\nverify-openapi:\n\t@echo openapi-ok\nverify-lint:\n\t@echo lint-ok\n"
	if err := os.WriteFile(filepath.Join(dir, "GNUmakefile"), []byte(makefile), 0o644); err != nil {
		t.Fatal(err)
	}
	extra, err := runMakefilePhases(dir, os.Environ(), runOptions{skipCluster: true}, &out, &errBuf)
	if err != nil || len(extra) != 2 {
		t.Fatalf("runMakefilePhases err=%v extra=%v", err, extra)
	}

	// check-verify with explicit --tree and invalid --tree.
	if _, err := resolveTargetTree(dir, []string{"--tree"}); err == nil {
		t.Fatal("expected error for missing --tree value")
	}
	if _, err := resolveTargetTree(dir, []string{"--bad"}); err == nil {
		t.Fatal("expected error for unknown flag")
	}
	if _, err := resolveTargetTree(dir, []string{"--tree", "not-hex"}); err == nil {
		t.Fatal("expected error for invalid target tree SHA")
	}
	if got, err := resolveTargetTree(dir, []string{"--tree", strings.Repeat("c", 40)}); err != nil || got != strings.Repeat("c", 40) {
		t.Fatalf("resolveTargetTree got=%q err=%v", got, err)
	}
}

func TestDomainProofManifestGovulncheckAndEnv(t *testing.T) {
	dir, rdir := initTempGitRepo(t)
	chdirTemp(t, dir)

	// Default receiptDir without SLO_GATE_RECEIPT_DIR resolves to <git-dir>/slo-gate.
	t.Setenv("SLO_GATE_RECEIPT_DIR", "")
	rd, err := receiptDir(dir)
	if err != nil || !strings.HasSuffix(rd, filepath.Join(".git", "slo-gate")) {
		t.Fatalf("receiptDir=%q err=%v", rd, err)
	}
	t.Setenv("SLO_GATE_RECEIPT_DIR", rdir)

	// envWithTmpdir replaces existing TMPDIR.
	t.Run("envWithTmpdir", func(t *testing.T) {
		t.Setenv("TMPDIR", "/old")
		updatedEnv := envWithTmpdir("/new-safe")
		foundNew := false
		for _, kv := range updatedEnv {
			if kv == "TMPDIR=/old" {
				t.Fatal("old TMPDIR was not replaced")
			}
			if kv == "TMPDIR=/new-safe" {
				foundNew = true
			}
		}
		if !foundNew {
			t.Fatal("new TMPDIR not found")
		}
	})

	// Domain proof: pass, zero tests, skipped test, failing test.
	testSrc := "package main\nimport \"testing\"\nfunc TestPass(t *testing.T) {}\nfunc TestSkip(t *testing.T) { t.Skip(\"x\") }\nfunc TestFail(t *testing.T) { t.Fatal(\"boom\") }\n"
	if err := os.WriteFile(filepath.Join(dir, "main_test.go"), []byte(testSrc), 0o644); err != nil {
		t.Fatal(err)
	}
	var out, errBuf bytes.Buffer
	if err := runDomainProofSpecs(dir, os.Environ(), []domainProofSpec{{label: "ok", pkg: ".", pattern: "^TestPass$"}}, &out, &errBuf); err != nil {
		t.Fatalf("expected domain proof pass, got %v", err)
	}
	if err := runDomainProofSpecs(dir, os.Environ(), []domainProofSpec{{label: "zero", pkg: ".", pattern: "^TestNone$"}}, &out, &errBuf); err == nil || !strings.Contains(err.Error(), "matched zero tests") {
		t.Fatalf("expected zero-tests error, got %v", err)
	}
	if err := runDomainProofSpecs(dir, os.Environ(), []domainProofSpec{{label: "skip", pkg: ".", pattern: "^TestSkip$"}}, &out, &errBuf); err == nil || !strings.Contains(err.Error(), "skipped tests") {
		t.Fatalf("expected skipped error, got %v", err)
	}
	if err := runDomainProofSpecs(dir, os.Environ(), []domainProofSpec{{label: "fail", pkg: ".", pattern: "^TestFail$"}}, &out, &errBuf); err == nil || !strings.Contains(err.Error(), "failed") {
		t.Fatalf("expected fail error, got %v", err)
	}

	// Stub tools/verify-manifest/main.go to test write-manifest and check-manifest paths.
	stubPath := filepath.Join(dir, "tools", "verify-manifest", "main.go")
	if err := os.MkdirAll(filepath.Dir(stubPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(stubPath, []byte("package main\nfunc main() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	treeSHA, _ := gitOutput(dir, "rev-parse", "HEAD^{tree}")
	headSHA, _ := gitOutput(dir, "rev-parse", "HEAD")
	if err := WriteVerifyReceipt(rdir, treeSHA, headSHA, "main", "gofmt", time.Now()); err != nil {
		t.Fatal(err)
	}
	if rc := Run([]string{"write-manifest"}, &out, &errBuf); rc != 0 {
		t.Fatalf("write-manifest rc=%d err=%q", rc, errBuf.String())
	}
	if rc := Run([]string{"check-manifest"}, &out, &errBuf); rc != 0 {
		t.Fatalf("check-manifest rc=%d err=%q", rc, errBuf.String())
	}

	// checkGovulncheck fails closed when missing and passes with fake binary on PATH.
	t.Setenv("SLO_GATE_ALLOW_MISSING_GOVULNCHECK", "")
	emptyBin := t.TempDir()
	t.Setenv("PATH", emptyBin)
	if err := checkGovulncheck(dir, os.Environ(), &out, &errBuf); err == nil || !strings.Contains(err.Error(), "not installed") {
		t.Fatalf("expected govulncheck missing error, got %v", err)
	}
	if err := os.WriteFile(filepath.Join(emptyBin, "govulncheck"), []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := checkGovulncheck(dir, os.Environ(), &out, &errBuf); err != nil {
		t.Fatalf("expected fake govulncheck to pass, got %v", err)
	}

	// runMakefilePhases with unreachable docker (both skip and fail-closed).
	t.Setenv("SLO_GATE_REQUIRE_CLUSTER", "")
	if _, err := runMakefilePhases(dir, os.Environ(), runOptions{skipOpenAPI: true, skipLint: true}, &out, &errBuf); err != nil {
		t.Fatalf("expected cluster skip when docker missing, got %v", err)
	}
	t.Setenv("SLO_GATE_REQUIRE_CLUSTER", "1")
	if _, err := runMakefilePhases(dir, os.Environ(), runOptions{skipOpenAPI: true, skipLint: true}, &out, &errBuf); err == nil || !strings.Contains(err.Error(), "docker daemon is unavailable") {
		t.Fatalf("expected docker unavailable error, got %v", err)
	}
}

func TestRunWithMakefileAndWriteManifest(t *testing.T) {
	dir, rdir := initTempGitRepo(t)
	t.Setenv("SLO_GATE_RECEIPT_DIR", rdir)
	t.Setenv("SLO_GATE_ALLOW_MISSING_GOVULNCHECK", "1")
	chdirTemp(t, dir)

	makefile := "verify-unit-pbt-cov:\n\t@echo cov-ok\nverify-openapi:\n\t@echo openapi-ok\nverify-lint:\n\t@echo lint-ok\n"
	if err := os.WriteFile(filepath.Join(dir, "GNUmakefile"), []byte(makefile), 0o644); err != nil {
		t.Fatal(err)
	}
	cmdDir := filepath.Join(dir, "cmd", "demo")
	if err := os.MkdirAll(cmdDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cmdDir, "main.go"), []byte("package main\n\nfunc main() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	stubPath := filepath.Join(dir, "tools", "verify-manifest", "main.go")
	if err := os.MkdirAll(filepath.Dir(stubPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(stubPath, []byte("package main\n\nfunc main() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := gitOutput(dir, "add", "."); err != nil {
		t.Fatal(err)
	}
	if _, err := gitOutput(dir, "commit", "-m", "add makefile and cmd"); err != nil {
		t.Fatal(err)
	}
	var out, errBuf bytes.Buffer
	if rc := Run([]string{"run", "--skip-cluster", "--write-manifest"}, &out, &errBuf); rc != 0 {
		t.Fatalf("run with makefile rc=%d out=%q err=%q", rc, out.String(), errBuf.String())
	}

	// Missing pre-commit hook fails install-hooks.
	_ = os.Remove(filepath.Join(dir, ".githooks", "pre-commit"))
	if rc := Run([]string{"install-hooks"}, &out, &errBuf); rc == 0 {
		t.Fatal("expected install-hooks failure when pre-commit is missing")
	}
	if emptyLabel("") != "<empty>" || isHex40(strings.Repeat("z", 40)) {
		t.Fatal("unexpected helper behavior")
	}
}
