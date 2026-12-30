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
		if after, ok := strings.CutPrefix(entry, "PATH="); ok {
			env = append(env, "PATH="+dir+":"+after)
			continue
		}
		env = append(env, entry)
	}
	return env
}

func TestScanFilesForPatternsPEMPrivateKeyDetection(t *testing.T) {
	begin := "-----BEGIN "
	end := "-----END "
	fakeBody := "MC4CAQAwBQYDK2VwBCIEINTuctv5E1hK1bbY8fdp+K06/nwoy/HU++CXqI9EdVhC"

	rejected := []struct {
		name    string
		content string
	}{
		{
			name:    "multiline-pkcs8",
			content: begin + "PRIVATE KEY-----\n" + fakeBody + "\n" + end + "PRIVATE KEY-----\n",
		},
		{
			name:    "multiline-encrypted-rsa",
			content: begin + "RSA PRIVATE KEY-----\nProc-Type: 4,ENCRYPTED\nDEK-Info: AES-128-CBC,0123456789ABCDEF\n\n" + fakeBody + "\n" + end + "RSA PRIVATE KEY-----\n",
		},
		{
			name:    "multiline-openssh",
			content: begin + "OPENSSH PRIVATE KEY-----\n" + fakeBody + "\n" + end + "OPENSSH PRIVATE KEY-----\n",
		},
		{
			name:    "multiline-pgp-block",
			content: begin + "PGP PRIVATE KEY BLOCK-----\nVersion: GnuPG v2\n\n" + fakeBody + "\n" + end + "PGP PRIVATE KEY BLOCK-----\n",
		},
		{
			name:    "multiline-truncated-without-end",
			content: begin + "EC PRIVATE KEY-----\n" + fakeBody + "\n",
		},
		{
			name:    "multiline-concatenated-string",
			content: "const k = \"" + begin + "PRIVATE KEY-----\\n\" +\n\t\"" + fakeBody + "\\n\" +\n\t\"" + end + "PRIVATE KEY-----\\n\";\n",
		},
		{
			name:    "multiline-inline-end-on-body-line",
			content: begin + "PRIVATE KEY-----\n" + fakeBody + end + "PRIVATE KEY-----\n",
		},
		{
			name:    "singleline-escaped-newlines",
			content: "KEY=\"" + begin + "PRIVATE KEY-----\\n" + fakeBody + "\\n" + end + "PRIVATE KEY-----\\n\"\n",
		},
		{
			name:    "singleline-space-separated",
			content: "KEY=\"" + begin + "EC PRIVATE KEY----- " + fakeBody + " " + end + "EC PRIVATE KEY-----\"\n",
		},
		{
			name:    "singleline-encrypted-armor",
			content: "KEY=\"" + begin + "RSA PRIVATE KEY-----\\nProc-Type: 4,ENCRYPTED\\n\\n" + fakeBody + "\\n" + end + "RSA PRIVATE KEY-----\"\n",
		},
	}

	for _, tc := range rejected {
		t.Run("reject_"+tc.name, func(t *testing.T) {
			root := t.TempDir()
			if err := os.WriteFile(filepath.Join(root, "fixture.txt"), []byte(tc.content), 0o644); err != nil {
				t.Fatal(err)
			}
			err := scanFilesForPatterns(root, []string{"fixture.txt"})
			if err == nil || !strings.Contains(err.Error(), "potential hardcoded secret") {
				t.Fatalf("expected hardcoded secret failure for %s, got %v", tc.name, err)
			}
		})
	}

	allowed := []struct {
		name    string
		content string
	}{
		{
			name:    "dpop-pem-regex-matcher",
			content: "const match = pem.match(/" + begin + "PRIVATE KEY-----([\\s\\S]+?)" + end + "PRIVATE KEY-----/);\n",
		},
		{
			name:    "dpop-ephemeral-test-template",
			content: "const pem = `" + begin + "PRIVATE KEY-----\\n${Buffer.from(pkcs8).toString(\"base64\")}\\n" + end + "PRIVATE KEY-----\\n`;\n",
		},
		{
			name:    "multiline-ephemeral-template",
			content: "const pem = `" + begin + "PRIVATE KEY-----\n${Buffer.from(pkcs8).toString(\"base64\")}\n" + end + "PRIVATE KEY-----`;\n",
		},
		{
			name:    "go-sprintf-template",
			content: "pem := fmt.Sprintf(\"" + begin + "PRIVATE KEY-----\\n%s\\n" + end + "PRIVATE KEY-----\\n\", b64)\n",
		},
		{
			name:    "empty-pem-markers",
			content: begin + "PRIVATE KEY-----\n\n" + end + "PRIVATE KEY-----\n",
		},
	}

	for _, tc := range allowed {
		t.Run("allow_"+tc.name, func(t *testing.T) {
			root := t.TempDir()
			if err := os.WriteFile(filepath.Join(root, "fixture.txt"), []byte(tc.content), 0o644); err != nil {
				t.Fatal(err)
			}
			if err := scanFilesForPatterns(root, []string{"fixture.txt"}); err != nil {
				t.Fatalf("unexpected false positive for %s: %v", tc.name, err)
			}
		})
	}
}
