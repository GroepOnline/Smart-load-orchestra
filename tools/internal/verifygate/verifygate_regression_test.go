package verifygate

import (
	"bytes"
	"fmt"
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

func TestRunOptionalHygieneScriptsFailsClosedWhenNonExecutable(t *testing.T) {
	scripts := []string{
		"tools/check-agents-md.sh",
		"tools/check-large-files.sh",
		"tools/check-todo-debt.sh",
		"tools/check-tooling-hygiene.sh",
		"tools/check-hygiene.sh",
	}
	for _, script := range scripts {
		t.Run(filepath.Base(script), func(t *testing.T) {
			root := t.TempDir()
			full := filepath.Join(root, script)
			if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(full, []byte("#!/bin/sh\necho RAN_"+filepath.Base(script)+"\nexit 0\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			var out, errBuf bytes.Buffer
			err := runOptionalHygieneScripts(root, os.Environ(), &out, &errBuf)
			if err == nil || !strings.Contains(err.Error(), script) || !strings.Contains(err.Error(), "chmod +x") {
				t.Fatalf("expected fail-closed chmod +x error for %s, got %v", script, err)
			}

			if err := os.Chmod(full, 0o755); err != nil {
				t.Fatal(err)
			}
			out.Reset()
			if err := runOptionalHygieneScripts(root, os.Environ(), &out, &errBuf); err != nil {
				t.Fatalf("expected executable %s to succeed, got %v", script, err)
			}
			if !strings.Contains(out.String(), "RAN_"+filepath.Base(script)) {
				t.Fatalf("expected %s to execute, stdout=%q", script, out.String())
			}

			if err := os.WriteFile(full, []byte("#!/bin/sh\nexit 2\n"), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := runOptionalHygieneScripts(root, os.Environ(), &out, &errBuf); err == nil || !strings.Contains(err.Error(), script+" failed") {
				t.Fatalf("expected failure error for %s, got %v", script, err)
			}
		})
	}
}

func TestExecuteGateChecksRunsILBAutoresearch(t *testing.T) {
	dir, _ := initTempGitRepo(t)
	stub := `package main

import (
	"fmt"
	"os"
	"strings"
)

func main() {
	joined := strings.Join(os.Args[1:], " ")
	if joined != "--deterministic-only --baseline configs/ilb-autoresearch-baseline.jsonl" {
		fmt.Fprintf(os.Stderr, "unexpected args: %q\n", joined)
		os.Exit(2)
	}
	fmt.Println("STUB_ILB_AUTORESEARCH_OK")
}
`
	stubPath := filepath.Join(dir, "tools", "ilb-autoresearch", "main.go")
	if err := os.MkdirAll(filepath.Dir(stubPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(stubPath, []byte(stub), 0o644); err != nil {
		t.Fatal(err)
	}
	baselinePath := filepath.Join(dir, "configs", "ilb-autoresearch-baseline.jsonl")
	if err := os.MkdirAll(filepath.Dir(baselinePath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(baselinePath, []byte("{}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	commitTempRepoChanges(t, dir, "add ilb-autoresearch stub")

	t.Setenv("SLO_GATE_ALLOW_MISSING_GOVULNCHECK", "1")
	var stdout, stderr bytes.Buffer
	checks, err := executeGateChecks(dir, os.Environ(), runOptions{skipOpenAPI: true, skipLint: true, skipCluster: true}, &stdout, &stderr)
	if err != nil {
		t.Fatalf("executeGateChecks: %v\nstdout=%s\nstderr=%s", err, stdout.String(), stderr.String())
	}
	if !strings.Contains(checks, "ilb-autoresearch") {
		t.Fatalf("expected ilb-autoresearch in checks, got %q", checks)
	}
	if !strings.Contains(stdout.String(), "STUB_ILB_AUTORESEARCH_OK") || !strings.Contains(stdout.String(), "PASS: ilb-autoresearch") {
		t.Fatalf("expected ilb-autoresearch output in stdout, got:\n%s", stdout.String())
	}

	failStub := "package main\n\nimport \"os\"\n\nfunc main() {\n\tos.Exit(1)\n}\n"
	if err := os.WriteFile(stubPath, []byte(failStub), 0o644); err != nil {
		t.Fatal(err)
	}
	commitTempRepoChanges(t, dir, "make ilb-autoresearch fail")
	if _, err := executeGateChecks(dir, os.Environ(), runOptions{skipOpenAPI: true, skipLint: true, skipCluster: true}, &stdout, &stderr); err == nil || !strings.Contains(err.Error(), "ilb-autoresearch failed") {
		t.Fatalf("expected ilb-autoresearch failure, got %v", err)
	}
}

func assertRunMakefilePhasesRunsPackageTarget(t *testing.T, target, stubToken string, relPkgPath ...string) {
	t.Helper()
	dir, _ := initTempGitRepo(t)
	makefile := fmt.Sprintf(".PHONY: %s\n%s:\n\t@echo %s\n", target, target, stubToken)
	if err := os.WriteFile(filepath.Join(dir, "GNUmakefile"), []byte(makefile), 0o644); err != nil {
		t.Fatal(err)
	}
	pkgPath := filepath.Join(append([]string{dir}, relPkgPath...)...)
	if err := os.MkdirAll(filepath.Dir(pkgPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(pkgPath, []byte("{}\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	var stdout, stderr bytes.Buffer
	extra, err := runMakefilePhases(dir, os.Environ(), runOptions{skipOpenAPI: true, skipLint: true, skipCluster: true}, &stdout, &stderr)
	if err != nil {
		t.Fatalf("runMakefilePhases: %v\nstdout=%s\nstderr=%s", err, stdout.String(), stderr.String())
	}
	if len(extra) != 1 || extra[0] != target {
		t.Fatalf("expected extra=[%s], got %v", target, extra)
	}
	if !strings.Contains(stdout.String(), stubToken) || !strings.Contains(stdout.String(), "PASS: "+target) {
		t.Fatalf("expected %s output in stdout, got:\n%s", target, stdout.String())
	}

	failMakefile := fmt.Sprintf(".PHONY: %s\n%s:\n\t@exit 1\n", target, target)
	if err := os.WriteFile(filepath.Join(dir, "GNUmakefile"), []byte(failMakefile), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := runMakefilePhases(dir, os.Environ(), runOptions{skipOpenAPI: true, skipLint: true, skipCluster: true}, &stdout, &stderr); err == nil || !strings.Contains(err.Error(), "make "+target+" failed") {
		t.Fatalf("expected make %s failure, got %v", target, err)
	}
}

func assertRunMakefilePhasesFailsClosedWhenManifestMissing(t *testing.T, target, dirSubtestName, wantErr string, relPkgDir ...string) {
	t.Helper()
	t.Run("makefile_target_without_manifest", func(t *testing.T) {
		dir, _ := initTempGitRepo(t)
		makefile := fmt.Sprintf(".PHONY: %s\n%s:\n\t@echo ok\n", target, target)
		if err := os.WriteFile(filepath.Join(dir, "GNUmakefile"), []byte(makefile), 0o644); err != nil {
			t.Fatal(err)
		}
		var stdout, stderr bytes.Buffer
		if _, err := runMakefilePhases(dir, os.Environ(), runOptions{skipOpenAPI: true, skipLint: true, skipCluster: true}, &stdout, &stderr); err == nil || !strings.Contains(err.Error(), wantErr) {
			t.Fatalf("expected fail-closed error when manifest is missing, got %v", err)
		}
	})

	t.Run(dirSubtestName, func(t *testing.T) {
		dir, _ := initTempGitRepo(t)
		makefile := ".PHONY: verify-lint\nverify-lint:\n\t@echo ok\n"
		if err := os.WriteFile(filepath.Join(dir, "GNUmakefile"), []byte(makefile), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(append([]string{dir}, relPkgDir...)...), 0o755); err != nil {
			t.Fatal(err)
		}
		var stdout, stderr bytes.Buffer
		if _, err := runMakefilePhases(dir, os.Environ(), runOptions{skipOpenAPI: true, skipLint: true, skipCluster: true}, &stdout, &stderr); err == nil || !strings.Contains(err.Error(), wantErr) {
			t.Fatalf("expected fail-closed error when package dir exists without manifest, got %v", err)
		}
	})
}

func TestRunMakefilePhasesRunsVerifyTSSDK(t *testing.T) {
	assertRunMakefilePhasesRunsPackageTarget(t, "verify-ts-sdk", "STUB_TS_SDK_OK", "packages", "orchestra-sdk", "package.json")
}

func TestRunILBAutoresearchFailsClosedWhenPartiallyMissing(t *testing.T) {
	t.Run("tool_without_baseline", func(t *testing.T) {
		root := t.TempDir()
		if err := os.MkdirAll(filepath.Join(root, "tools", "ilb-autoresearch"), 0o755); err != nil {
			t.Fatal(err)
		}
		var stdout, stderr bytes.Buffer
		if _, err := runILBAutoresearch(root, os.Environ(), &stdout, &stderr); err == nil || !strings.Contains(err.Error(), "ilb-autoresearch requires both") {
			t.Fatalf("expected fail-closed error when baseline is missing, got %v", err)
		}
	})

	t.Run("baseline_without_tool", func(t *testing.T) {
		root := t.TempDir()
		baseline := filepath.Join(root, "configs", "ilb-autoresearch-baseline.jsonl")
		if err := os.MkdirAll(filepath.Dir(baseline), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(baseline, []byte("{}\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		var stdout, stderr bytes.Buffer
		if _, err := runILBAutoresearch(root, os.Environ(), &stdout, &stderr); err == nil || !strings.Contains(err.Error(), "ilb-autoresearch requires both") {
			t.Fatalf("expected fail-closed error when tool dir is missing, got %v", err)
		}
	})
}

func TestRunMakefilePhasesFailsClosedWhenSDKManifestMissing(t *testing.T) {
	assertRunMakefilePhasesFailsClosedWhenManifestMissing(t, "verify-ts-sdk", "sdk_dir_without_manifest", "packages/orchestra-sdk/package.json is required", "packages", "orchestra-sdk")
}

func TestRunMakefilePhasesRunsVerifyMobileUI(t *testing.T) {
	assertRunMakefilePhasesRunsPackageTarget(t, "verify-mobile-ui", "STUB_MOBILE_UI_OK", "web", "mobile", "package.json")
}

func TestRunMakefilePhasesFailsClosedWhenMobileUIManifestMissing(t *testing.T) {
	assertRunMakefilePhasesFailsClosedWhenManifestMissing(t, "verify-mobile-ui", "mobile_dir_without_manifest", "web/mobile/package.json is required", "web", "mobile")
}

func TestRunMobileUIDirect(t *testing.T) {
	t.Run("absent_dir_skips", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		ran, err := runMobileUIDirect(t.TempDir(), os.Environ(), &stdout, &stderr)
		if err != nil || ran {
			t.Fatalf("runMobileUIDirect() = (%v, %v), want (false, nil)", ran, err)
		}
	})

	t.Run("missing_manifest_fails_closed", func(t *testing.T) {
		root := t.TempDir()
		if err := os.MkdirAll(filepath.Join(root, "web", "mobile"), 0o755); err != nil {
			t.Fatal(err)
		}
		var stdout, stderr bytes.Buffer
		ran, err := runMobileUIDirect(root, os.Environ(), &stdout, &stderr)
		if ran || err == nil || !strings.Contains(err.Error(), "web/mobile/package.json is required") {
			t.Fatalf("runMobileUIDirect() = (%v, %v), want missing manifest error", ran, err)
		}
	})

	t.Run("runs_ci_lint_check_build_test", func(t *testing.T) {
		root := t.TempDir()
		mobileDir := filepath.Join(root, "web", "mobile")
		if err := os.MkdirAll(mobileDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(mobileDir, "package.json"), []byte("{}\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		binDir := t.TempDir()
		logFile := filepath.Join(root, "npm.log")
		stub := "#!/bin/sh\necho \"$*\" >> \"" + logFile + "\"\n"
		if err := os.WriteFile(filepath.Join(binDir, "npm"), []byte(stub), 0o755); err != nil {
			t.Fatal(err)
		}
		t.Setenv("PATH", binDir+":"+os.Getenv("PATH"))
		var stdout, stderr bytes.Buffer
		ran, err := runMobileUIDirect(root, os.Environ(), &stdout, &stderr)
		if err != nil || !ran {
			t.Fatalf("runMobileUIDirect() = (%v, %v), want (true, nil), stderr=%s", ran, err, stderr.String())
		}
		if !strings.Contains(stdout.String(), "PASS: verify-mobile-ui") {
			t.Fatalf("expected PASS: verify-mobile-ui in stdout, got %q", stdout.String())
		}
		logged, err := os.ReadFile(logFile)
		if err != nil {
			t.Fatal(err)
		}
		wantSteps := []string{
			"ci --ignore-scripts --no-audit --no-fund",
			"run lint",
			"run check",
			"run build",
			"test",
		}
		for _, want := range wantSteps {
			if !strings.Contains(string(logged), want) {
				t.Errorf("expected npm invocation %q in log:\n%s", want, string(logged))
			}
		}
	})
}

func commitTempRepoChanges(t *testing.T, dir, msg string) {
	t.Helper()
	for _, args := range [][]string{{"add", "."}, {"commit", "-m", msg}} {
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
}
