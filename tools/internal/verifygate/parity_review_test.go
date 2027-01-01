package verifygate

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestMakefileHasTarget(t *testing.T) {
	cases := []struct {
		name     string
		makefile string
		target   string
		want     bool
	}{
		{
			name:     "single_target",
			makefile: "verify-ts-sdk:\n\t@echo ok\n",
			target:   "verify-ts-sdk",
			want:     true,
		},
		{
			name:     "colisted_targets_second",
			makefile: "lint verify-ts-sdk:\n\t@echo ok\n",
			target:   "verify-ts-sdk",
			want:     true,
		},
		{
			name:     "colisted_targets_first",
			makefile: "verify-ts-sdk lint: dep1\n\t@echo ok\n",
			target:   "verify-ts-sdk",
			want:     true,
		},
		{
			name:     "double_colon_rule",
			makefile: "verify-ts-sdk:: dep1\n\t@echo ok\n",
			target:   "verify-ts-sdk",
			want:     true,
		},
		{
			name:     "simple_variable_assignment",
			makefile: "verify-ts-sdk:=npm test\n",
			target:   "verify-ts-sdk",
			want:     false,
		},
		{
			name:     "spaced_simple_variable_assignment",
			makefile: "verify-ts-sdk := npm test\n",
			target:   "verify-ts-sdk",
			want:     false,
		},
		{
			name:     "append_variable_assignment",
			makefile: "verify-ts-sdk += foo: bar\n",
			target:   "verify-ts-sdk",
			want:     false,
		},
		{
			name:     "conditional_variable_assignment",
			makefile: "verify-ts-sdk ?= foo: bar\n",
			target:   "verify-ts-sdk",
			want:     false,
		},
		{
			name:     "posix_variable_assignment",
			makefile: "verify-ts-sdk::=npm test\n",
			target:   "verify-ts-sdk",
			want:     false,
		},
		{
			name:     "immediate_variable_assignment",
			makefile: "verify-ts-sdk:::=npm test\n",
			target:   "verify-ts-sdk",
			want:     false,
		},
		{
			name:     "recursive_variable_assignment_with_colon",
			makefile: "FOO = verify-ts-sdk: bar\n",
			target:   "verify-ts-sdk",
			want:     false,
		},
		{
			name:     "phony_declaration_only",
			makefile: ".PHONY: verify-ts-sdk\n",
			target:   "verify-ts-sdk",
			want:     false,
		},
		{
			name:     "comment_line",
			makefile: "# verify-ts-sdk:\n",
			target:   "verify-ts-sdk",
			want:     false,
		},
		{
			name:     "recipe_line",
			makefile: "all:\n\tverify-ts-sdk:\n",
			target:   "verify-ts-sdk",
			want:     false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "GNUmakefile")
			if err := os.WriteFile(path, []byte(tc.makefile), 0o644); err != nil {
				t.Fatal(err)
			}
			if got := makefileHasTarget(path, tc.target); got != tc.want {
				t.Fatalf("makefileHasTarget(%q) = %v, want %v", tc.makefile, got, tc.want)
			}
		})
	}
}

func TestExecuteGateChecksTSSDKWithoutMakefile(t *testing.T) {
	t.Run("missing_manifest_fails_closed", func(t *testing.T) {
		dir, _ := initTempGitRepo(t)
		writeTempModuleFile(t, dir, "packages/orchestra-sdk/index.ts", "export const ok = true;\n")
		commitTempRepoChanges(t, dir, "add sdk dir without manifest")
		t.Setenv("SLO_GATE_ALLOW_MISSING_GOVULNCHECK", "1")

		var stdout, stderr bytes.Buffer
		_, err := executeGateChecks(dir, os.Environ(), runOptions{skipOpenAPI: true, skipLint: true, skipCluster: true}, &stdout, &stderr)
		if err == nil || !strings.Contains(err.Error(), "packages/orchestra-sdk/package.json is required for verify-ts-sdk") {
			t.Fatalf("expected fail-closed missing manifest error without GNUmakefile, got %v", err)
		}
	})

	t.Run("runs_npm_ci_and_test_when_manifest_present", func(t *testing.T) {
		dir, _ := initTempGitRepo(t)
		writeTempModuleFile(t, dir, "packages/orchestra-sdk/package.json", "{\"name\":\"@groeponline/orchestra-sdk\"}\n")
		commitTempRepoChanges(t, dir, "add sdk manifest without makefile")
		t.Setenv("SLO_GATE_ALLOW_MISSING_GOVULNCHECK", "1")

		fakeBin := t.TempDir()
		logFile := filepath.Join(t.TempDir(), "npm.log")
		npmStub := "#!/bin/sh\necho \"$*\" >> \"" + logFile + "\"\nexit 0\n"
		if err := os.WriteFile(filepath.Join(fakeBin, "npm"), []byte(npmStub), 0o755); err != nil {
			t.Fatal(err)
		}
		t.Setenv("PATH", fakeBin+":"+os.Getenv("PATH"))

		var stdout, stderr bytes.Buffer
		checks, err := executeGateChecks(dir, os.Environ(), runOptions{skipOpenAPI: true, skipLint: true, skipCluster: true}, &stdout, &stderr)
		if err != nil {
			t.Fatalf("executeGateChecks: %v\nstdout=%s\nstderr=%s", err, stdout.String(), stderr.String())
		}
		if !strings.Contains(checks, "verify-ts-sdk") {
			t.Fatalf("expected verify-ts-sdk in checks, got %q", checks)
		}
		if !strings.Contains(stdout.String(), "PASS: verify-ts-sdk") {
			t.Fatalf("expected PASS: verify-ts-sdk in stdout, got:\n%s", stdout.String())
		}
		rawLog, err := os.ReadFile(logFile)
		if err != nil {
			t.Fatalf("read npm log: %v", err)
		}
		lines := strings.Split(strings.TrimSpace(string(rawLog)), "\n")
		if len(lines) != 2 || lines[0] != "ci --ignore-scripts --no-audit --no-fund" || lines[1] != "test" {
			t.Fatalf("unexpected npm invocations: %q", lines)
		}
	})

	t.Run("npm_test_failure_fails_closed", func(t *testing.T) {
		dir, _ := initTempGitRepo(t)
		writeTempModuleFile(t, dir, "packages/orchestra-sdk/package.json", "{\"name\":\"@groeponline/orchestra-sdk\"}\n")
		commitTempRepoChanges(t, dir, "add sdk manifest for failing npm test")
		t.Setenv("SLO_GATE_ALLOW_MISSING_GOVULNCHECK", "1")

		fakeBin := t.TempDir()
		npmStub := "#!/bin/sh\nif [ \"$1\" = \"test\" ]; then exit 1; fi\nexit 0\n"
		if err := os.WriteFile(filepath.Join(fakeBin, "npm"), []byte(npmStub), 0o755); err != nil {
			t.Fatal(err)
		}
		t.Setenv("PATH", fakeBin+":"+os.Getenv("PATH"))

		var stdout, stderr bytes.Buffer
		_, err := executeGateChecks(dir, os.Environ(), runOptions{skipOpenAPI: true, skipLint: true, skipCluster: true}, &stdout, &stderr)
		if err == nil || !strings.Contains(err.Error(), "verify-ts-sdk npm test failed") {
			t.Fatalf("expected verify-ts-sdk npm test failure, got %v", err)
		}
	})
}
