package verifygate

import (
	"bytes"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

func TestRunDomainProofSpecsTempModuleFixture(t *testing.T) {
	modRoot := t.TempDir()
	writeTempModuleFile(t, modRoot, "go.mod", "module example.com/domainprooftest\n\ngo 1.24\n")
	writeTempModuleFile(t, modRoot, "notests/pkg.go", "package notests\n\nfunc Value() int { return 42 }\n")
	writeTempModuleFile(t, modRoot, "withtests/pkg.go", "package withtests\n\nfunc Value() int { return 42 }\n")
	writeTempModuleFile(t, modRoot, "withtests/pkg_test.go", `package withtests

import "testing"

func TestMatchingProof(t *testing.T) {
	if Value() != 42 {
		t.Fatal("unexpected value")
	}
}

func TestSkippedProof(t *testing.T) {
	t.Skip("skipped on purpose")
}

func TestFailingProof(t *testing.T) {
	t.Fatal("failed on purpose")
}
`)

	t.Run("package_without_test_files_must_fail", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		err := runDomainProofSpecs(modRoot, os.Environ(), []domainProofSpec{
			{label: "no-test-files", pkg: "./notests", pattern: "^TestMatchingProof$"},
		}, &stdout, &stderr)
		if err == nil {
			t.Fatalf("expected failure for package with no _test.go files, got nil (stdout=%q)", stdout.String())
		}
		if strings.Contains(stdout.String(), "PASS: domain-proof") {
			t.Fatalf("must not report PASS for package with no test files: %q", stdout.String())
		}
	})

	t.Run("actual_matching_test_must_pass", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		err := runDomainProofSpecs(modRoot, os.Environ(), []domainProofSpec{
			{label: "matching", pkg: "./withtests", pattern: "^TestMatchingProof$"},
		}, &stdout, &stderr)
		if err != nil {
			t.Fatalf("expected matching test to pass, got %v (stderr=%s)", err, stderr.String())
		}
		if !strings.Contains(stdout.String(), "PASS: domain-proof (matching)") {
			t.Fatalf("expected PASS output, got %q", stdout.String())
		}
	})

	t.Run("zero_matching_tests_must_fail", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		err := runDomainProofSpecs(modRoot, os.Environ(), []domainProofSpec{
			{label: "zero", pkg: "./withtests", pattern: "^TestDoesNotExist$"},
		}, &stdout, &stderr)
		if err == nil || !strings.Contains(err.Error(), "matched zero tests") {
			t.Fatalf("expected matched zero tests error, got %v", err)
		}
	})

	t.Run("skipped_test_must_fail", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		err := runDomainProofSpecs(modRoot, os.Environ(), []domainProofSpec{
			{label: "skip", pkg: "./withtests", pattern: "^TestSkippedProof$"},
		}, &stdout, &stderr)
		if err == nil || !strings.Contains(err.Error(), "skipped tests") {
			t.Fatalf("expected skipped tests error, got %v", err)
		}
	})

	t.Run("failing_test_must_fail", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		err := runDomainProofSpecs(modRoot, os.Environ(), []domainProofSpec{
			{label: "fail", pkg: "./withtests", pattern: "^TestFailingProof$"},
		}, &stdout, &stderr)
		if err == nil || !strings.Contains(err.Error(), "failed") {
			t.Fatalf("expected failed error, got %v", err)
		}
	})

	t.Run("missing_package_subprocess_failure", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		err := runDomainProofSpecs(modRoot, os.Environ(), []domainProofSpec{
			{label: "missing-pkg", pkg: "./doesnotexist", pattern: "^TestMatchingProof$"},
		}, &stdout, &stderr)
		if err == nil || !strings.Contains(err.Error(), "failed") {
			t.Fatalf("expected subprocess failure error, got %v", err)
		}
	})
}

func TestVerifyDomainProofJSON(t *testing.T) {
	matcher := regexp.MustCompile(`^TestExpected$`)

	cases := []struct {
		name    string
		input   string
		wantErr string
	}{
		{
			name:  "matching_test_pass",
			input: "{\"Action\":\"run\",\"Package\":\"p\",\"Test\":\"TestExpected\"}\n{\"Action\":\"pass\",\"Package\":\"p\",\"Test\":\"TestExpected\"}\n{\"Action\":\"pass\",\"Package\":\"p\"}\n",
		},
		{
			name:    "package_pass_without_test_pass",
			input:   "{\"Action\":\"start\",\"Package\":\"p\"}\n{\"Action\":\"pass\",\"Package\":\"p\"}\n",
			wantErr: "matched zero tests",
		},
		{
			name:    "non_matching_test_pass",
			input:   "{\"Action\":\"pass\",\"Package\":\"p\",\"Test\":\"TestOther\"}\n{\"Action\":\"pass\",\"Package\":\"p\"}\n",
			wantErr: "matched zero tests",
		},
		{
			name:    "package_skip_no_test_files",
			input:   "{\"Action\":\"start\",\"Package\":\"p\"}\n{\"Action\":\"output\",\"Package\":\"p\",\"Output\":\"?\\tp\\t[no test files]\\n\"}\n{\"Action\":\"skip\",\"Package\":\"p\"}\n",
			wantErr: "skipped tests",
		},
		{
			name:    "test_skip_even_with_other_pass",
			input:   "{\"Action\":\"pass\",\"Package\":\"p\",\"Test\":\"TestExpected\"}\n{\"Action\":\"skip\",\"Package\":\"p\",\"Test\":\"TestExpected/sub\"}\n",
			wantErr: "skipped tests",
		},
		{
			name:    "test_fail_event",
			input:   "{\"Action\":\"fail\",\"Package\":\"p\",\"Test\":\"TestExpected\"}\n",
			wantErr: "failed",
		},
		{
			name:    "malformed_json_line",
			input:   "not-json\n",
			wantErr: "malformed event stream",
		},
		{
			name:    "missing_action_field",
			input:   "{\"Package\":\"p\"}\n",
			wantErr: "malformed event stream",
		},
		{
			name:    "empty_stream",
			input:   "",
			wantErr: "malformed event stream",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := verifyDomainProofJSON("unit", matcher, []byte(tc.input))
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("expected nil error, got %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("expected error containing %q, got %v", tc.wantErr, err)
			}
		})
	}
}

func TestCheckDomainProofFailsClosedWhenDirsMissing(t *testing.T) {
	t.Run("direct_call_all_missing", func(t *testing.T) {
		root := t.TempDir()
		var stdout, stderr bytes.Buffer
		err := checkDomainProof(root, os.Environ(), &stdout, &stderr)
		if err == nil || !strings.Contains(err.Error(), "required domain proof directories are missing") {
			t.Fatalf("expected missing directories error, got %v", err)
		}
		for _, want := range []string{"internal/ilb", "internal/bootstrap", "tests"} {
			if !strings.Contains(err.Error(), want) {
				t.Fatalf("expected error to mention %q, got %v", want, err)
			}
		}
	})

	t.Run("direct_call_partial_missing", func(t *testing.T) {
		root := t.TempDir()
		if err := os.MkdirAll(filepath.Join(root, "internal", "ilb"), 0o755); err != nil {
			t.Fatal(err)
		}
		var stdout, stderr bytes.Buffer
		err := checkDomainProof(root, os.Environ(), &stdout, &stderr)
		if err == nil || !strings.Contains(err.Error(), "internal/bootstrap") || !strings.Contains(err.Error(), "tests") {
			t.Fatalf("expected error naming missing bootstrap and tests dirs, got %v", err)
		}
	})

	t.Run("execute_gate_checks_fails_when_partial_dir_present", func(t *testing.T) {
		dir, _ := initTempGitRepo(t)
		writeTempModuleFile(t, dir, "internal/ilb/placeholder.go", "package ilb\n")
		commitTempRepoChanges(t, dir, "add partial domain proof dir")
		t.Setenv("SLO_GATE_ALLOW_MISSING_GOVULNCHECK", "1")

		var stdout, stderr bytes.Buffer
		_, err := executeGateChecks(dir, os.Environ(), runOptions{skipOpenAPI: true, skipLint: true, skipCluster: true}, &stdout, &stderr)
		if err == nil || !strings.Contains(err.Error(), "required domain proof directories are missing") {
			t.Fatalf("expected fail-closed error in executeGateChecks when domain proof dirs are partially missing, got %v", err)
		}
	})
}

func writeTempModuleFile(t *testing.T, root, rel, content string) {
	t.Helper()
	full := filepath.Join(root, rel)
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}
