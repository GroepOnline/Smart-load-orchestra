package main

import (
	"bytes"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errors.New("write failed") }

func TestIsCheckedBudgetFile(t *testing.T) {
	for _, tc := range []struct {
		path string
		want bool
	}{
		{"cmd/chef-bridge/direct.go", true},
		{"internal/domain/validate.go", true},
		{"tools/check-file-budgets/main.go", true},
		{"tests/conformance/suite.go", true},
		{"tests/integration/harness/harness.go", true},
		{"./internal/redisstore/entity_store.go", true},
		{"scripts/verify-gate.sh", true},
		{".agents/skills/pr-lifecycle/scripts/snapshot.sh", true},
		{".cursor/skills/verify-chef-orchestrator/scripts/verify-smoke.sh", true},
		{"tests/integration/testdata/m7_valkey_failover.sh", true},
		{"top-level.sh", true},
		{"internal/domain/validate_test.go", false},
		{"internal/httpapi/control/server.gen.go", false},
		{"internal/httpapi/control/types_gen.go", false},
		{"tests/conformance/mock.go", true},
		{"tests/architecture_test.go", false},
		{"tests/conformance/checks_test.go", false},
		{"scripts/foo.go", false},
		{"internal/domain/README.md", false},
	} {
		if got := isCheckedBudgetFile(tc.path); got != tc.want {
			t.Errorf("isCheckedBudgetFile(%q) = %v, want %v", tc.path, got, tc.want)
		}
	}
}

func TestIsCheckedTestBudgetFile(t *testing.T) {
	for _, tc := range []struct {
		path string
		want bool
	}{
		{"cmd/chef-bridge/direct_test.go", true},
		{"internal/domain/validate_test.go", true},
		{"tools/check-file-budgets/main_test.go", true},
		{"tests/architecture_test.go", true},
		{"tests/conformance/checks_test.go", true},
		{"./internal/redisstore/entity_store_test.go", true},
		{"internal/httpapi/control/adapter_crud_gen_test.go", false},
		{"internal/httpapi/control/transport.gen_test.go", false},
		{"internal/domain/validate.go", false},
		{"scripts/foo_test.go", false},
		{"top_test.go", false},
		{"internal/domain/README.md", false},
	} {
		if got := isCheckedTestBudgetFile(tc.path); got != tc.want {
			t.Errorf("isCheckedTestBudgetFile(%q) = %v, want %v", tc.path, got, tc.want)
		}
	}
}

func TestCountLines(t *testing.T) {
	for _, tc := range []struct {
		name string
		data string
		want int
	}{
		{"empty", "", 0},
		{"single newline", "package a\n", 1},
		{"no trailing newline", "package a", 1},
		{"three lines with trailing newline", "a\nb\nc\n", 3},
		{"three lines without trailing newline", "a\nb\nc", 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := countLines([]byte(tc.data)); got != tc.want {
				t.Fatalf("countLines(%q) = %d, want %d", tc.data, got, tc.want)
			}
		})
	}
}

func TestValidate(t *testing.T) {
	for _, tc := range []struct {
		name     string
		counts   map[string]int
		baseline map[string]int
		wantErr  string
		wantOut  string
	}{
		{
			name:     "all within default budget",
			counts:   map[string]int{"internal/a/a.go": 500, "cmd/b/b.go": 120, "scripts/ok.sh": 45},
			baseline: map[string]int{},
			wantOut:  "OK: 3 tracked files (2 Go, 1 shell) within 500-line budget (0 ratcheted)",
		},
		{
			name:     "unratcheted file exceeds default cap",
			counts:   map[string]int{"internal/a/a.go": 501},
			baseline: map[string]int{},
			wantErr:  "1 violation(s)",
			wantOut:  "exceeds default budget of 500 lines",
		},
		{
			name:     "ratcheted file matches cap",
			counts:   map[string]int{"internal/a/legacy.go": 720},
			baseline: map[string]int{"internal/a/legacy.go": 720},
			wantOut:  "OK: 1 tracked files (1 Go, 0 shell) within 500-line budget (1 ratcheted)",
		},
		{
			name:     "ratcheted file grows past cap",
			counts:   map[string]int{"internal/a/legacy.go": 721},
			baseline: map[string]int{"internal/a/legacy.go": 720},
			wantErr:  "1 violation(s)",
			wantOut:  "exceeds ratchet cap of 720 lines",
		},
		{
			name:     "ratcheted file shrinks above default cap requires lowering",
			counts:   map[string]int{"internal/a/legacy.go": 650},
			baseline: map[string]int{"internal/a/legacy.go": 720},
			wantErr:  "1 violation(s)",
			wantOut:  "lower ratchet cap to 650 in baseline",
		},
		{
			name:     "ratcheted file shrinks to within default cap requires removal",
			counts:   map[string]int{"internal/a/legacy.go": 480},
			baseline: map[string]int{"internal/a/legacy.go": 720},
			wantErr:  "1 violation(s)",
			wantOut:  "now within default budget 500 (ratchet cap 720); remove entry from baseline",
		},
		{
			name:     "baseline cap at or below default budget rejected",
			counts:   map[string]int{"internal/a/legacy.go": 500},
			baseline: map[string]int{"internal/a/legacy.go": 500},
			wantErr:  "1 violation(s)",
			wantOut:  "at or below default budget 500; remove entry from baseline",
		},
		{
			name:     "stale baseline entry rejected",
			counts:   map[string]int{"internal/a/a.go": 100},
			baseline: map[string]int{"internal/a/deleted.go": 600},
			wantErr:  "1 violation(s)",
			wantOut:  "stale ratchet entry",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			err := validate(&buf, tc.counts, tc.baseline, 500)
			checkError(t, err, tc.wantErr)
			if tc.wantOut != "" && !strings.Contains(buf.String(), tc.wantOut) {
				t.Fatalf("output = %q; want substring %q", buf.String(), tc.wantOut)
			}
		})
	}

	checkError(t, validate(failingWriter{}, map[string]int{"internal/a/a.go": 10}, map[string]int{}, 500), "write failed")
	checkError(t, validate(failingWriter{}, map[string]int{"internal/a/a.go": 501}, map[string]int{}, 500), "write failed")
}

func TestRunEndToEnd(t *testing.T) {
	dir := t.TempDir()
	runGit(t, dir, "init")

	writeLines(t, filepath.Join(dir, "internal/ok/small.go"), 10)
	writeLines(t, filepath.Join(dir, "internal/ok/small_test.go"), 600)
	writeLines(t, filepath.Join(dir, "internal/ok/server.gen.go"), 600)
	writeLines(t, filepath.Join(dir, "internal/ok/types_gen.go"), 600)
	writeLines(t, filepath.Join(dir, "internal/ok/transport_gen_test.go"), 1200)
	writeLines(t, filepath.Join(dir, "internal/ok/server.gen_test.go"), 1200)
	writeLines(t, filepath.Join(dir, "cmd/legacy/big.go"), 520)
	writeLines(t, filepath.Join(dir, "tests/conformance/harness.go"), 540)
	writeLines(t, filepath.Join(dir, "tests/conformance/harness_test.go"), 920)
	writeLines(t, filepath.Join(dir, "scripts/legacy.sh"), 530)
	writeLines(t, filepath.Join(dir, ".agents/skills/demo/scripts/check.sh"), 25)

	baselinePath := filepath.Join(dir, "tools/check-file-budgets/baseline.json")
	if err := os.MkdirAll(filepath.Dir(baselinePath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(baselinePath, []byte(`{"default_max_lines":500,"files":{"cmd/legacy/big.go":520,"scripts/legacy.sh":530,"tests/conformance/harness.go":540}}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	testBaselinePath := filepath.Join(dir, "tools/check-file-budgets/test-baseline.json")
	if err := os.WriteFile(testBaselinePath, []byte(`{"default_max_lines":800,"files":{"tests/conformance/harness_test.go":920}}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	runGit(t, dir, "add", ".")

	var out bytes.Buffer
	checkError(t, run([]string{"--root", dir}, &out), "")
	if !strings.Contains(out.String(), "OK: 5 tracked files (3 Go, 2 shell) within 500-line budget (3 ratcheted)") {
		t.Fatalf("unexpected output: %q", out.String())
	}
	if !strings.Contains(out.String(), "OK: 2 tracked test files within 800-line budget (1 ratcheted)") {
		t.Fatalf("unexpected test output: %q", out.String())
	}

	// Grow unratcheted test file past 800-line default budget -> fails.
	writeLines(t, filepath.Join(dir, "internal/ok/small_test.go"), 801)
	out.Reset()
	checkError(t, run([]string{"--root", dir}, &out), "1 violation(s)")
	if !strings.Contains(out.String(), "internal/ok/small_test.go: 801 lines exceeds default budget of 800 lines") {
		t.Fatalf("expected test default budget failure, got %q", out.String())
	}
	writeLines(t, filepath.Join(dir, "internal/ok/small_test.go"), 600)

	// Shrink ratcheted test file above 800 -> fails with tighten reminder.
	writeLines(t, filepath.Join(dir, "tests/conformance/harness_test.go"), 850)
	out.Reset()
	checkError(t, run([]string{"--root", dir}, &out), "1 violation(s)")
	if !strings.Contains(out.String(), "tests/conformance/harness_test.go: 850 lines is below ratchet cap 920; lower ratchet cap to 850 in baseline") {
		t.Fatalf("expected test ratchet tighten reminder, got %q", out.String())
	}
	writeLines(t, filepath.Join(dir, "tests/conformance/harness_test.go"), 920)

	// Grow legacy file by 1 line -> fails.
	writeLines(t, filepath.Join(dir, "cmd/legacy/big.go"), 521)
	checkError(t, run([]string{"--root", dir}, io.Discard), "1 violation(s)")

	// Shrink legacy file -> fails with tighten reminder.
	writeLines(t, filepath.Join(dir, "cmd/legacy/big.go"), 510)
	out.Reset()
	checkError(t, run([]string{"--root", dir}, &out), "1 violation(s)")
	if !strings.Contains(out.String(), "lower ratchet cap to 510") {
		t.Fatalf("expected tighten reminder, got %q", out.String())
	}
	writeLines(t, filepath.Join(dir, "cmd/legacy/big.go"), 520)

	// Grow tests/ Go harness past ratchet cap -> fails.
	writeLines(t, filepath.Join(dir, "tests/conformance/harness.go"), 541)
	out.Reset()
	checkError(t, run([]string{"--root", dir}, &out), "1 violation(s)")
	if !strings.Contains(out.String(), "tests/conformance/harness.go: 541 lines exceeds ratchet cap of 540") {
		t.Fatalf("expected tests/ Go ratchet failure, got %q", out.String())
	}
	writeLines(t, filepath.Join(dir, "tests/conformance/harness.go"), 540)

	// Grow nested shell script past default budget -> fails.
	writeLines(t, filepath.Join(dir, ".agents/skills/demo/scripts/check.sh"), 501)
	out.Reset()
	checkError(t, run([]string{"--root", dir}, &out), "1 violation(s)")
	if !strings.Contains(out.String(), ".agents/skills/demo/scripts/check.sh: 501 lines exceeds default budget of 500") {
		t.Fatalf("expected nested shell script budget failure, got %q", out.String())
	}
	writeLines(t, filepath.Join(dir, ".agents/skills/demo/scripts/check.sh"), 25)

	// Shrink ratcheted shell script into default budget -> fails with removal reminder.
	writeLines(t, filepath.Join(dir, "scripts/legacy.sh"), 480)
	out.Reset()
	checkError(t, run([]string{"--root", dir}, &out), "1 violation(s)")
	if !strings.Contains(out.String(), "scripts/legacy.sh: 480 lines is now within default budget 500 (ratchet cap 530); remove entry from baseline") {
		t.Fatalf("expected shell script ratchet removal reminder, got %q", out.String())
	}
	writeLines(t, filepath.Join(dir, "scripts/legacy.sh"), 530)

	// Invalid flags and missing/corrupt baseline.
	checkError(t, run([]string{"--unknown"}, io.Discard), "flag provided")
	checkError(t, run([]string{"--max-lines=0"}, io.Discard), "--max-lines > 0")
	checkError(t, run([]string{"--root", dir, "--baseline", "missing.json"}, io.Discard), "read baseline")

	badJSON := filepath.Join(dir, "bad.json")
	if err := os.WriteFile(badJSON, []byte("{bad"), 0o600); err != nil {
		t.Fatal(err)
	}
	checkError(t, run([]string{"--root", dir, "--baseline", badJSON}, io.Discard), "parse baseline")
}

func runGit(t *testing.T, dir string, args ...string) {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
	}
}

func writeLines(t *testing.T, path string, lines int) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	var b strings.Builder
	b.WriteString("package fixture\n")
	for i := 1; i < lines; i++ {
		b.WriteString("// line\n")
	}
	if err := os.WriteFile(path, []byte(b.String()), 0o600); err != nil {
		t.Fatal(err)
	}
}

func checkError(t *testing.T, err error, expected string) {
	t.Helper()
	if expected == "" {
		if err != nil {
			t.Fatal(err)
		}
	} else if err == nil || !strings.Contains(err.Error(), expected) {
		t.Fatalf("error = %v; want %q", err, expected)
	}
}
