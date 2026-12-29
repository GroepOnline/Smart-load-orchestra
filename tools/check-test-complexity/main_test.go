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

func TestIsCheckedTestFile(t *testing.T) {
	for _, tc := range []struct {
		path string
		want bool
	}{
		{"cmd/chef-bridge/direct_test.go", true},
		{"internal/domain/validate_test.go", true},
		{"tools/check-test-complexity/main_test.go", true},
		{"tests/architecture_test.go", true},
		{"tests/integration/node/local_evidence_e2e_test.go", true},
		{"./internal/redisstore/valkey_test.go", true},
		{"internal/httpapi/control/adapter_crud_gen_test.go", false},
		{"internal/httpapi/control/transport.gen_test.go", false},
		{"internal/domain/validate.go", false},
		{"scripts/helper_test.go", false},
		{"top_test.go", false},
		{"internal/domain/README.md", false},
	} {
		if got := isCheckedTestFile(tc.path); got != tc.want {
			t.Errorf("isCheckedTestFile(%q) = %v, want %v", tc.path, got, tc.want)
		}
	}
}

func TestScanTestFileComplexities(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "sample_test.go")
	src := `//go:build integration

package sample

type box[T any] struct{}

func (b *box[T]) Method(x int, ch chan int) int {
	if x > 0 && x < 10 || x == 42 {
		for i := 0; i < x; i++ {
			switch i {
			case 1:
				return 1
			case 2:
				return 2
			default:
			}
		}
	}
	for range []int{1, 2} {
		select {
		case <-ch:
		default:
		}
	}
	return 0
}

func Simple() {}
`
	if err := os.WriteFile(path, []byte(src), 0o600); err != nil {
		t.Fatal(err)
	}
	got := map[string]int{}
	if err := scanTestFileComplexities("internal/sample/sample_test.go", path, got); err != nil {
		t.Fatal(err)
	}
	// 1 base + 1 if + 2 (&&, ||) + 1 for + 2 cases (default ignored) + 1 range + 1 select comm (default ignored) = 9
	if want := 9; got["internal/sample/sample_test.go:(*box).Method"] != want {
		t.Fatalf("Method complexity = %d, want %d (all=%v)", got["internal/sample/sample_test.go:(*box).Method"], want, got)
	}
	if want := 1; got["internal/sample/sample_test.go:Simple"] != want {
		t.Fatalf("Simple complexity = %d, want %d", got["internal/sample/sample_test.go:Simple"], want)
	}
}

func TestValidate(t *testing.T) {
	for _, tc := range []struct {
		name         string
		complexities map[string]int
		baseline     map[string]int
		wantErr      string
		wantOut      string
	}{
		{
			name:         "all within default cap",
			complexities: map[string]int{"internal/a/a_test.go:TestA": 30, "internal/a/a_test.go:TestB": 5},
			baseline:     map[string]int{},
			wantOut:      "OK: 2 test functions within complexity cap 30 (0 ratcheted)",
		},
		{
			name:         "unratcheted function exceeds default cap",
			complexities: map[string]int{"internal/a/a_test.go:TestA": 31},
			baseline:     map[string]int{},
			wantErr:      "1 violation(s)",
			wantOut:      "complexity 31 exceeds default cap of 30",
		},
		{
			name:         "ratcheted function matches cap",
			complexities: map[string]int{"internal/a/a_test.go:TestLegacy": 45},
			baseline:     map[string]int{"internal/a/a_test.go:TestLegacy": 45},
			wantOut:      "OK: 1 test functions within complexity cap 30 (1 ratcheted)",
		},
		{
			name:         "ratcheted function grows past cap",
			complexities: map[string]int{"internal/a/a_test.go:TestLegacy": 46},
			baseline:     map[string]int{"internal/a/a_test.go:TestLegacy": 45},
			wantErr:      "1 violation(s)",
			wantOut:      "complexity 46 exceeds ratchet cap of 45",
		},
		{
			name:         "ratcheted function shrinks above default cap requires lowering",
			complexities: map[string]int{"internal/a/a_test.go:TestLegacy": 38},
			baseline:     map[string]int{"internal/a/a_test.go:TestLegacy": 45},
			wantErr:      "1 violation(s)",
			wantOut:      "lower ratchet cap to 38 in baseline",
		},
		{
			name:         "ratcheted function shrinks within default cap requires removal",
			complexities: map[string]int{"internal/a/a_test.go:TestLegacy": 25},
			baseline:     map[string]int{"internal/a/a_test.go:TestLegacy": 45},
			wantErr:      "1 violation(s)",
			wantOut:      "now within default cap 30 (ratchet cap 45); remove entry from baseline",
		},
		{
			name:         "baseline cap at or below default rejected",
			complexities: map[string]int{"internal/a/a_test.go:TestLegacy": 30},
			baseline:     map[string]int{"internal/a/a_test.go:TestLegacy": 30},
			wantErr:      "1 violation(s)",
			wantOut:      "at or below default cap 30; remove entry from baseline",
		},
		{
			name:         "stale baseline entry rejected",
			complexities: map[string]int{"internal/a/a_test.go:TestA": 5},
			baseline:     map[string]int{"internal/a/a_test.go:TestDeleted": 40},
			wantErr:      "1 violation(s)",
			wantOut:      "stale ratchet entry",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			err := validate(&buf, tc.complexities, tc.baseline, 30)
			checkError(t, err, tc.wantErr)
			if tc.wantOut != "" && !strings.Contains(buf.String(), tc.wantOut) {
				t.Fatalf("output = %q; want substring %q", buf.String(), tc.wantOut)
			}
		})
	}

	checkError(t, validate(failingWriter{}, map[string]int{"internal/a/a_test.go:TestA": 5}, map[string]int{}, 30), "write failed")
	checkError(t, validate(failingWriter{}, map[string]int{"internal/a/a_test.go:TestA": 31}, map[string]int{}, 30), "write failed")
}

func TestRunEndToEnd(t *testing.T) {
	dir := t.TempDir()
	runGit(t, dir, "init")

	writeTestFunc(t, filepath.Join(dir, "internal/ok/small_test.go"), "TestSmall", 5)
	writeTestFunc(t, filepath.Join(dir, "internal/ok/legacy_test.go"), "TestLegacy", 35)
	writeTestFunc(t, filepath.Join(dir, "internal/httpapi/control/transport_gen_test.go"), "TestGen", 50)

	baselinePath := filepath.Join(dir, "tools/check-test-complexity/baseline.json")
	if err := os.MkdirAll(filepath.Dir(baselinePath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(baselinePath, []byte(`{"default_max_complexity":30,"functions":{"internal/ok/legacy_test.go:TestLegacy":35}}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	runGit(t, dir, "add", ".")

	var out bytes.Buffer
	checkError(t, run([]string{"--root", dir}, &out), "")
	if !strings.Contains(out.String(), "OK: 2 test functions within complexity cap 30 (1 ratcheted)") {
		t.Fatalf("unexpected output: %q", out.String())
	}

	// New complex test function fails.
	writeTestFunc(t, filepath.Join(dir, "internal/ok/small_test.go"), "TestSmall", 31)
	out.Reset()
	checkError(t, run([]string{"--root", dir}, &out), "1 violation(s)")
	if !strings.Contains(out.String(), "complexity 31 exceeds default cap of 30") {
		t.Fatalf("unexpected output: %q", out.String())
	}
	writeTestFunc(t, filepath.Join(dir, "internal/ok/small_test.go"), "TestSmall", 5)

	// Shrinking ratcheted function requires lowering cap.
	writeTestFunc(t, filepath.Join(dir, "internal/ok/legacy_test.go"), "TestLegacy", 32)
	out.Reset()
	checkError(t, run([]string{"--root", dir}, &out), "1 violation(s)")
	if !strings.Contains(out.String(), "lower ratchet cap to 32") {
		t.Fatalf("unexpected output: %q", out.String())
	}
	writeTestFunc(t, filepath.Join(dir, "internal/ok/legacy_test.go"), "TestLegacy", 35)

	// Invalid flags & bad baseline.
	checkError(t, run([]string{"--unknown"}, io.Discard), "flag provided")
	checkError(t, run([]string{"--max-complexity=0"}, io.Discard), "--max-complexity > 0")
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

func writeTestFunc(t *testing.T, path, name string, complexity int) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	var b strings.Builder
	b.WriteString("package fixture\n\nfunc " + name + "(x int) int {\n")
	for i := 1; i < complexity; i++ {
		b.WriteString("\tif x == 0 { return 1 }\n")
	}
	b.WriteString("\treturn 0\n}\n")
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
