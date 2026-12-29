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
			err := validateAll(&buf, tc.counts, astScanResult{}, baselineFile{Files: tc.baseline}, 500)
			checkError(t, err, tc.wantErr)
			if tc.wantOut != "" && !strings.Contains(buf.String(), tc.wantOut) {
				t.Fatalf("output = %q; want substring %q", buf.String(), tc.wantOut)
			}
		})
	}

	checkError(t, validateAll(failingWriter{}, map[string]int{"internal/a/a.go": 10}, astScanResult{}, baselineFile{}, 500), "write failed")
	checkError(t, validateAll(failingWriter{}, map[string]int{"internal/a/a.go": 501}, astScanResult{}, baselineFile{}, 500), "write failed")
}

func TestRunEndToEnd(t *testing.T) {
	dir := t.TempDir()
	runGit(t, dir, "init")

	writeLines(t, filepath.Join(dir, "internal/ok/small.go"), 10)
	writeLines(t, filepath.Join(dir, "internal/ok/small_test.go"), 600)
	writeLines(t, filepath.Join(dir, "internal/ok/server.gen.go"), 600)
	writeLines(t, filepath.Join(dir, "internal/ok/types_gen.go"), 600)
	writeLines(t, filepath.Join(dir, "cmd/legacy/big.go"), 520)
	writeLines(t, filepath.Join(dir, "tests/conformance/harness.go"), 540)
	writeLines(t, filepath.Join(dir, "tests/conformance/harness_test.go"), 600)
	writeLines(t, filepath.Join(dir, "scripts/legacy.sh"), 530)
	writeLines(t, filepath.Join(dir, ".agents/skills/demo/scripts/check.sh"), 25)

	baselinePath := filepath.Join(dir, "tools/check-file-budgets/baseline.json")
	if err := os.MkdirAll(filepath.Dir(baselinePath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(baselinePath, []byte(`{"default_max_lines":500,"files":{"cmd/legacy/big.go":520,"scripts/legacy.sh":530,"tests/conformance/harness.go":540}}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	runGit(t, dir, "add", ".")

	var out bytes.Buffer
	checkError(t, run([]string{"--root", dir}, &out), "")
	if !strings.Contains(out.String(), "OK: 5 tracked files (3 Go, 2 shell) within 500-line budget (3 ratcheted)") {
		t.Fatalf("unexpected output: %q", out.String())
	}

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

func TestValidateASTFuncBudgets(t *testing.T) {
	for _, tc := range []struct {
		name     string
		funcs    []funcMetric
		baseline map[string]int
		wantSub  string
	}{
		{
			name:     "within default budget",
			funcs:    []funcMetric{{Key: "internal/a/a.go:ok", File: "internal/a/a.go", StartLine: 1, EndLine: 100, Lines: 100}},
			baseline: map[string]int{},
		},
		{
			name:     "unratcheted function exceeds max_func_lines",
			funcs:    []funcMetric{{Key: "internal/a/a.go:big", File: "internal/a/a.go", StartLine: 10, EndLine: 110, Lines: 101}},
			baseline: map[string]int{},
			wantSub:  "exceeds budget of 100 lines",
		},
		{
			name:     "ratcheted function matches cap",
			funcs:    []funcMetric{{Key: "internal/a/a.go:legacy", File: "internal/a/a.go", StartLine: 1, EndLine: 120, Lines: 120}},
			baseline: map[string]int{"internal/a/a.go:legacy": 120},
		},
		{
			name:     "ratcheted function grows past cap",
			funcs:    []funcMetric{{Key: "internal/a/a.go:legacy", File: "internal/a/a.go", StartLine: 1, EndLine: 121, Lines: 121}},
			baseline: map[string]int{"internal/a/a.go:legacy": 120},
			wantSub:  "exceeds ratchet cap of 120 lines",
		},
		{
			name:     "loose function ratchet requires lowering",
			funcs:    []funcMetric{{Key: "internal/a/a.go:legacy", File: "internal/a/a.go", StartLine: 1, EndLine: 110, Lines: 110}},
			baseline: map[string]int{"internal/a/a.go:legacy": 120},
			wantSub:  "lower ratchet cap to 110",
		},
		{
			name:     "loose function ratchet within default requires removal",
			funcs:    []funcMetric{{Key: "internal/a/a.go:legacy", File: "internal/a/a.go", StartLine: 1, EndLine: 95, Lines: 95}},
			baseline: map[string]int{"internal/a/a.go:legacy": 120},
			wantSub:  "now within default budget 100",
		},
		{
			name:     "function ratchet cap at default budget rejected",
			funcs:    []funcMetric{{Key: "internal/a/a.go:legacy", File: "internal/a/a.go", StartLine: 1, EndLine: 100, Lines: 100}},
			baseline: map[string]int{"internal/a/a.go:legacy": 100},
			wantSub:  "at or below default budget 100",
		},
		{
			name:     "stale function ratchet rejected",
			funcs:    nil,
			baseline: map[string]int{"internal/a/a.go:deleted": 120},
			wantSub:  "stale ratchet entry",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := baselineFile{MaxFuncLines: 100, Functions: tc.baseline}
			got := validateASTBudgets(astScanResult{Funcs: tc.funcs}, cfg)
			if tc.wantSub == "" {
				if len(got) != 0 {
					t.Fatalf("unexpected violations: %v", got)
				}
				return
			}
			if len(got) == 0 || !strings.Contains(strings.Join(got, "\n"), tc.wantSub) {
				t.Fatalf("violations = %v; want substring %q", got, tc.wantSub)
			}
		})
	}
}

func TestValidateASTStructBudgets(t *testing.T) {
	for _, tc := range []struct {
		name     string
		structs  []structMetric
		baseline map[string]structBudget
		wantSub  string
	}{
		{
			name:     "within default budgets",
			structs:  []structMetric{{Key: "internal/a:OK", File: "internal/a/a.go", Line: 5, Fields: 25, SyncPrimitives: 2, Methods: 30, IsStruct: true}},
			baseline: map[string]structBudget{},
		},
		{
			name:     "exceeds max_struct_fields",
			structs:  []structMetric{{Key: "internal/a:Wide", File: "internal/a/a.go", Line: 5, Fields: 26, IsStruct: true}},
			baseline: map[string]structBudget{},
			wantSub:  "26 fields exceeds budget of 25",
		},
		{
			name:     "exceeds max_struct_sync",
			structs:  []structMetric{{Key: "internal/a:Locky", File: "internal/a/a.go", Line: 5, Fields: 4, SyncPrimitives: 3, IsStruct: true}},
			baseline: map[string]structBudget{},
			wantSub:  "3 sync primitives exceeds budget of 2",
		},
		{
			name:     "exceeds max_type_methods",
			structs:  []structMetric{{Key: "internal/a:God", File: "internal/a/a.go", Line: 5, Fields: 2, Methods: 31, IsStruct: true}},
			baseline: map[string]structBudget{},
			wantSub:  "31 receiver methods exceeds budget of 30",
		},
		{
			name:     "ratcheted struct matches exact counts",
			structs:  []structMetric{{Key: "internal/a:Legacy", File: "internal/a/a.go", Line: 5, Fields: 28, SyncPrimitives: 1, Methods: 10, IsStruct: true}},
			baseline: map[string]structBudget{"internal/a:Legacy": {Fields: 28, SyncPrimitives: 1, Methods: 10}},
		},
		{
			name:     "ratcheted struct grows past ceiling",
			structs:  []structMetric{{Key: "internal/a:Legacy", File: "internal/a/a.go", Line: 5, Fields: 29, SyncPrimitives: 1, Methods: 10, IsStruct: true}},
			baseline: map[string]structBudget{"internal/a:Legacy": {Fields: 28, SyncPrimitives: 1, Methods: 10}},
			wantSub:  "29 fields exceeds budget of 28",
		},
		{
			name:     "loose struct ratchet requires lowering",
			structs:  []structMetric{{Key: "internal/a:Legacy", File: "internal/a/a.go", Line: 5, Fields: 27, SyncPrimitives: 1, Methods: 10, IsStruct: true}},
			baseline: map[string]structBudget{"internal/a:Legacy": {Fields: 28, SyncPrimitives: 1, Methods: 10}},
			wantSub:  "lower ratchet cap in baseline",
		},
		{
			name:     "loose struct ratchet within defaults requires removal",
			structs:  []structMetric{{Key: "internal/a:Legacy", File: "internal/a/a.go", Line: 5, Fields: 20, SyncPrimitives: 1, Methods: 10, IsStruct: true}},
			baseline: map[string]structBudget{"internal/a:Legacy": {Fields: 28, SyncPrimitives: 1, Methods: 10}},
			wantSub:  "within default budgets (25/2/30); remove entry from baseline",
		},
		{
			name:     "stale struct ratchet rejected",
			structs:  nil,
			baseline: map[string]structBudget{"internal/a:Deleted": {Fields: 28, SyncPrimitives: 0, Methods: 0}},
			wantSub:  "stale ratchet entry",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := baselineFile{
				MaxFuncLines:    100,
				MaxStructFields: 25,
				MaxStructSync:   2,
				MaxTypeMethods:  30,
				Structs:         tc.baseline,
			}
			got := validateASTBudgets(astScanResult{Structs: tc.structs}, cfg)
			if tc.wantSub == "" {
				if len(got) != 0 {
					t.Fatalf("unexpected violations: %v", got)
				}
				return
			}
			if len(got) == 0 || !strings.Contains(strings.Join(got, "\n"), tc.wantSub) {
				t.Fatalf("violations = %v; want substring %q", got, tc.wantSub)
			}
		})
	}
}

func TestRunASTBudgetsEndToEnd(t *testing.T) {
	dir := t.TempDir()
	runGit(t, dir, "init")

	var src strings.Builder
	src.WriteString("package demo\n\nimport (\n\t\"sync\"\n\t\"sync/atomic\"\n\t\"golang.org/x/sync/singleflight\"\n)\n\n")
	src.WriteString("type Overloaded struct {\n")
	src.WriteString("\tmu sync.Mutex\n")
	src.WriteString("\tflag atomic.Bool\n")
	src.WriteString("\tdone chan struct{}\n")
	src.WriteString("\tsf singleflight.Group\n")
	src.WriteString("}\n\n")
	src.WriteString("func (o *Overloaded) LongMethod() {\n")
	for i := 0; i < 101; i++ {
		src.WriteString("\t_ = 1\n")
	}
	src.WriteString("}\n")
	if err := os.MkdirAll(filepath.Join(dir, "internal/demo"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "internal/demo/demo.go"), []byte(src.String()), 0o600); err != nil {
		t.Fatal(err)
	}
	// Generated file with header should be skipped by AST scanner.
	genSrc := "// Code generated by tool. DO NOT EDIT.\npackage demo\ntype Gen struct {\n\ta, b, c, d, e, f, g, h, i, j, k, l, m, n, o, p, q, r, s, t, u, v, w, x, y, z int\n}\n"
	if err := os.WriteFile(filepath.Join(dir, "internal/demo/generated.go"), []byte(genSrc), 0o600); err != nil {
		t.Fatal(err)
	}

	baselinePath := filepath.Join(dir, "tools/check-file-budgets/baseline.json")
	if err := os.MkdirAll(filepath.Dir(baselinePath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(baselinePath, []byte(`{"default_max_lines":500,"max_func_lines":100,"max_struct_fields":25,"max_struct_sync":2,"max_type_methods":30,"files":{},"functions":{},"structs":{}}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGit(t, dir, "add", ".")

	var out bytes.Buffer
	checkError(t, run([]string{"--root", dir}, &out), "2 violation(s)")
	if !strings.Contains(out.String(), "internal/demo/demo.go:(*Overloaded).LongMethod") {
		t.Fatalf("expected long function violation, got %q", out.String())
	}
	if !strings.Contains(out.String(), "4 sync primitives exceeds budget of 2") {
		t.Fatalf("expected sync primitive violation, got %q", out.String())
	}
	if strings.Contains(out.String(), "internal/demo:Gen") {
		t.Fatalf("generated file should be skipped, got %q", out.String())
	}
}
