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
		{"internal/redisstore/lua/control_job_admission_create.lua", true},
		{"internal/redisstore/lua/lib/concurrency_identity.lua", true},
		{"internal/authstore/lua/auth_revocation_revoke_jti.lua", true},
		{"packages/orchestra-sdk/src/index.ts", true},
		{"packages/orchestra-sdk/src/dpop.ts", true},
		{"packages/orchestra-sdk/src/generated_ids.ts", true},
		{"packages/orchestra-sdk/src/generated-client.ts", true},
		{"packages/orchestra-sdk/src/generated.ts", false},
		{"packages/orchestra-sdk/src/generated-control.ts", false},
		{"packages/orchestra-sdk/src/generated-node.ts", false},
		{"packages/orchestra-sdk/src/generated-telemetry.ts", false},
		{"packages/orchestra-sdk/src/generated-types.ts", false},
		{"packages/orchestra-sdk/src/generated/client.ts", false},
		{"packages/orchestra-sdk/src/schema.gen.ts", false},
		{"packages/orchestra-sdk/src/schema_gen.ts", false},
		{"packages/orchestra-sdk/tests/orchestra-sdk.test.mjs", false},
		{"web/mobile/src/App.svelte", true},
		{"web/mobile/src/lib/store.svelte.ts", true},
		{"web/mobile/src/app.css", true},
		{"web/mobile/public/sw.js", true},
		{"web/mobile/vite.config.ts", true},
		{"web/mobile/svelte.config.js", true},
		{"web/mobile/tests/pwa-contract.test.mjs", false},
		{"internal/mobileui/dist/assets/index.js", false},
		{"other/src/index.ts", false},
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
		{"packages/orchestra-sdk/tests/orchestra-sdk.test.mjs", true},
		{"packages/orchestra-sdk/src/index.ts", false},
		{"web/mobile/tests/pwa-contract.test.mjs", true},
		{"web/mobile/src/App.svelte", false},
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
			counts:   map[string]int{"internal/a/a.go": 500, "cmd/b/b.go": 120, "scripts/ok.sh": 45, "internal/redisstore/lua/ok.lua": 80, "packages/orchestra-sdk/src/index.ts": 480, "web/mobile/src/App.svelte": 90, "web/mobile/src/app.css": 120, "web/mobile/public/sw.js": 60},
			baseline: map[string]int{},
			wantOut:  "OK: 8 tracked files (2 Go, 1 shell, 1 Lua, 1 TS, 1 Svelte, 1 CSS, 1 JS) within 500-line budget (0 ratcheted)",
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
			wantOut:  "OK: 1 tracked files (1 Go, 0 shell, 0 Lua, 0 TS, 0 Svelte, 0 CSS, 0 JS) within 500-line budget (1 ratcheted)",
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
			err := validateAll(&buf, tc.counts, astScanResult{}, nil, baselineFile{Files: tc.baseline}, 500)
			checkError(t, err, tc.wantErr)
			if tc.wantOut != "" && !strings.Contains(buf.String(), tc.wantOut) {
				t.Fatalf("output = %q; want substring %q", buf.String(), tc.wantOut)
			}
		})
	}

	checkError(t, validateAll(failingWriter{}, map[string]int{"internal/a/a.go": 10}, astScanResult{}, nil, baselineFile{}, 500), "write failed")
	checkError(t, validateAll(failingWriter{}, map[string]int{"internal/a/a.go": 501}, astScanResult{}, nil, baselineFile{}, 500), "write failed")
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
	writeLines(t, filepath.Join(dir, "internal/redisstore/lua/admit.lua"), 120)
	writeLines(t, filepath.Join(dir, "packages/orchestra-sdk/src/index.ts"), 200)
	writeLines(t, filepath.Join(dir, "packages/orchestra-sdk/src/generated-control.ts"), 900)
	writeLines(t, filepath.Join(dir, "packages/orchestra-sdk/src/generated/client.ts"), 900)
	writeLines(t, filepath.Join(dir, "packages/orchestra-sdk/tests/sdk.test.mjs"), 150)
	writeLines(t, filepath.Join(dir, "web/mobile/src/App.svelte"), 85)
	writeLines(t, filepath.Join(dir, "web/mobile/src/app.css"), 110)
	writeLines(t, filepath.Join(dir, "web/mobile/public/sw.js"), 60)
	writeLines(t, filepath.Join(dir, "web/mobile/vite.config.ts"), 20)
	writeLines(t, filepath.Join(dir, "web/mobile/svelte.config.js"), 6)
	writeLines(t, filepath.Join(dir, "web/mobile/tests/pwa-contract.test.mjs"), 65)
	writeLines(t, filepath.Join(dir, "internal/mobileui/dist/assets/index.js"), 2000)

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
	if !strings.Contains(out.String(), "OK: 12 tracked files (3 Go, 2 shell, 1 Lua, 2 TS, 1 Svelte, 1 CSS, 2 JS) within 500-line budget (3 ratcheted)") {
		t.Fatalf("unexpected output: %q", out.String())
	}
	if !strings.Contains(out.String(), "OK: 4 tracked test files within 800-line budget (1 ratcheted)") {
		t.Fatalf("unexpected test output: %q", out.String())
	}

	// Grow Lua script past 500-line default budget -> fails.
	writeLines(t, filepath.Join(dir, "internal/redisstore/lua/admit.lua"), 501)
	out.Reset()
	checkError(t, run([]string{"--root", dir}, &out), "1 violation(s)")
	if !strings.Contains(out.String(), "internal/redisstore/lua/admit.lua: 501 lines exceeds default budget of 500") {
		t.Fatalf("expected Lua budget failure, got %q", out.String())
	}
	writeLines(t, filepath.Join(dir, "internal/redisstore/lua/admit.lua"), 120)

	// Grow hand-written SDK TS file past 500-line default budget -> fails.
	writeLines(t, filepath.Join(dir, "packages/orchestra-sdk/src/index.ts"), 501)
	out.Reset()
	checkError(t, run([]string{"--root", dir}, &out), "1 violation(s)")
	if !strings.Contains(out.String(), "packages/orchestra-sdk/src/index.ts: 501 lines exceeds default budget of 500") {
		t.Fatalf("expected TS SDK budget failure, got %q", out.String())
	}
	writeLines(t, filepath.Join(dir, "packages/orchestra-sdk/src/index.ts"), 200)

	// Grow SDK mjs test file past 800-line default budget -> fails.
	writeLines(t, filepath.Join(dir, "packages/orchestra-sdk/tests/sdk.test.mjs"), 801)
	out.Reset()
	checkError(t, run([]string{"--root", dir}, &out), "1 violation(s)")
	if !strings.Contains(out.String(), "packages/orchestra-sdk/tests/sdk.test.mjs: 801 lines exceeds default budget of 800") {
		t.Fatalf("expected SDK test budget failure, got %q", out.String())
	}
	writeLines(t, filepath.Join(dir, "packages/orchestra-sdk/tests/sdk.test.mjs"), 150)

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

func TestValidateASTBudgets(t *testing.T) {
	base := baselineFile{
		DefaultMaxLines: 500,
		MaxFuncLines:    100,
		MaxStructFields: 25,
		MaxStructSync:   2,
		MaxTypeMethods:  30,
		Files:           map[string]int{},
		Functions:       map[string]int{},
		Structs:         map[string]structBudget{},
	}

	t.Run("func exceeds max_func_lines", func(t *testing.T) {
		scanned := astScanResult{
			Funcs: []funcMetric{{Key: "internal/a/a.go:Big", File: "internal/a/a.go", StartLine: 10, EndLine: 110, Lines: 101}},
		}
		v := validateASTBudgets(scanned, base)
		if len(v) != 1 || !strings.Contains(v[0], "func-lines internal/a/a.go:Big") {
			t.Fatalf("got violations %v", v)
		}
	})

	t.Run("func loose ratchet and stale entry", func(t *testing.T) {
		b := base
		b.Functions = map[string]int{
			"internal/a/a.go:Shrunk":   120,
			"internal/a/a.go:Fixed":    115,
			"internal/a/a.go:Deleted":  130,
			"internal/a/a.go:TooSmall": 100,
		}
		scanned := astScanResult{
			Funcs: []funcMetric{
				{Key: "internal/a/a.go:Shrunk", File: "internal/a/a.go", StartLine: 1, EndLine: 110, Lines: 110},
				{Key: "internal/a/a.go:Fixed", File: "internal/a/a.go", StartLine: 1, EndLine: 90, Lines: 90},
				{Key: "internal/a/a.go:TooSmall", File: "internal/a/a.go", StartLine: 1, EndLine: 100, Lines: 100},
			},
		}
		v := validateASTBudgets(scanned, b)
		joined := strings.Join(v, "\n")
		for _, want := range []string{
			"lower ratchet cap to 110",
			"now within default budget 100",
			"at or below default budget 100",
			"stale-func-baseline internal/a/a.go:Deleted",
		} {
			if !strings.Contains(joined, want) {
				t.Fatalf("missing %q in violations:\n%s", want, joined)
			}
		}
	})

	t.Run("struct fields sync and methods violations", func(t *testing.T) {
		scanned := astScanResult{
			Structs: []structMetric{
				{Key: "internal/a:BigFields", File: "internal/a/a.go", Line: 5, Fields: 26, IsStruct: true},
				{Key: "internal/a:ManyLocks", File: "internal/a/a.go", Line: 40, Fields: 4, SyncPrimitives: 3, IsStruct: true},
				{Key: "internal/a:GodSvc", File: "internal/a/a.go", Line: 50, Fields: 3, Methods: 31, IsStruct: true},
			},
		}
		v := validateASTBudgets(scanned, base)
		joined := strings.Join(v, "\n")
		for _, want := range []string{
			"struct-fields internal/a:BigFields",
			"struct-sync internal/a:ManyLocks",
			"type-methods internal/a:GodSvc",
		} {
			if !strings.Contains(joined, want) {
				t.Fatalf("missing %q in violations:\n%s", want, joined)
			}
		}
	})

	t.Run("struct baseline exemptions are forbidden", func(t *testing.T) {
		b := base
		b.Structs = map[string]structBudget{
			"internal/a:Exempt":  {Fields: 28, SyncPrimitives: 0, Methods: 0},
			"internal/a:Cleaned": {Fields: 28, SyncPrimitives: 0, Methods: 0},
			"internal/a:Stale":   {Fields: 30, SyncPrimitives: 0, Methods: 0},
		}
		scanned := astScanResult{
			Structs: []structMetric{
				{Key: "internal/a:Exempt", File: "internal/a/a.go", Line: 5, Fields: 28, IsStruct: true},
				{Key: "internal/a:Cleaned", File: "internal/a/a.go", Line: 80, Fields: 10, IsStruct: true},
			},
		}
		v := validateASTBudgets(scanned, b)
		joined := strings.Join(v, "\n")
		for _, want := range []string{
			"struct-fields internal/a:Exempt",
			"forbidden-struct-baseline internal/a:Exempt",
			"forbidden-struct-baseline internal/a:Cleaned",
			"stale-struct-baseline internal/a:Stale",
		} {
			if !strings.Contains(joined, want) {
				t.Fatalf("missing %q in violations:\n%s", want, joined)
			}
		}
	})
}

func TestScanGoASTEndToEnd(t *testing.T) {
	dir := t.TempDir()
	runGit(t, dir, "init")

	src := `package sample

import (
	"sync"
	"sync/atomic"
)

type Overloaded struct {
	mu1 sync.Mutex
	mu2 sync.RWMutex
	cnt atomic.Uint64
}

func (o *Overloaded) M() {}
`
	p := filepath.Join(dir, "internal/sample/sample.go")
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(src), 0o600); err != nil {
		t.Fatal(err)
	}
	baselinePath := filepath.Join(dir, "tools/check-file-budgets/baseline.json")
	if err := os.MkdirAll(filepath.Dir(baselinePath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(baselinePath, []byte(`{"default_max_lines":500,"max_func_lines":100,"max_struct_fields":25,"max_struct_sync":2,"max_type_methods":30,"files":{},"functions":{},"structs":{}}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	testBaselinePath := filepath.Join(dir, "tools/check-file-budgets/test-baseline.json")
	if err := os.WriteFile(testBaselinePath, []byte(`{"default_max_lines":800,"files":{}}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGit(t, dir, "add", ".")

	var out bytes.Buffer
	checkError(t, run([]string{"--root", dir}, &out), "1 violation(s)")
	if !strings.Contains(out.String(), "struct-sync internal/sample:Overloaded") {
		t.Fatalf("expected struct-sync violation, got %q", out.String())
	}
}

func TestScanGoASTDuplicateBuildTaggedStructPreservesMax(t *testing.T) {
	dir := t.TempDir()

	// File scanned first (alphabetically) has 26 fields and 3 sync primitives.
	linuxSrc := `//go:build linux

package platform

import (
	"sync"
	"sync/atomic"
)

type Handle struct {
	mu1 sync.Mutex
	mu2 sync.RWMutex
	cnt atomic.Uint64
	f01, f02, f03, f04, f05 int
	f06, f07, f08, f09, f10 int
	f11, f12, f13, f14, f15 int
	f16, f17, f18, f19, f20 int
	f21, f22, f23 int
}
`
	// File scanned second (alphabetically) declares the same struct with 1 field and 0 sync primitives.
	otherSrc := `//go:build !linux

package platform

type Handle struct {
	stub int
}
`
	linuxRel := "internal/platform/handle_linux.go"
	otherRel := "internal/platform/handle_other.go"
	for rel, content := range map[string]string{linuxRel: linuxSrc, otherRel: otherSrc} {
		full := filepath.Join(dir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	scanned, err := scanGoAST(dir, []string{linuxRel, otherRel})
	if err != nil {
		t.Fatalf("scanGoAST: %v", err)
	}
	if len(scanned.Structs) != 1 {
		t.Fatalf("len(Structs) = %d, want 1", len(scanned.Structs))
	}
	got := scanned.Structs[0]
	if got.Fields != 26 || got.SyncPrimitives != 3 || got.File != linuxRel || got.Line != 10 {
		t.Fatalf("got struct metric %+v; want Fields=26 SyncPrimitives=3 File=%q Line=10", got, linuxRel)
	}

	v := validateASTBudgets(scanned, baselineFile{
		DefaultMaxLines: 500,
		MaxFuncLines:    100,
		MaxStructFields: 25,
		MaxStructSync:   2,
		MaxTypeMethods:  30,
	})
	joined := strings.Join(v, "\n")
	for _, want := range []string{
		"struct-fields internal/platform:Handle (internal/platform/handle_linux.go:10): 26 fields",
		"struct-sync internal/platform:Handle (internal/platform/handle_linux.go:10): 3 sync primitives",
	} {
		if !strings.Contains(joined, want) {
			t.Fatalf("missing %q in violations:\n%s", want, joined)
		}
	}
}

func TestScanGoASTDuplicateBuildTaggedStructDivergentMaxima(t *testing.T) {
	dir := t.TempDir()

	// First build-tagged definition has 26 fields and 0 sync primitives.
	fieldsSrc := `//go:build linux

package platform

type Divergent struct {
	f01, f02, f03, f04, f05 int
	f06, f07, f08, f09, f10 int
	f11, f12, f13, f14, f15 int
	f16, f17, f18, f19, f20 int
	f21, f22, f23, f24, f25 int
	f26 int
}
`
	// Second build-tagged definition has 3 fields and 3 sync primitives.
	syncSrc := `//go:build !linux

package platform

import (
	"sync"
	"sync/atomic"
)

type Divergent struct {
	mu1 sync.Mutex
	mu2 sync.RWMutex
	cnt atomic.Uint64
}
`
	fieldsRel := "internal/platform/divergent_fields.go"
	syncRel := "internal/platform/divergent_sync.go"
	for rel, content := range map[string]string{fieldsRel: fieldsSrc, syncRel: syncSrc} {
		full := filepath.Join(dir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	for _, order := range [][]string{{fieldsRel, syncRel}, {syncRel, fieldsRel}} {
		scanned, err := scanGoAST(dir, order)
		if err != nil {
			t.Fatalf("scanGoAST(%v): %v", order, err)
		}
		if len(scanned.Structs) != 1 {
			t.Fatalf("len(Structs) = %d, want 1", len(scanned.Structs))
		}
		got := scanned.Structs[0]
		if got.Fields != 26 || got.File != fieldsRel || got.Line != 5 {
			t.Fatalf("order %v: got fields metric %+v; want Fields=26 File=%q Line=5", order, got, fieldsRel)
		}
		if got.SyncPrimitives != 3 || got.SyncFile != syncRel || got.SyncLine != 10 {
			t.Fatalf("order %v: got sync metric %+v; want SyncPrimitives=3 SyncFile=%q SyncLine=10", order, got, syncRel)
		}

		v := validateASTBudgets(scanned, baselineFile{
			DefaultMaxLines: 500,
			MaxFuncLines:    100,
			MaxStructFields: 25,
			MaxStructSync:   2,
			MaxTypeMethods:  30,
		})
		joined := strings.Join(v, "\n")
		for _, want := range []string{
			"struct-fields internal/platform:Divergent (internal/platform/divergent_fields.go:5): 26 fields",
			"struct-sync internal/platform:Divergent (internal/platform/divergent_sync.go:10): 3 sync primitives",
		} {
			if !strings.Contains(joined, want) {
				t.Fatalf("order %v: missing %q in violations:\n%s", order, want, joined)
			}
		}
	}
}
