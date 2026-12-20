package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeLines(t *testing.T, path string, n int) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	var b strings.Builder
	b.WriteString("package sample\n")
	for i := 1; i < n; i++ {
		b.WriteString("// line\n")
	}
	if err := os.WriteFile(path, []byte(b.String()), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestCheckFileSizesPassAndExclusions(t *testing.T) {
	root := t.TempDir()
	writeLines(t, filepath.Join(root, "cmd", "app", "main.go"), 100)
	writeLines(t, filepath.Join(root, "internal", "pkg", "legacy.go"), 600)
	writeLines(t, filepath.Join(root, "internal", "pkg", "legacy_test.go"), 1200)
	writeLines(t, filepath.Join(root, "internal", "httpapi", "server.gen.go"), 2000)
	writeLines(t, filepath.Join(root, "tools", "tests", "helper.go"), 900)

	var out bytes.Buffer
	if err := run([]string{"--root", root, "--update"}, &out); err != nil {
		t.Fatalf("update failed: %v", err)
	}
	if !strings.Contains(out.String(), "UPDATED:") {
		t.Fatalf("expected UPDATED output, got %q", out.String())
	}

	out.Reset()
	if err := run([]string{"--root", root}, &out); err != nil {
		t.Fatalf("check failed: %v\n%s", err, out.String())
	}
	if !strings.Contains(out.String(), "2 Go production files within 500-line budget (1 ratcheted)") {
		t.Fatalf("unexpected output: %q", out.String())
	}
}

func TestCheckFileSizesRejectsGrowthAndNewOversized(t *testing.T) {
	root := t.TempDir()
	writeLines(t, filepath.Join(root, "internal", "pkg", "legacy.go"), 600)

	var out bytes.Buffer
	if err := run([]string{"--root", root, "--update"}, &out); err != nil {
		t.Fatalf("update failed: %v", err)
	}

	// Grow baselined file by 1 line and add a new oversized file.
	writeLines(t, filepath.Join(root, "internal", "pkg", "legacy.go"), 601)
	writeLines(t, filepath.Join(root, "cmd", "app", "newbig.go"), 501)

	out.Reset()
	err := run([]string{"--root", root}, &out)
	if err == nil {
		t.Fatalf("expected failure, got nil (out=%q)", out.String())
	}
	if !strings.Contains(out.String(), "legacy.go grew from 600 to 601 lines") {
		t.Errorf("expected ratchet growth failure, got %q", out.String())
	}
	if !strings.Contains(out.String(), "newbig.go has 501 lines, exceeding the 500-line budget") {
		t.Errorf("expected new oversized file failure, got %q", out.String())
	}
}

func TestCheckFileSizesRejectsStaleAndSubBudgetBaselineEntries(t *testing.T) {
	root := t.TempDir()
	writeLines(t, filepath.Join(root, "internal", "pkg", "shrunk.go"), 450)
	baselinePath := filepath.Join(root, "baseline.json")
	baselineJSON := `{"max_lines": 500, "files": {"internal/pkg/shrunk.go": 550, "internal/pkg/deleted.go": 600, "internal/pkg/invalid.go": 400}}`
	if err := os.WriteFile(baselinePath, []byte(baselineJSON), 0o644); err != nil {
		t.Fatal(err)
	}

	var out bytes.Buffer
	err := run([]string{"--root", root, "--baseline", baselinePath}, &out)
	if err == nil {
		t.Fatalf("expected failure for stale/sub-budget baseline entries")
	}
	for _, want := range []string{
		"shrunk.go is now 450 lines (<= 500); remove it from baseline",
		"deleted.go no longer exists; remove it from baseline",
		"invalid.go has limit 400 <= 500; remove it from baseline",
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("missing %q in output:\n%s", want, out.String())
		}
	}
}

func TestCheckFileSizesValidationEdgeCases(t *testing.T) {
	root := t.TempDir()
	noTrailingNewline := filepath.Join(root, "tools", "mini", "main.go")
	if err := os.MkdirAll(filepath.Dir(noTrailingNewline), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(noTrailingNewline, []byte("package main\nfunc main() {}"), 0o644); err != nil {
		t.Fatal(err)
	}
	n, err := countFileLines(noTrailingNewline)
	if err != nil || n != 2 {
		t.Fatalf("countFileLines = (%d, %v), want (2, nil)", n, err)
	}

	emptyFile := filepath.Join(root, "tools", "mini", "empty.go")
	if err := os.WriteFile(emptyFile, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	n, err = countFileLines(emptyFile)
	if err != nil || n != 0 {
		t.Fatalf("countFileLines(empty) = (%d, %v), want (0, nil)", n, err)
	}

	var out bytes.Buffer
	if err := run([]string{"--max-lines", "0"}, &out); err == nil {
		t.Errorf("expected error for --max-lines=0")
	}
	if err := run([]string{"--root", root, "extra"}, &out); err == nil {
		t.Errorf("expected error for positional argument")
	}
	if err := run([]string{"--root", root, "--baseline", filepath.Join(root, "missing.json")}, &out); err == nil {
		t.Errorf("expected error for missing baseline file")
	}

	baselinePath := filepath.Join(root, "mismatch.json")
	if err := os.WriteFile(baselinePath, []byte(`{"max_lines": 400, "files": {}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	if err := run([]string{"--root", root, "--baseline", baselinePath}, &out); err == nil || !strings.Contains(out.String(), "does not match") {
		t.Errorf("expected max_lines mismatch error, got err=%v out=%q", err, out.String())
	}
}

func TestRatchetRequiresCurrentLimit(t *testing.T) {
	counts := map[string]int{"cmd/app/main.go": 501}
	baseline := Baseline{Files: map[string]int{"cmd/app/main.go": 502}}
	got := strings.Join(validate(counts, baseline, 500), "\n")
	for _, want := range []string{"max_lines (0) does not match", "shrank to 501 lines"} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q in %q", want, got)
		}
	}
}

func TestScanSkipsSymlinks(t *testing.T) {
	root := t.TempDir()
	writeLines(t, filepath.Join(root, "cmd", "real.go"), 1)
	if err := os.Symlink("missing", filepath.Join(root, "cmd", "link.go")); err != nil {
		t.Skip(err)
	}
	counts, err := scanGoFiles(root)
	if err != nil || len(counts) != 1 || counts["cmd/real.go"] != 1 {
		t.Fatalf("scanGoFiles = %v, %v", counts, err)
	}
}
