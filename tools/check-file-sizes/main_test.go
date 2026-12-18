package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeLines(t *testing.T, root, rel string, count int) {
	t.Helper()
	full := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	for range count {
		buf.WriteString("// line\n")
	}
	if err := os.WriteFile(full, buf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestCheckFileSizes(t *testing.T) {
	root := t.TempDir()
	writeLines(t, root, "cmd/app/main.go", 10)
	writeLines(t, root, "internal/core/big.go", 25)
	writeLines(t, root, "internal/core/big_test.go", 40)
	writeLines(t, root, "internal/httpapi/server.gen.go", 50)
	writeLines(t, root, "tools/tests/ignored.go", 60)

	baselinePath := filepath.Join(root, "baseline.json")
	var out bytes.Buffer
	if err := run([]string{"--root", root, "--baseline", baselinePath, "--max-lines", "20", "--update-baseline"}, &out); err != nil {
		t.Fatalf("update baseline: %v", err)
	}

	out.Reset()
	if err := run([]string{"--root", root, "--baseline", baselinePath, "--max-lines", "20"}, &out); err != nil {
		t.Fatalf("expected clean check, got: %v\n%s", err, out.String())
	}
	if !strings.Contains(out.String(), "2 Go production files within 20-line budget (1 ratcheted)") {
		t.Fatalf("unexpected output: %s", out.String())
	}

	// Growing a ratcheted file by 1 line must fail.
	writeLines(t, root, "internal/core/big.go", 26)
	out.Reset()
	if err := run([]string{"--root", root, "--baseline", baselinePath, "--max-lines", "20"}, &out); err == nil {
		t.Fatalf("expected failure when ratcheted file grows")
	} else if !strings.Contains(out.String(), "exceeds ratcheted baseline of 25 lines") {
		t.Fatalf("unexpected violation output: %s", out.String())
	}

	// Shrinking a ratcheted file passes with an info notice.
	writeLines(t, root, "internal/core/big.go", 22)
	out.Reset()
	if err := run([]string{"--root", root, "--baseline", baselinePath, "--max-lines", "20"}, &out); err != nil {
		t.Fatalf("expected shrink to pass, got: %v\n%s", err, out.String())
	}
	if !strings.Contains(out.String(), "INFO: internal/core/big.go shrank to 22 lines") {
		t.Fatalf("expected shrink notice, got: %s", out.String())
	}

	// New file exceeding max-lines must fail.
	writeLines(t, root, "tools/new/heavy.go", 21)
	out.Reset()
	if err := run([]string{"--root", root, "--baseline", baselinePath, "--max-lines", "20"}, &out); err == nil {
		t.Fatalf("expected failure for new oversized file")
	} else if !strings.Contains(out.String(), "tools/new/heavy.go: 21 lines exceeds 20-line budget") {
		t.Fatalf("unexpected violation output: %s", out.String())
	}
	if err := os.Remove(filepath.Join(root, "tools/new/heavy.go")); err != nil {
		t.Fatal(err)
	}

	// Removing a ratcheted file triggers stale baseline error.
	if err := os.Remove(filepath.Join(root, "internal/core/big.go")); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	if err := run([]string{"--root", root, "--baseline", baselinePath, "--max-lines", "20"}, &out); err == nil {
		t.Fatalf("expected failure for stale baseline entry")
	} else if !strings.Contains(out.String(), "stale baseline entry") {
		t.Fatalf("unexpected violation output: %s", out.String())
	}
}

func TestCountLinesEdgeCases(t *testing.T) {
	dir := t.TempDir()
	empty := filepath.Join(dir, "empty.go")
	if err := os.WriteFile(empty, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	n, err := countLines(empty)
	if err != nil || n != 0 {
		t.Fatalf("empty file = (%d, %v); want (0, nil)", n, err)
	}

	noTrailing := filepath.Join(dir, "no_nl.go")
	if err := os.WriteFile(noTrailing, []byte("package a\n// no newline"), 0o600); err != nil {
		t.Fatal(err)
	}
	n, err = countLines(noTrailing)
	if err != nil || n != 2 {
		t.Fatalf("no_nl file = (%d, %v); want (2, nil)", n, err)
	}
}

func TestRunErrors(t *testing.T) {
	var out bytes.Buffer
	if err := run([]string{"--max-lines=0"}, &out); err == nil {
		t.Fatal("expected error for --max-lines=0")
	}
	if err := run([]string{"--unknown"}, &out); err == nil {
		t.Fatal("expected error for unknown flag")
	}
	if err := run([]string{"--baseline", filepath.Join(t.TempDir(), "missing.json")}, &out); err == nil {
		t.Fatal("expected error for missing baseline")
	}
	badJSON := filepath.Join(t.TempDir(), "bad.json")
	if err := os.WriteFile(badJSON, []byte("{invalid"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := run([]string{"--baseline", badJSON}, &out); err == nil {
		t.Fatal("expected error for invalid baseline JSON")
	}
}
