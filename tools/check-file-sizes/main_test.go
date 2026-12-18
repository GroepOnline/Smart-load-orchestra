package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func makeLines(n int) string {
	if n <= 0 {
		return ""
	}
	return "package sample\n" + strings.Repeat("// line\n", n-1)
}

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestCountLines(t *testing.T) {
	if got := countLines(nil); got != 0 {
		t.Fatalf("empty = %d, want 0", got)
	}
	if got := countLines([]byte("a\nb\n")); got != 2 {
		t.Fatalf("trailing newline = %d, want 2", got)
	}
	if got := countLines([]byte("a\nb")); got != 2 {
		t.Fatalf("no trailing newline = %d, want 2", got)
	}
}

func TestRunRatchetAndExclusions(t *testing.T) {
	root := t.TempDir()
	writeFile(t, filepath.Join(root, "internal/ok.go"), makeLines(500))
	writeFile(t, filepath.Join(root, "cmd/legacy.go"), makeLines(620))
	writeFile(t, filepath.Join(root, "internal/ignored_test.go"), makeLines(900))
	writeFile(t, filepath.Join(root, "internal/ignored.gen.go"), makeLines(900))
	writeFile(t, filepath.Join(root, "tests/big.go"), makeLines(900))
	writeFile(t, filepath.Join(root, "tools/tests/big.go"), makeLines(900))

	var out, errOut bytes.Buffer
	if err := run([]string{"--root", root, "--write-baseline"}, &out, &errOut); err != nil {
		t.Fatalf("write-baseline failed: %v (%s)", err, errOut.String())
	}
	if !strings.Contains(out.String(), "Wrote baseline manifest") {
		t.Fatalf("unexpected stdout: %s", out.String())
	}

	out.Reset()
	errOut.Reset()
	if err := run([]string{"--root", root}, &out, &errOut); err != nil {
		t.Fatalf("check should pass at baseline: %v (%s)", err, errOut.String())
	}
	if !strings.Contains(out.String(), "OK: 2 production Go files") {
		t.Fatalf("unexpected ok output: %s", out.String())
	}

	// Shrinking a ratcheted file passes.
	writeFile(t, filepath.Join(root, "cmd/legacy.go"), makeLines(619))
	out.Reset()
	errOut.Reset()
	if err := run([]string{"--root", root}, &out, &errOut); err != nil {
		t.Fatalf("shrinking ratcheted file should pass: %v (%s)", err, errOut.String())
	}

	// Growing a ratcheted file by 1 line fails.
	writeFile(t, filepath.Join(root, "cmd/legacy.go"), makeLines(621))
	out.Reset()
	errOut.Reset()
	if err := run([]string{"--root", root}, &out, &errOut); err == nil {
		t.Fatal("expected error when ratcheted file grows by 1 line")
	}
	if !strings.Contains(errOut.String(), "exceeds ratcheted baseline 620") {
		t.Fatalf("unexpected stderr: %s", errOut.String())
	}

	// Restore legacy file, add a new 501-line file -> fails.
	writeFile(t, filepath.Join(root, "cmd/legacy.go"), makeLines(620))
	writeFile(t, filepath.Join(root, "tools/too_big.go"), makeLines(501))
	out.Reset()
	errOut.Reset()
	if err := run([]string{"--root", root}, &out, &errOut); err == nil {
		t.Fatal("expected error when new file has 501 lines")
	}
	if !strings.Contains(errOut.String(), "tools/too_big.go: 501 lines exceeds 500-line budget") {
		t.Fatalf("unexpected stderr: %s", errOut.String())
	}
}

func TestRunErrorsAndInvalidBaseline(t *testing.T) {
	root := t.TempDir()
	var out, errOut bytes.Buffer

	if err := run([]string{"--max-lines", "0"}, &out, &errOut); err == nil {
		t.Fatal("expected error for --max-lines=0")
	}
	if err := run([]string{"--root", root}, &out, &errOut); err == nil {
		t.Fatal("expected error for missing baseline")
	}

	baseline := filepath.Join(root, "tools/check-file-sizes/baseline.json")
	writeFile(t, baseline, `{"schema_version": 2, "max_lines": 500, "files": {}}`)
	if err := run([]string{"--root", root}, &out, &errOut); err == nil {
		t.Fatal("expected error for unsupported schema_version")
	}

	writeFile(t, baseline, `{"schema_version": 1, "max_lines": 500, "files": {"internal/small.go": 400}}`)
	errOut.Reset()
	if err := run([]string{"--root", root}, &out, &errOut); err == nil {
		t.Fatal("expected error for baseline entry <= 500")
	}
	if !strings.Contains(errOut.String(), "must exceed 500 lines") {
		t.Fatalf("unexpected stderr: %s", errOut.String())
	}
}

func TestRepositoryBaselinePasses(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	var out, errOut bytes.Buffer
	if err := run([]string{"--root", root}, &out, &errOut); err != nil {
		t.Fatalf("repository line-budget check failed: %v\n%s", err, errOut.String())
	}
}
