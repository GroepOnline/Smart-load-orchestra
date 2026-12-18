package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCommittedCI03ShadowFixturesMatchByteForByte(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	var out, errOut bytes.Buffer
	if code := run(nil, root, &out, &errOut); code != 0 {
		t.Fatalf("shadow fixtures check failed (code=%d): %s", code, errOut.String())
	}
	if !strings.Contains(out.String(), "ci03 shadow fixtures ok:") {
		t.Fatalf("unexpected stdout: %s", out.String())
	}
}

func TestWriteAndStaleDetection(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	tmp := t.TempDir()
	cohortRaw, err := os.ReadFile(filepath.Join(root, "docs", "ci03", "shadow-cohort.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(tmp, "docs", "ci03"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tmp, "docs", "ci03", "shadow-cohort.json"), cohortRaw, 0o644); err != nil {
		t.Fatal(err)
	}

	var out, errOut bytes.Buffer
	if code := run(nil, tmp, &out, &errOut); code != 1 {
		t.Fatalf("missing fixtures expected 1, got %d", code)
	}
	out.Reset()
	errOut.Reset()
	if code := run([]string{"--write"}, tmp, &out, &errOut); code != 0 {
		t.Fatalf("--write failed: %d %s", code, errOut.String())
	}
	out.Reset()
	errOut.Reset()
	if code := run(nil, tmp, &out, &errOut); code != 0 {
		t.Fatalf("check after write failed: %d %s", code, errOut.String())
	}
	// Tamper with one file -> stale.
	if err := os.WriteFile(filepath.Join(tmp, "docs", "ci03", "shadow-fixture", "incumbent.jsonl"), []byte("{}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if code := run(nil, tmp, &out, &errOut); code != 1 {
		t.Fatalf("stale fixture expected 1, got %d", code)
	}
}
