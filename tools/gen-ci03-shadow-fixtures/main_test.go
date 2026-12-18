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
	// Restore and add an unexpected extra file -> check mode must reject it.
	out.Reset()
	errOut.Reset()
	if code := run([]string{"--write"}, tmp, &out, &errOut); code != 0 {
		t.Fatalf("--write restore failed: %d %s", code, errOut.String())
	}
	if err := os.WriteFile(filepath.Join(tmp, "docs", "ci03", "shadow-fixture", "stale-extra.jsonl"), []byte("{}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	errOut.Reset()
	if code := run(nil, tmp, &out, &errOut); code != 1 || !strings.Contains(errOut.String(), "unexpected fixture entry") {
		t.Fatalf("expected exit 1 for unexpected fixture file, got %d: %s", code, errOut.String())
	}

	// Unsupported required_event_types / required_injections must be rejected.
	badCohortDir := t.TempDir()
	badEventType := strings.Replace(string(cohortRaw), `"merge_group"`, `"workflow_dispatch"`, 1)
	badCohortPath := filepath.Join(badCohortDir, "cohort-et.json")
	if err := os.WriteFile(badCohortPath, []byte(badEventType), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := loadCohort(badCohortPath); err == nil || !strings.Contains(err.Error(), "unsupported event type") {
		t.Fatalf("expected unsupported event type error, got %v", err)
	}
	badInj := strings.Replace(string(cohortRaw), `"supersede"`, `"oom"`, 1)
	badInjPath := filepath.Join(badCohortDir, "cohort-inj.json")
	if err := os.WriteFile(badInjPath, []byte(badInj), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := loadCohort(badInjPath); err == nil || !strings.Contains(err.Error(), "unsupported injection") {
		t.Fatalf("expected unsupported injection error, got %v", err)
	}
}
