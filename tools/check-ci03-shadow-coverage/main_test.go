package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestShadowCoveragePassesOnCommittedFixtures(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	var out, errOut bytes.Buffer
	code := run([]string{
		"--cohort", filepath.Join(root, "docs/ci03/shadow-cohort.json"),
		"--incumbent", filepath.Join(root, "docs/ci03/shadow-fixture/incumbent.jsonl"),
		"--orchestrator", filepath.Join(root, "docs/ci03/shadow-fixture/orchestrator.jsonl"),
	}, &out, &errOut)
	if code != 0 {
		t.Fatalf("expected 0, got %d: %s", code, errOut.String())
	}
	if !strings.Contains(out.String(), "ci03 shadow coverage ok:") {
		t.Fatalf("unexpected stdout: %s", out.String())
	}
}

func TestShadowCoverageRejectsMalformedInputs(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	cohortPath := filepath.Join(root, "docs/ci03/shadow-cohort.json")
	incRaw, err := os.ReadFile(filepath.Join(root, "docs/ci03/shadow-fixture/incumbent.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(incRaw)), "\n")

	// Missing one row in orchestrator -> fails.
	shortOrch := filepath.Join(t.TempDir(), "orch.jsonl")
	_ = os.WriteFile(shortOrch, []byte(strings.Join(lines[:len(lines)-1], "\n")+"\n"), 0o644)
	var out, errOut bytes.Buffer
	if code := run([]string{
		"--cohort", cohortPath,
		"--incumbent", filepath.Join(root, "docs/ci03/shadow-fixture/incumbent.jsonl"),
		"--orchestrator", shortOrch,
	}, &out, &errOut); code != 1 {
		t.Fatalf("missing gate row expected 1, got %d", code)
	}

	// Bad JSONL line -> fails.
	badJSONL := filepath.Join(t.TempDir(), "bad.jsonl")
	_ = os.WriteFile(badJSONL, []byte("{bad\nnull\n"), 0o644)
	errOut.Reset()
	if code := run([]string{"--cohort", cohortPath, "--incumbent", badJSONL, "--orchestrator", badJSONL}, &out, &errOut); code != 1 {
		t.Fatalf("bad JSONL expected 1, got %d", code)
	}

	// Invalid cohort manifest -> fails.
	badCohort := filepath.Join(t.TempDir(), "cohort.json")
	_ = os.WriteFile(badCohort, []byte(`{"schema_version":"v1","repo":"bad","workflow":"x","workflow_name":"","runner_labels":["a","a"],"minimum_events":0,"required_gates":[],"required_checks_evidence":{"type":"bad","live_branch_protection":"verified"}}`), 0o644)
	errOut.Reset()
	if code := run([]string{"--cohort", badCohort, "--incumbent", badJSONL, "--orchestrator", badJSONL}, &out, &errOut); code != 1 {
		t.Fatalf("bad cohort expected 1, got %d", code)
	}
}
