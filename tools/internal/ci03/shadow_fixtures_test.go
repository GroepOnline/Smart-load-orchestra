package ci03

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestGenerateShadowFixturesMatchesCommittedFiles(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	var stdout, stderr bytes.Buffer
	rc := GenerateShadowFixtures(root, false, &stdout, &stderr)
	if rc != 0 {
		t.Fatalf("expected rc=0, got %d; stderr=%s", rc, stderr.String())
	}
	if !strings.Contains(stdout.String(), "ci03 shadow fixtures ok:") {
		t.Fatalf("unexpected stdout: %s", stdout.String())
	}
}

func TestGenerateShadowFixturesWriteAndValidateRoundTrip(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	tmpRoot := t.TempDir()
	cohortDir := filepath.Join(tmpRoot, "docs", "ci03")
	if err := os.MkdirAll(cohortDir, 0o755); err != nil {
		t.Fatal(err)
	}
	cohortBytes, err := os.ReadFile(filepath.Join(root, "docs", "ci03", "shadow-cohort.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cohortDir, "shadow-cohort.json"), cohortBytes, 0o644); err != nil {
		t.Fatal(err)
	}

	var stdout, stderr bytes.Buffer
	if rc := GenerateShadowFixtures(tmpRoot, true, &stdout, &stderr); rc != 0 {
		t.Fatalf("write failed: rc=%d stderr=%s", rc, stderr.String())
	}
	if !strings.Contains(stdout.String(), "ci03 shadow fixtures written:") {
		t.Fatalf("unexpected write stdout: %s", stdout.String())
	}

	stdout.Reset()
	stderr.Reset()
	if rc := GenerateShadowFixtures(tmpRoot, false, &stdout, &stderr); rc != 0 {
		t.Fatalf("validate after write failed: rc=%d stderr=%s", rc, stderr.String())
	}

	// Mutate a generated fixture to confirm validation fails closed on drift.
	incumbentPath := filepath.Join(tmpRoot, "docs", "ci03", "shadow-fixture", "incumbent.jsonl")
	if err := os.WriteFile(incumbentPath, []byte("{}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	stdout.Reset()
	stderr.Reset()
	if rc := GenerateShadowFixtures(tmpRoot, false, &stdout, &stderr); rc == 0 {
		t.Fatalf("expected validation failure after fixture drift, got rc=0 stdout=%q", stdout.String())
	}
}

func TestGenerateShadowFixturesMissingCohortAndHelperEdgeCases(t *testing.T) {
	t.Parallel()
	var stdout, stderr bytes.Buffer
	if rc := GenerateShadowFixtures(t.TempDir(), false, &stdout, &stderr); rc == 0 {
		t.Fatal("expected failure when shadow-cohort.json is missing")
	}

	if isTruthy(nil) || isTruthy(false) || isTruthy("") || isTruthy([]any{}) || isTruthy(map[string]any{}) {
		t.Fatal("expected falsy values to return false")
	}
	if !isTruthy(true) || !isTruthy("ok") || !isTruthy(float64(1)) || !isTruthy([]any{"x"}) || !isTruthy(map[string]any{"k": "v"}) {
		t.Fatal("expected truthy values to return true")
	}
}
