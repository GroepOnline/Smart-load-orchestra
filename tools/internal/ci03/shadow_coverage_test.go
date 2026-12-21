package ci03

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func mutateCohortFile(t *testing.T, root string, mutate func(map[string]any)) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(root, "docs", "ci03", "shadow-cohort.json"))
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	mutate(doc)
	out, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(t.TempDir(), "shadow-cohort.json")
	if err := os.WriteFile(p, out, 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestShadowCoveragePositiveFixture(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	cohort := filepath.Join(root, "docs", "ci03", "shadow-cohort.json")
	inc := filepath.Join(root, "docs", "ci03", "shadow-fixture", "incumbent.jsonl")
	orch := filepath.Join(root, "docs", "ci03", "shadow-fixture", "orchestrator.jsonl")

	var stdout, stderr bytes.Buffer
	rc := CheckShadowCoverage(cohort, inc, orch, &stdout, &stderr)
	if rc != 0 {
		t.Fatalf("expected rc=0, got %d; stderr=%s", rc, stderr.String())
	}
	out := stdout.String()
	if !strings.Contains(out, "coverage=100%") || !strings.Contains(out, "live_branch_protection=verified") {
		t.Fatalf("unexpected stdout: %s", out)
	}
}

func TestShadowCoverageNotVerifiedBranchProtectionReported(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	inc := filepath.Join(root, "docs", "ci03", "shadow-fixture", "incumbent.jsonl")
	orch := filepath.Join(root, "docs", "ci03", "shadow-fixture", "orchestrator.jsonl")
	cohort := mutateCohortFile(t, root, func(d map[string]any) {
		ev := d["required_checks_evidence"].(map[string]any)
		ev["live_branch_protection"] = "not-verified"
		delete(ev, "verification_evidence")
	})

	var stdout, stderr bytes.Buffer
	rc := CheckShadowCoverage(cohort, inc, orch, &stdout, &stderr)
	if rc != 0 {
		t.Fatalf("expected rc=0, got %d; stderr=%s", rc, stderr.String())
	}
	out := stdout.String()
	if !strings.Contains(out, "coverage=100%") || !strings.Contains(out, "live_branch_protection=not-verified") {
		t.Fatalf("unexpected stdout: %s", out)
	}
}

func TestShadowCoverageVerifiedRequiresEvidence(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	inc := filepath.Join(root, "docs", "ci03", "shadow-fixture", "incumbent.jsonl")
	orch := filepath.Join(root, "docs", "ci03", "shadow-fixture", "orchestrator.jsonl")
	cohort := mutateCohortFile(t, root, func(d map[string]any) {
		ev := d["required_checks_evidence"].(map[string]any)
		ev["live_branch_protection"] = "verified"
		delete(ev, "verification_evidence")
	})

	var stdout, stderr bytes.Buffer
	rc := CheckShadowCoverage(cohort, inc, orch, &stdout, &stderr)
	if rc == 0 {
		t.Fatal("expected non-zero exit")
	}
	if !strings.Contains(stderr.String(), "verified live_branch_protection requires verification_evidence") {
		t.Fatalf("unexpected stderr: %s", stderr.String())
	}
}

func TestShadowCoverageMissingRequiredGateFailsClosed(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	cohort := filepath.Join(root, "docs", "ci03", "shadow-cohort.json")
	incOrig, err := os.ReadFile(filepath.Join(root, "docs", "ci03", "shadow-fixture", "incumbent.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(incOrig)), "\n")
	incTmp := filepath.Join(t.TempDir(), "incumbent.jsonl")
	if err := os.WriteFile(incTmp, []byte(strings.Join(lines[1:], "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	orch := filepath.Join(root, "docs", "ci03", "shadow-fixture", "orchestrator.jsonl")

	var stdout, stderr bytes.Buffer
	rc := CheckShadowCoverage(cohort, incTmp, orch, &stdout, &stderr)
	if rc == 0 {
		t.Fatal("expected non-zero exit")
	}
	if !strings.Contains(stderr.String(), "misses required gates") {
		t.Fatalf("unexpected stderr: %s", stderr.String())
	}
}
