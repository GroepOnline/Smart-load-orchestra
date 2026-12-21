package ci03

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestShadowCanaryAlignment(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	cohortPath := filepath.Join(root, "docs", "ci03", "shadow-cohort.json")
	policyPath := filepath.Join(root, "configs", "canary", "chefgroep-status.json")

	var stdout, stderr bytes.Buffer
	if rc := RunCheckShadowCanary(cohortPath, policyPath, &stdout, &stderr); rc != 0 {
		t.Fatalf("checked-in policy failed: rc=%d stderr=%s", rc, stderr.String())
	}
	if !strings.Contains(stdout.String(), "mode=shadow") || !strings.Contains(stdout.String(), "percent=10") {
		t.Errorf("unexpected stdout: %s", stdout.String())
	}

	policyRaw, err := os.ReadFile(policyPath)
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name   string
		mutate func(map[string]any)
		want   string
	}{
		{"non-shadow mode", func(d map[string]any) { d["dispatch_mode"] = "canary" }, "dispatch_mode must remain shadow"},
		{"label drift", func(d map[string]any) { d["selectors"].([]any)[0].(map[string]any)["labels"] = []any{"wrong-label"} }, "labels must exactly match"},
		{"workflow drift", func(d map[string]any) { d["selectors"].([]any)[0].(map[string]any)["workflows"] = []any{"Other CI"} }, "workflows must exactly contain"},
		{"job drift", func(d map[string]any) { d["selectors"].([]any)[0].(map[string]any)["jobs"] = []any{"test-build"} }, "jobs must exactly match"},
		{"schema drift", func(d map[string]any) { d["schema_version"] = "1.0" }, "schema_version must be 1.1 or 1.2"},
		{"admission requires 1.2", func(d map[string]any) {
			d["selectors"].([]any)[0].(map[string]any)["admission"] = map[string]any{"tenant_id": "chefgroep"}
		}, "admission requires schema_version 1.2"},
		{"unknown field", func(d map[string]any) { d["unexpected"] = true }, "unknown fields"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var doc map[string]any
			_ = json.Unmarshal(policyRaw, &doc)
			tc.mutate(doc)
			p := filepath.Join(t.TempDir(), "policy.json")
			b, _ := json.Marshal(doc)
			_ = os.WriteFile(p, b, 0o644)
			var out, errBuf bytes.Buffer
			rc := RunCheckShadowCanary(cohortPath, p, &out, &errBuf)
			if rc == 0 || !strings.Contains(errBuf.String(), tc.want) {
				t.Errorf("rc=%d stderr=%q, want %q", rc, errBuf.String(), tc.want)
			}
		})
	}
}

func TestShadowCoverage(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	cohortPath := filepath.Join(root, "docs", "ci03", "shadow-cohort.json")
	incPath := filepath.Join(root, "docs", "ci03", "shadow-fixture", "incumbent.jsonl")
	orchPath := filepath.Join(root, "docs", "ci03", "shadow-fixture", "orchestrator.jsonl")

	var stdout, stderr bytes.Buffer
	if rc := RunCheckShadowCoverage(cohortPath, incPath, orchPath, &stdout, &stderr); rc != 0 {
		t.Fatalf("positive fixture failed: rc=%d stderr=%s", rc, stderr.String())
	}
	if !strings.Contains(stdout.String(), "coverage=100%") || !strings.Contains(stdout.String(), "live_branch_protection=verified") {
		t.Errorf("unexpected stdout: %s", stdout.String())
	}

	cohortRaw, err := os.ReadFile(cohortPath)
	if err != nil {
		t.Fatal(err)
	}
	mutateCohort := func(fn func(map[string]any)) string {
		var doc map[string]any
		_ = json.Unmarshal(cohortRaw, &doc)
		fn(doc)
		p := filepath.Join(t.TempDir(), "shadow-cohort.json")
		b, _ := json.Marshal(doc)
		_ = os.WriteFile(p, b, 0o644)
		return p
	}

	notVerified := mutateCohort(func(d map[string]any) {
		ev := d["required_checks_evidence"].(map[string]any)
		ev["live_branch_protection"] = "not-verified"
		delete(ev, "verification_evidence")
	})
	stdout.Reset()
	stderr.Reset()
	if rc := RunCheckShadowCoverage(notVerified, incPath, orchPath, &stdout, &stderr); rc != 0 || !strings.Contains(stdout.String(), "live_branch_protection=not-verified") {
		t.Fatalf("not-verified failed: rc=%d out=%q err=%q", rc, stdout.String(), stderr.String())
	}

	missingEv := mutateCohort(func(d map[string]any) {
		ev := d["required_checks_evidence"].(map[string]any)
		ev["live_branch_protection"] = "verified"
		delete(ev, "verification_evidence")
	})
	stdout.Reset()
	stderr.Reset()
	if rc := RunCheckShadowCoverage(missingEv, incPath, orchPath, &stdout, &stderr); rc == 0 || !strings.Contains(stderr.String(), "verified live_branch_protection requires verification_evidence") {
		t.Fatalf("expected failure for missing verification_evidence: rc=%d err=%q", rc, stderr.String())
	}

	incRaw, err := os.ReadFile(incPath)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(incRaw)), "\n")
	trimmed := filepath.Join(t.TempDir(), "incumbent.jsonl")
	_ = os.WriteFile(trimmed, []byte(strings.Join(lines[1:], "\n")+"\n"), 0o644)
	stdout.Reset()
	stderr.Reset()
	if rc := RunCheckShadowCoverage(cohortPath, trimmed, orchPath, &stdout, &stderr); rc == 0 || !strings.Contains(stderr.String(), "misses required gates") {
		t.Fatalf("expected missing required gates failure: rc=%d err=%q", rc, stderr.String())
	}
}

func TestShadowFixturesValidateAndWrite(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	var stdout, stderr bytes.Buffer
	if rc := RunShadowFixtures(root, false, &stdout, &stderr); rc != 0 {
		t.Fatalf("RunShadowFixtures validate failed: rc=%d stderr=%s", rc, stderr.String())
	}
	if !strings.Contains(stdout.String(), "ci03 shadow fixtures ok:") {
		t.Errorf("unexpected stdout: %s", stdout.String())
	}

	// Verify --write roundtrip in a temp repo copy.
	tmpRoot := t.TempDir()
	cohortBytes, err := os.ReadFile(filepath.Join(root, "docs", "ci03", "shadow-cohort.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(tmpRoot, "docs", "ci03"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tmpRoot, "docs", "ci03", "shadow-cohort.json"), cohortBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	stdout.Reset()
	stderr.Reset()
	if rc := RunShadowFixtures(tmpRoot, true, &stdout, &stderr); rc != 0 {
		t.Fatalf("RunShadowFixtures write failed: rc=%d stderr=%s", rc, stderr.String())
	}
	stdout.Reset()
	stderr.Reset()
	if rc := RunShadowFixtures(tmpRoot, false, &stdout, &stderr); rc != 0 {
		t.Fatalf("RunShadowFixtures re-validate failed: rc=%d stderr=%s", rc, stderr.String())
	}
}
