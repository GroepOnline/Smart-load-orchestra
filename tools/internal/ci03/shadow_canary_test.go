package ci03

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func repoRoot(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", "..", ".."))
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}
	return root
}

func mutatePolicyFile(t *testing.T, root string, mutate func(map[string]any)) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(root, "configs", "canary", "chefgroep-status.json"))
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
	p := filepath.Join(t.TempDir(), "policy.json")
	if err := os.WriteFile(p, out, 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestShadowCanaryCheckedInPolicyMatchesCohort(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	cohort := filepath.Join(root, "docs", "ci03", "shadow-cohort.json")
	policy := filepath.Join(root, "configs", "canary", "chefgroep-status.json")

	var stdout, stderr bytes.Buffer
	rc := CheckShadowCanary(cohort, policy, &stdout, &stderr)
	if rc != 0 {
		t.Fatalf("expected rc=0, got %d; stderr=%s", rc, stderr.String())
	}
	if !strings.Contains(stdout.String(), "mode=shadow") || !strings.Contains(stdout.String(), "percent=10") {
		t.Fatalf("unexpected stdout: %s", stdout.String())
	}
}

func TestShadowCanaryDriftCasesFailClosed(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	cohort := filepath.Join(root, "docs", "ci03", "shadow-cohort.json")

	cases := []struct {
		name   string
		mutate func(map[string]any)
		want   string
	}{
		{
			name:   "non-shadow mode",
			mutate: func(d map[string]any) { d["dispatch_mode"] = "canary" },
			want:   "dispatch_mode must remain shadow",
		},
		{
			name: "label drift",
			mutate: func(d map[string]any) {
				d["selectors"].([]any)[0].(map[string]any)["labels"] = []string{"wrong-label"}
			},
			want: "labels must exactly match",
		},
		{
			name: "workflow drift",
			mutate: func(d map[string]any) {
				d["selectors"].([]any)[0].(map[string]any)["workflows"] = []string{"Other CI"}
			},
			want: "workflows must exactly contain",
		},
		{
			name: "job drift",
			mutate: func(d map[string]any) {
				d["selectors"].([]any)[0].(map[string]any)["jobs"] = []string{"test-build"}
			},
			want: "jobs must exactly match",
		},
		{
			name:   "schema drift",
			mutate: func(d map[string]any) { d["schema_version"] = "1.0" },
			want:   "schema_version must be 1.1 or 1.2",
		},
		{
			name: "admission requires 1.2",
			mutate: func(d map[string]any) {
				d["selectors"].([]any)[0].(map[string]any)["admission"] = map[string]any{"tenant_id": "chefgroep"}
			},
			want: "admission requires schema_version 1.2",
		},
		{
			name:   "unknown policy field",
			mutate: func(d map[string]any) { d["unexpected"] = true },
			want:   "unknown fields",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			policy := mutatePolicyFile(t, root, tc.mutate)
			var stdout, stderr bytes.Buffer
			rc := CheckShadowCanary(cohort, policy, &stdout, &stderr)
			if rc == 0 {
				t.Fatalf("expected non-zero exit for %s", tc.name)
			}
			if !strings.Contains(stderr.String(), tc.want) {
				t.Fatalf("expected stderr to contain %q, got: %s", tc.want, stderr.String())
			}
		})
	}
}
