package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestShadowCanaryAlignmentPassesOnCommittedConfig(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	var out, errOut bytes.Buffer
	code := run([]string{
		"--cohort", filepath.Join(root, "docs/ci03/shadow-cohort.json"),
		"--policy", filepath.Join(root, "configs/canary/chefgroep-status.json"),
	}, &out, &errOut)
	if code != 0 {
		t.Fatalf("expected 0, got %d: %s", code, errOut.String())
	}
	if !strings.Contains(out.String(), "ci03 shadow canary alignment ok:") {
		t.Fatalf("unexpected stdout: %s", out.String())
	}
}

func TestShadowCanaryRejectsDrift(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	cohortPath := filepath.Join(root, "docs/ci03/shadow-cohort.json")
	policyRaw, err := os.ReadFile(filepath.Join(root, "configs/canary/chefgroep-status.json"))
	if err != nil {
		t.Fatal(err)
	}

	writePolicy := func(mutate func(map[string]any)) string {
		var p map[string]any
		if err := json.Unmarshal(policyRaw, &p); err != nil {
			t.Fatal(err)
		}
		mutate(p)
		raw, err := json.Marshal(p)
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(t.TempDir(), "policy.json")
		if err := os.WriteFile(path, raw, 0o644); err != nil {
			t.Fatal(err)
		}
		return path
	}

	cases := []struct {
		name   string
		mutate func(map[string]any)
		want   string
	}{
		{"unknown policy field", func(p map[string]any) { p["extra"] = true }, "unknown fields"},
		{"non-shadow mode", func(p map[string]any) { p["dispatch_mode"] = "active" }, "must remain shadow"},
		{"percent out of bounds", func(p map[string]any) { p["canary_percent"] = 25 }, "integer from 1 through 10"},
		{"wrong schema version", func(p map[string]any) { p["schema_version"] = "1.0" }, "schema_version must be 1.1 or 1.2"},
		{"admission on 1.1", func(p map[string]any) {
			p["schema_version"] = "1.1"
			p["selectors"].([]any)[0].(map[string]any)["admission"] = map[string]any{"x": 1}
		}, "requires schema_version 1.2"},
		{"wrong repo", func(p map[string]any) {
			p["selectors"].([]any)[0].(map[string]any)["repos"] = []string{"GroepOnline/other"}
		}, "cohort repo"},
		{"wrong label mode", func(p map[string]any) {
			p["selectors"].([]any)[0].(map[string]any)["label_mode"] = "any"
		}, "label_mode must be all"},
		{"wrong jobs", func(p map[string]any) {
			p["selectors"].([]any)[0].(map[string]any)["jobs"] = []string{"other"}
		}, "required gate names"},
		{"non-string job entry", func(p map[string]any) {
			p["selectors"].([]any)[0].(map[string]any)["jobs"] = []any{"test-build", "migration-postgres-18", 123}
		}, "required gate names"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := writePolicy(tc.mutate)
			var out, errOut bytes.Buffer
			if code := run([]string{"--cohort", cohortPath, "--policy", p}, &out, &errOut); code != 1 {
				t.Fatalf("expected 1, got %d", code)
			}
			if !strings.Contains(errOut.String(), tc.want) {
				t.Fatalf("stderr=%q want substring %q", errOut.String(), tc.want)
			}
		})
	}
}
