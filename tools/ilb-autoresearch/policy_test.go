package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbsim"
)

func TestLoadPolicyDefaultAndDigest(t *testing.T) {
	pol, src, err := loadPolicy("")
	if err != nil {
		t.Fatalf("loadPolicy default failed: %v", err)
	}
	if src != "default" {
		t.Fatalf("source = %q, want default", src)
	}
	want := ilbsim.DefaultPolicy()
	if pol.EWMADecay != want.EWMADecay || pol.UCB1Mu != want.UCB1Mu || pol.PSILimits != want.PSILimits {
		t.Fatalf("default policy mismatch: got %+v want %+v", pol, want)
	}
	d1, err := policyDigest(pol)
	if err != nil {
		t.Fatalf("policyDigest failed: %v", err)
	}
	d2, err := policyDigest(want)
	if err != nil {
		t.Fatalf("policyDigest failed: %v", err)
	}
	if len(d1) != 64 || d1 != d2 {
		t.Fatalf("digest mismatch: %q vs %q", d1, d2)
	}
}

func TestLoadPolicyJSONAndYAML(t *testing.T) {
	dir := t.TempDir()
	jsonPath := filepath.Join(dir, "policy.json")
	jsonBody := `{
  "ewma_decay": 0.85,
  "peak_decay": 0.95,
  "ucb1_mu": 0.7,
  "discount_gamma": 0.97,
  "weights": {"fit": 0.5, "load": 1, "pressure": 1.5, "latency": 2, "health": 1, "cost": 0.5},
  "psi_limits": {"cpu_avg10": 80000000, "memory_avg10": 85000000, "io_avg10": 90000000},
  "max_error_streak": 3,
  "error_streak_cooldown_ms": 3000,
  "latency_saturation_ms": 500,
  "cost_saturation_units": 1000,
  "fit_saturation": 2,
  "tier_hysteresis": 0.05,
  "top_k_per_budget": 2,
  "max_burst_starts_per_minute": 60,
  "source_class_caps": {"cron": 4},
  "min_estimated_units": 1
}`
	if err := os.WriteFile(jsonPath, []byte(jsonBody), 0o600); err != nil {
		t.Fatal(err)
	}
	yamlPath := filepath.Join(dir, "policy.yaml")
	yamlBody := `
ewma_decay: 0.85
peak_decay: 0.95
ucb1_mu: 0.7
discount_gamma: 0.97
weights:
  fit: 0.5
  load: 1
  pressure: 1.5
  latency: 2
  health: 1
  cost: 0.5
psi_limits:
  cpu_avg10_micro_pct: 80000000
  memory_avg10_micro_pct: 85000000
  io_avg10_micro_pct: 90000000
max_error_streak: 3
error_streak_cooldown_ms: 3000
latency_saturation_ms: 500
cost_saturation_units: 1000
fit_saturation: 2
tier_hysteresis: 0.05
top_k_per_budget: 2
max_burst_starts_per_minute: 60
source_class_caps:
  cron: 4
min_estimated_units: 1
`
	if err := os.WriteFile(yamlPath, []byte(yamlBody), 0o600); err != nil {
		t.Fatal(err)
	}

	jp, _, err := loadPolicy(jsonPath)
	if err != nil {
		t.Fatalf("loadPolicy JSON failed: %v", err)
	}
	yp, _, err := loadPolicy(yamlPath)
	if err != nil {
		t.Fatalf("loadPolicy YAML failed: %v", err)
	}
	jd, err := policyDigest(jp)
	if err != nil {
		t.Fatal(err)
	}
	yd, err := policyDigest(yp)
	if err != nil {
		t.Fatal(err)
	}
	dd, err := policyDigest(ilbsim.DefaultPolicy())
	if err != nil {
		t.Fatal(err)
	}
	if jd != dd || yd != dd {
		t.Fatalf("digests differ: json=%s yaml=%s default=%s", jd, yd, dd)
	}
}

func TestLoadPolicyErrors(t *testing.T) {
	dir := t.TempDir()
	cases := []struct {
		name    string
		file    string
		content string
		wantErr string
	}{
		{
			name:    "empty_file",
			file:    "empty.json",
			content: "   \n",
			wantErr: "is empty",
		},
		{
			name:    "unknown_json_field",
			file:    "unknown.json",
			content: `{"ewma_decay": 0.85, "bogus_knob": 1}`,
			wantErr: "unknown field",
		},
		{
			name:    "trailing_json",
			file:    "trailing.json",
			content: `{"ewma_decay": 0.85, "peak_decay": 0.95, "discount_gamma": 0.97} {"extra": 1}`,
			wantErr: "trailing JSON",
		},
		{
			name:    "unknown_yaml_field",
			file:    "unknown.yaml",
			content: "ewma_decay: 0.85\nbogus: true\n",
			wantErr: "decode YAML",
		},
		{
			name:    "conflicting_psi_alias",
			file:    "conflict.json",
			content: `{"ewma_decay": 0.85, "peak_decay": 0.95, "discount_gamma": 0.97, "psi_limits": {"cpu_avg10": 80000000, "cpu_avg10_micro_pct": 70000000}}`,
			wantErr: "conflicting values",
		},
		{
			name:    "invalid_policy_values",
			file:    "invalid.json",
			content: `{"ewma_decay": 1.5, "peak_decay": 0.95, "discount_gamma": 0.97}`,
			wantErr: "invalid policy config",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := filepath.Join(dir, tc.file)
			if err := os.WriteFile(p, []byte(tc.content), 0o600); err != nil {
				t.Fatal(err)
			}
			_, _, err := loadPolicy(p)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("err = %v, want substring %q", err, tc.wantErr)
			}
		})
	}
	if _, _, err := loadPolicy(filepath.Join(dir, "missing.json")); err == nil {
		t.Fatal("expected error for missing policy file")
	}
}
