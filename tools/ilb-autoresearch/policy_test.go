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

func TestLoadPolicyWrappedControlPlaneJSONAndYAML(t *testing.T) {
	pol, src, err := loadPolicy(filepath.Join("..", "..", "configs", "control-plane.json"))
	if err != nil {
		t.Fatalf("loadPolicy configs/control-plane.json failed: %v", err)
	}
	if !strings.HasSuffix(src, "configs/control-plane.json") {
		t.Fatalf("source = %q, want suffix configs/control-plane.json", src)
	}
	if pol.EWMADecay != 0.2 || pol.PSILimits.MaxAgeMs != 30000 || pol.PSILimits.CPUAvg10 != 50000000 {
		t.Fatalf("unexpected control-plane ILB policy: %+v", pol)
	}

	dir := t.TempDir()
	wrappedYAML := filepath.Join(dir, "control-plane.yaml")
	yamlBody := `
schema_version: 1
auth:
  audience: https://example.com
ilb:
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
	if err := os.WriteFile(wrappedYAML, []byte(yamlBody), 0o600); err != nil {
		t.Fatal(err)
	}
	yp, _, err := loadPolicy(wrappedYAML)
	if err != nil {
		t.Fatalf("loadPolicy wrapped YAML failed: %v", err)
	}
	yd, err := policyDigest(yp)
	if err != nil {
		t.Fatal(err)
	}
	dd, err := policyDigest(ilbsim.DefaultPolicy())
	if err != nil {
		t.Fatal(err)
	}
	if yd != dd {
		t.Fatalf("wrapped YAML digest %s != default %s", yd, dd)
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
			name:    "wrapped_json_unknown_ilb_field",
			file:    "wrapped-unknown.json",
			content: `{"schema_version": 1, "ilb": {"ewma_decay": 0.85, "bogus_knob": 1}}`,
			wantErr: "unknown field",
		},
		{
			name:    "wrapped_json_null_ilb",
			file:    "wrapped-null.json",
			content: `{"schema_version": 1, "ilb": null}`,
			wantErr: "empty or null",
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
			name:    "wrapped_yaml_unknown_ilb_field",
			file:    "wrapped-unknown.yaml",
			content: "schema_version: 1\nilb:\n  ewma_decay: 0.85\n  bogus: true\n",
			wantErr: "decode YAML",
		},
		{
			name:    "wrapped_yaml_null_ilb",
			file:    "wrapped-null.yaml",
			content: "schema_version: 1\nilb: null\n",
			wantErr: "empty or null",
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

func TestLoadPolicyControlPlaneWrappedAndWriteRoundTrip(t *testing.T) {
	cpPath := filepath.Join("..", "..", "configs", "control-plane.json")
	pol, src, err := loadPolicy(cpPath)
	if err != nil {
		t.Fatalf("loadPolicy(%s) failed: %v", cpPath, err)
	}
	if !strings.HasSuffix(src, "configs/control-plane.json") {
		t.Fatalf("unexpected source %q", src)
	}
	if pol.EWMADecay != 0.2 || pol.PSILimits.MaxAgeMs != 30000 || pol.PSILimits.CPUAvg10 != 50000000 {
		t.Fatalf("unexpected control-plane policy values: %+v", pol)
	}

	dir := t.TempDir()
	outPath := filepath.Join(dir, "out", "best.json")
	if err := writePolicyJSON(outPath, pol); err != nil {
		t.Fatalf("writePolicyJSON failed: %v", err)
	}
	reloaded, _, err := loadPolicy(outPath)
	if err != nil {
		t.Fatalf("reload written policy failed: %v", err)
	}
	d1, err := policyDigest(pol)
	if err != nil {
		t.Fatal(err)
	}
	d2, err := policyDigest(reloaded)
	if err != nil {
		t.Fatal(err)
	}
	if d1 != d2 {
		t.Fatalf("round-trip digest mismatch: %s != %s", d1, d2)
	}

	wrappedYAML := filepath.Join(dir, "wrapped.yaml")
	yamlBody := `
schema_version: 1
ilb:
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
    cpu_avg10: 80000000
    memory_avg10: 85000000
    io_avg10: 90000000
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
	if err := os.WriteFile(wrappedYAML, []byte(yamlBody), 0o600); err != nil {
		t.Fatal(err)
	}
	yp, _, err := loadPolicy(wrappedYAML)
	if err != nil {
		t.Fatalf("loadPolicy wrapped YAML failed: %v", err)
	}
	if yp.EWMADecay != 0.85 {
		t.Fatalf("wrapped YAML EWMADecay=%v, want 0.85", yp.EWMADecay)
	}

	badWrappedJSON := filepath.Join(dir, "bad-wrapped.json")
	if err := os.WriteFile(badWrappedJSON, []byte(`{"schema_version": 1, "ilb": {"ewma_decay": 0.5, "unknown_knob": 1}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := loadPolicy(badWrappedJSON); err == nil || !strings.Contains(err.Error(), "unknown field") {
		t.Fatalf("expected unknown field error inside nested .ilb, got %v", err)
	}

	nullWrappedJSON := filepath.Join(dir, "null-wrapped.json")
	if err := os.WriteFile(nullWrappedJSON, []byte(`{"schema_version": 1, "ilb": null}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := loadPolicy(nullWrappedJSON); err == nil || !strings.Contains(err.Error(), "empty or null") {
		t.Fatalf("expected empty or null error for null .ilb, got %v", err)
	}
}
