package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbsim"
)

func stubDeps(nsPerOp, bytesPerOp, allocsPerOp int64) runtimeDeps {
	return runtimeDeps{
		runBench: func(_ ilb.PolicyConfig, filter string) ([]BenchmarkMetric, error) {
			if filter == "^NoSuchBench$" {
				return nil, errFilterNoMatch(filter)
			}
			return []BenchmarkMetric{
				{
					Name:        "Schedule128",
					Iterations:  500,
					NsPerOp:     nsPerOp,
					BytesPerOp:  bytesPerOp,
					AllocsPerOp: allocsPerOp,
				},
			}, nil
		},
		gitSHA: func() string { return "deadbeef" },
		now:    func() time.Time { return time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC) },
	}
}

func errFilterNoMatch(filter string) error {
	_, err := runBenchmarks(ilbsim.DefaultPolicy(), filter)
	return err
}

func TestRunBenchmarksRealAndInvalidFilters(t *testing.T) {
	metrics, err := runBenchmarks(ilbsim.DefaultPolicy(), "^Schedule128$")
	if err != nil {
		t.Fatalf("runBenchmarks failed: %v", err)
	}
	if len(metrics) != 1 {
		t.Fatalf("got %d metrics, want 1", len(metrics))
	}
	m := metrics[0]
	if m.Name != "Schedule128" || m.Iterations <= 0 || m.NsPerOp <= 0 {
		t.Fatalf("invalid benchmark metric: %+v", m)
	}

	allMetrics, err := runBenchmarks(ilbsim.DefaultPolicy(), "^Schedule128")
	if err != nil {
		t.Fatalf("runBenchmarks(^Schedule128) failed: %v", err)
	}
	if len(allMetrics) != 2 || allMetrics[1].Name != "Schedule128ToolchainPSI" || allMetrics[1].Iterations <= 0 {
		t.Fatalf("unexpected combined benchmark metrics: %+v", allMetrics)
	}

	for _, badFilter := range []string{"", "   ", "[invalid-regex", "^DoesNotExist$"} {
		if _, err := runBenchmarks(ilbsim.DefaultPolicy(), badFilter); err == nil {
			t.Errorf("expected error for filter %q", badFilter)
		}
	}
}

func TestCLIEndToEndDefaultLedgerAndBaseline(t *testing.T) {
	dir := t.TempDir()
	ledgerPath := filepath.Join(dir, "sub", "experiments.jsonl")

	var stdout, stderr bytes.Buffer
	cfg, err := parseFlags([]string{"--ledger", ledgerPath}, &stderr)
	if err != nil {
		t.Fatalf("parseFlags failed: %v", err)
	}
	if err := runWithDeps(cfg, &stdout, &stderr, stubDeps(100000, 70000, 500)); err != nil {
		t.Fatalf("runWithDeps failed: %v", err)
	}
	if stdout.Len() != 0 {
		t.Fatalf("expected empty stdout when --ledger is set, got %q", stdout.String())
	}
	if !strings.Contains(stderr.String(), "golden=true") ||
		!strings.Contains(stderr.String(), "mean_latency_ms=") ||
		!strings.Contains(stderr.String(), "p95_latency_ms=") ||
		!strings.Contains(stderr.String(), "failure_rate=") ||
		!strings.Contains(stderr.String(), "total_cost=") {
		t.Fatalf("expected telemetry summary on stderr, got %q", stderr.String())
	}

	rec, err := loadBaseline(ledgerPath)
	if err != nil {
		t.Fatalf("loadBaseline on written ledger failed: %v", err)
	}
	if rec.SchemaVersion != ledgerSchemaVersion || rec.GitSHA != "deadbeef" || !rec.Simulation.AllGoldenMatch {
		t.Fatalf("unexpected ledger record: %+v", rec)
	}
	if len(rec.Simulation.Seeds) != ilbsim.SeedCount {
		t.Fatalf("got %d seeds, want %d", len(rec.Simulation.Seeds), ilbsim.SeedCount)
	}

	// Compare against baseline with acceptable latency -> pass.
	stdout.Reset()
	stderr.Reset()
	cfgPass, err := parseFlags([]string{"--baseline", ledgerPath, "--max-latency-regression-pct", "10"}, &stderr)
	if err != nil {
		t.Fatalf("parseFlags failed: %v", err)
	}
	if err := runWithDeps(cfgPass, &stdout, &stderr, stubDeps(105000, 70000, 500)); err != nil {
		t.Fatalf("expected baseline comparison to pass, got %v", err)
	}
	var stdoutRec LedgerRecord
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &stdoutRec); err != nil {
		t.Fatalf("stdout is not valid JSONL record: %v", err)
	}

	// Compare against baseline with excessive latency regression -> fail loudly.
	stdout.Reset()
	stderr.Reset()
	cfgFail, err := parseFlags([]string{"--baseline", ledgerPath, "--max-latency-regression-pct", "5"}, &stderr)
	if err != nil {
		t.Fatalf("parseFlags failed: %v", err)
	}
	err = runWithDeps(cfgFail, &stdout, &stderr, stubDeps(130000, 70000, 500))
	if err == nil || !strings.Contains(err.Error(), "latency regressed") {
		t.Fatalf("expected latency regression error, got %v", err)
	}
}

func TestCLISameFileLedgerAndBaselineDetectsRegression(t *testing.T) {
	dir := t.TempDir()
	ledgerPath := filepath.Join(dir, "experiments.jsonl")

	// Seed the ledger with a fast baseline record.
	var stdout, stderr bytes.Buffer
	cfgSeed, err := parseFlags([]string{"--ledger", ledgerPath}, &stderr)
	if err != nil {
		t.Fatalf("parseFlags failed: %v", err)
	}
	if err := runWithDeps(cfgSeed, &stdout, &stderr, stubDeps(100000, 70000, 500)); err != nil {
		t.Fatalf("seed runWithDeps failed: %v", err)
	}

	// Pass the SAME file to both --ledger and --baseline with a regressed candidate.
	// Baseline must be loaded BEFORE appending the candidate so the regression is caught.
	stdout.Reset()
	stderr.Reset()
	cfgSame, err := parseFlags([]string{
		"--ledger", ledgerPath,
		"--baseline", ledgerPath,
		"--max-latency-regression-pct", "5",
	}, &stderr)
	if err != nil {
		t.Fatalf("parseFlags failed: %v", err)
	}
	err = runWithDeps(cfgSame, &stdout, &stderr, stubDeps(130000, 70000, 500))
	if err == nil || !strings.Contains(err.Error(), "latency regressed") {
		t.Fatalf("expected latency regression error when --ledger == --baseline, got %v", err)
	}

	// Both the baseline record and the new candidate record must be present in the JSONL ledger.
	raw, err := os.ReadFile(ledgerPath)
	if err != nil {
		t.Fatalf("read ledger failed: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(lines) != 2 {
		t.Fatalf("got %d ledger lines, want 2", len(lines))
	}
}

func TestCLIUnreadableBaselineFailsFastWithoutMutatingLedger(t *testing.T) {
	dir := t.TempDir()
	ledgerPath := filepath.Join(dir, "experiments.jsonl")
	missingBaseline := filepath.Join(dir, "does-not-exist.jsonl")

	benchCalled := false
	deps := stubDeps(100000, 70000, 500)
	deps.runBench = func(_ ilb.PolicyConfig, _ string) ([]BenchmarkMetric, error) {
		benchCalled = true
		return nil, nil
	}

	var stdout, stderr bytes.Buffer
	cfg, err := parseFlags([]string{"--ledger", ledgerPath, "--baseline", missingBaseline}, &stderr)
	if err != nil {
		t.Fatalf("parseFlags failed: %v", err)
	}
	if err := runWithDeps(cfg, &stdout, &stderr, deps); err == nil {
		t.Fatal("expected error for unreadable baseline")
	}
	if benchCalled {
		t.Fatal("expected baseline load to fail fast before running benchmarks")
	}
	if _, statErr := os.Stat(ledgerPath); !os.IsNotExist(statErr) {
		t.Fatalf("expected ledger file not to be created on unreadable baseline, statErr=%v", statErr)
	}
}

func TestCLISafetyViolationFailsNonZero(t *testing.T) {
	dir := t.TempDir()
	unsafePolicyPath := filepath.Join(dir, "unsafe.json")
	unsafeJSON := `{
  "ewma_decay": 0.85,
  "peak_decay": 0.95,
  "ucb1_mu": 0.7,
  "discount_gamma": 0.97,
  "weights": {"fit": 0.5, "load": 1, "pressure": 1.5, "latency": 2, "health": 1, "cost": 0.5},
  "psi_limits": {"cpu_avg10": 0, "memory_avg10": 0, "io_avg10": 0},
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
	if err := os.WriteFile(unsafePolicyPath, []byte(unsafeJSON), 0o600); err != nil {
		t.Fatal(err)
	}
	var stdout, stderr bytes.Buffer
	cfg, err := parseFlags([]string{"--policy", unsafePolicyPath}, &stderr)
	if err != nil {
		t.Fatalf("parseFlags failed: %v", err)
	}
	err = runWithDeps(cfg, &stdout, &stderr, stubDeps(100000, 70000, 500))
	if err == nil || !strings.Contains(err.Error(), "safety invariants failed") {
		t.Fatalf("expected safety violation error, got %v", err)
	}
}

func TestParseFlagsErrorsAndInvalidBenchFilter(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if _, err := parseFlags([]string{"extra-pos-arg"}, &stderr); err == nil {
		t.Fatal("expected error for positional argument")
	}
	if _, err := parseFlags([]string{"--max-latency-regression-pct", "-1"}, &stderr); err == nil {
		t.Fatal("expected error for negative threshold")
	}
	if err := run([]string{"--bench-filter", "^NoMatchingBenchmark$"}, &stdout, &stderr); err == nil {
		t.Fatal("expected error for non-matching benchmark filter")
	}
	if _, err := parseFlags([]string{"--max-degraded-ratio-regression", "-0.01"}, &stderr); err == nil {
		t.Fatal("expected error for negative degraded ratio threshold")
	}
	if _, err := parseFlags([]string{"--max-recovery-reentries-drop", "-1"}, &stderr); err == nil {
		t.Fatal("expected error for negative recovery reentries drop threshold")
	}
	if _, err := parseFlags([]string{"--max-cost-regression-pct", "-1"}, &stderr); err == nil {
		t.Fatal("expected error for negative cost threshold")
	}
}

func TestCLIControlPlaneConfigWritesTelemetryAndScenarios(t *testing.T) {
	dir := t.TempDir()
	ledgerPath := filepath.Join(dir, "control-plane.jsonl")
	cpPath := filepath.Join("..", "..", "configs", "control-plane.json")

	var stdout, stderr bytes.Buffer
	cfg, err := parseFlags([]string{"--policy", cpPath, "--ledger", ledgerPath}, &stderr)
	if err != nil {
		t.Fatalf("parseFlags failed: %v", err)
	}
	_ = runWithDeps(cfg, &stdout, &stderr, stubDeps(100000, 70000, 500))

	rec, err := loadBaseline(ledgerPath)
	if err != nil {
		t.Fatalf("loadBaseline on control-plane ledger failed: %v", err)
	}
	if !strings.HasSuffix(rec.PolicySource, "configs/control-plane.json") {
		t.Fatalf("unexpected policy_source: %q", rec.PolicySource)
	}
	if rec.Simulation.TotalSafetyViolations != 0 {
		t.Fatalf("expected 0 safety violations, got %d", rec.Simulation.TotalSafetyViolations)
	}
	if rec.Simulation.MeanLatencyMs <= 0 || rec.Simulation.P95LatencyMs <= 0 || rec.Simulation.FailureRate <= 0 || rec.Simulation.TotalCost <= 0 {
		t.Fatalf("expected populated telemetry fields, got %+v", rec.Simulation)
	}
	if len(rec.Simulation.Scenarios) != 2 || len(rec.Simulation.ScenarioViolations) != 0 {
		t.Fatalf("expected 2 clean scenarios, got %+v (violations=%v)", rec.Simulation.Scenarios, rec.Simulation.ScenarioViolations)
	}
}

func TestLedgerRecordIncludesOutcomeTelemetryAndObjectiveScore(t *testing.T) {
	var stdout, stderr bytes.Buffer
	cfg, err := parseFlags(nil, &stderr)
	if err != nil {
		t.Fatalf("parseFlags failed: %v", err)
	}
	if err := runWithDeps(cfg, &stdout, &stderr, stubDeps(100000, 70000, 500)); err != nil {
		t.Fatalf("runWithDeps failed: %v", err)
	}
	var rec LedgerRecord
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &rec); err != nil {
		t.Fatalf("unmarshal stdout record failed: %v", err)
	}
	if rec.Simulation.MeanLatencyMs <= 0 || rec.Simulation.P95LatencyMs <= 0 || rec.Simulation.FailureRate <= 0 || rec.Simulation.TotalCost <= 0 || rec.Simulation.ObjectiveScore <= 0 {
		t.Fatalf("expected positive telemetry and objective score, got %+v", rec.Simulation)
	}
	for _, sr := range rec.Simulation.Seeds {
		if sr.MeanLatencyMs <= 0 || sr.P95LatencyMs <= 0 || sr.TotalCost <= 0 || sr.ObjectiveScore <= 0 {
			t.Fatalf("seed %d missing telemetry/score: %+v", sr.Seed, sr)
		}
	}
}
