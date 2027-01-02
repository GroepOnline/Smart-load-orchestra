package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbopt"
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

	rec, err := loadBaselineForPlatform(ledgerPath, runtime.GOOS, runtime.GOARCH)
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
	if _, err := parseFlags([]string{"--ledger", "a.jsonl", "--rolling-ledger", "b.jsonl"}, &stderr); err == nil {
		t.Fatal("expected error when combining --ledger and --rolling-ledger")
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

func TestCLIDeterministicOnlyMode(t *testing.T) {
	dir := t.TempDir()
	basePath := filepath.Join(dir, "baseline.jsonl")

	var stdout, stderr bytes.Buffer
	seedCfg, err := parseFlags([]string{"--ledger", basePath}, &stderr)
	if err != nil {
		t.Fatalf("parseFlags failed: %v", err)
	}
	if err := runWithDeps(seedCfg, &stdout, &stderr, stubDeps(100000, 70000, 500)); err != nil {
		t.Fatalf("seed runWithDeps failed: %v", err)
	}

	// Huge latency regression is ignored in --deterministic-only mode.
	stdout.Reset()
	stderr.Reset()
	detPassCfg, err := parseFlags([]string{"--deterministic-only", "--baseline", basePath}, &stderr)
	if err != nil {
		t.Fatalf("parseFlags failed: %v", err)
	}
	if err := runWithDeps(detPassCfg, &stdout, &stderr, stubDeps(900000, 70000, 500)); err != nil {
		t.Fatalf("expected --deterministic-only to ignore latency regression, got %v", err)
	}

	// Allocation regression still fails in --deterministic-only mode.
	stdout.Reset()
	stderr.Reset()
	if err := runWithDeps(detPassCfg, &stdout, &stderr, stubDeps(900000, 70000, 600)); err == nil || !strings.Contains(err.Error(), "allocs regressed") {
		t.Fatalf("expected allocs regression error in --deterministic-only mode, got %v", err)
	}
}

func TestCLIRollingLedgerFallbackAndAppend(t *testing.T) {
	dir := t.TempDir()
	seedPath := filepath.Join(dir, "seed.jsonl")
	rollingPath := filepath.Join(dir, "rolling.jsonl")

	// Seed multi-arch baseline file with both amd64 and arm64 records.
	var stdout, stderr bytes.Buffer
	seedCfg, err := parseFlags([]string{"--ledger", seedPath}, &stderr)
	if err != nil {
		t.Fatalf("parseFlags failed: %v", err)
	}
	amdDeps := stubDeps(200000, 21760, 2)
	amdDeps.goos, amdDeps.goarch = "linux", "amd64"
	if err := runWithDeps(seedCfg, &stdout, &stderr, amdDeps); err != nil {
		t.Fatalf("seed amd64 failed: %v", err)
	}
	armDeps := stubDeps(300000, 21760, 2)
	armDeps.goos, armDeps.goarch = "linux", "arm64"
	if err := runWithDeps(seedCfg, &stdout, &stderr, armDeps); err != nil {
		t.Fatalf("seed arm64 failed: %v", err)
	}

	// Run 1: rolling ledger does not exist -> falls back to seed arm64 (300000 ns/op), writes 150000 ns/op.
	stdout.Reset()
	stderr.Reset()
	rollCfg, err := parseFlags([]string{
		"--rolling-ledger", rollingPath,
		"--baseline", seedPath,
		"--max-latency-regression-pct", "10",
	}, &stderr)
	if err != nil {
		t.Fatalf("parseFlags failed: %v", err)
	}
	armRun1 := stubDeps(150000, 21760, 2)
	armRun1.goos, armRun1.goarch = "linux", "arm64"
	if err := runWithDeps(rollCfg, &stdout, &stderr, armRun1); err != nil {
		t.Fatalf("rolling run 1 failed: %v", err)
	}

	// Run 2: rolling ledger now exists with 150000 ns/op -> 200000 ns/op (+33%) must fail
	// even though 200000 < seed 300000, proving rolling ledger took precedence over seed.
	// Failed runs must NOT be appended to the rolling ledger so regressed results never become baseline.
	stdout.Reset()
	stderr.Reset()
	armRun2 := stubDeps(200000, 21760, 2)
	armRun2.goos, armRun2.goarch = "linux", "arm64"
	err = runWithDeps(rollCfg, &stdout, &stderr, armRun2)
	if err == nil || !strings.Contains(err.Error(), "latency regressed") {
		t.Fatalf("expected latency regression against rolling ledger, got %v", err)
	}

	raw, err := os.ReadFile(rollingPath)
	if err != nil {
		t.Fatalf("read rolling ledger: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(lines) != 1 {
		t.Fatalf("got %d rolling ledger lines after failed run, want 1", len(lines))
	}

	// Run 3: 175000 ns/op (+16.7% vs 150000) must still fail, proving Run 2's 200000 did not become baseline.
	stdout.Reset()
	stderr.Reset()
	armRun3 := stubDeps(175000, 21760, 2)
	armRun3.goos, armRun3.goarch = "linux", "arm64"
	if err := runWithDeps(rollCfg, &stdout, &stderr, armRun3); err == nil || !strings.Contains(err.Error(), "latency regressed") {
		t.Fatalf("expected latency regression against preserved 150000 baseline, got %v", err)
	}

	// Run 4: passing run (155000 ns/op, +3.3% vs 150000) succeeds and appends to rolling ledger.
	stdout.Reset()
	stderr.Reset()
	armRun4 := stubDeps(155000, 21760, 2)
	armRun4.goos, armRun4.goarch = "linux", "arm64"
	if err := runWithDeps(rollCfg, &stdout, &stderr, armRun4); err != nil {
		t.Fatalf("rolling run 4 failed: %v", err)
	}
	raw, err = os.ReadFile(rollingPath)
	if err != nil {
		t.Fatalf("read rolling ledger after pass: %v", err)
	}
	lines = strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(lines) != 2 {
		t.Fatalf("got %d rolling ledger lines after passing run, want 2", len(lines))
	}
}

func TestCLIRollingLedgerSupersededByNewerBaseline(t *testing.T) {
	dir := t.TempDir()
	seedPath := filepath.Join(dir, "seed.jsonl")
	rollingPath := filepath.Join(dir, "rolling.jsonl")

	var stdout, stderr bytes.Buffer
	// Write an older rolling ledger record (2026-12-31) with tighter 150000 ns/op.
	oldRollingCfg, err := parseFlags([]string{"--ledger", rollingPath}, &stderr)
	if err != nil {
		t.Fatalf("parseFlags old rolling: %v", err)
	}
	oldDeps := stubDeps(150000, 21760, 2)
	oldDeps.goos, oldDeps.goarch = "linux", "amd64"
	oldDeps.now = func() time.Time { return time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC) }
	if err := runWithDeps(oldRollingCfg, &stdout, &stderr, oldDeps); err != nil {
		t.Fatalf("seed old rolling failed: %v", err)
	}

	// Write a strictly newer reviewed baseline (2027-01-01) with 200000 ns/op.
	stdout.Reset()
	stderr.Reset()
	newSeedCfg, err := parseFlags([]string{"--ledger", seedPath}, &stderr)
	if err != nil {
		t.Fatalf("parseFlags new seed: %v", err)
	}
	newSeedDeps := stubDeps(200000, 21760, 2)
	newSeedDeps.goos, newSeedDeps.goarch = "linux", "amd64"
	newSeedDeps.now = func() time.Time { return time.Date(2027, 1, 1, 23, 55, 0, 0, time.UTC) }
	if err := runWithDeps(newSeedCfg, &stdout, &stderr, newSeedDeps); err != nil {
		t.Fatalf("seed new baseline failed: %v", err)
	}

	// Candidate at 195000 ns/op would fail vs stale 150000 rolling ledger (+30%),
	// but passes because the strictly newer reviewed baseline (200000) supersedes it.
	stdout.Reset()
	stderr.Reset()
	rollCfg, err := parseFlags([]string{
		"--rolling-ledger", rollingPath,
		"--baseline", seedPath,
		"--max-latency-regression-pct", "10",
	}, &stderr)
	if err != nil {
		t.Fatalf("parseFlags rollCfg: %v", err)
	}
	candDeps := stubDeps(195000, 21760, 2)
	candDeps.goos, candDeps.goarch = "linux", "amd64"
	candDeps.now = func() time.Time { return time.Date(2027, 1, 2, 3, 0, 0, 0, time.UTC) }
	if err := runWithDeps(rollCfg, &stdout, &stderr, candDeps); err != nil {
		t.Fatalf("expected newer baseline to supersede stale rolling ledger, got: %v", err)
	}
}

func TestCLIRollingLedgerFallsBackToBaselineWhenPlatformMissing(t *testing.T) {
	dir := t.TempDir()
	seedPath := filepath.Join(dir, "seed.jsonl")
	rollingPath := filepath.Join(dir, "rolling.jsonl")

	var stdout, stderr bytes.Buffer
	seedCfg, err := parseFlags([]string{"--ledger", seedPath}, &stderr)
	if err != nil {
		t.Fatalf("parseFlags failed: %v", err)
	}
	amdSeed := stubDeps(200000, 21760, 2)
	amdSeed.goos, amdSeed.goarch = "linux", "amd64"
	if err := runWithDeps(seedCfg, &stdout, &stderr, amdSeed); err != nil {
		t.Fatalf("seed amd64 failed: %v", err)
	}
	armSeed := stubDeps(300000, 21760, 2)
	armSeed.goos, armSeed.goarch = "linux", "arm64"
	if err := runWithDeps(seedCfg, &stdout, &stderr, armSeed); err != nil {
		t.Fatalf("seed arm64 failed: %v", err)
	}

	// Pre-populate rolling ledger with ONLY linux/amd64 records.
	rollOnlyAMDCfg, err := parseFlags([]string{"--ledger", rollingPath}, &stderr)
	if err != nil {
		t.Fatalf("parseFlags failed: %v", err)
	}
	if err := runWithDeps(rollOnlyAMDCfg, &stdout, &stderr, amdSeed); err != nil {
		t.Fatalf("seed rolling amd64 failed: %v", err)
	}

	// First linux/arm64 run with existing amd64-only rolling ledger must fall back to --baseline.
	stdout.Reset()
	stderr.Reset()
	rollCfg, err := parseFlags([]string{
		"--rolling-ledger", rollingPath,
		"--baseline", seedPath,
		"--max-latency-regression-pct", "10",
	}, &stderr)
	if err != nil {
		t.Fatalf("parseFlags failed: %v", err)
	}
	armRun := stubDeps(290000, 21760, 2)
	armRun.goos, armRun.goarch = "linux", "arm64"
	if err := runWithDeps(rollCfg, &stdout, &stderr, armRun); err != nil {
		t.Fatalf("expected arm64 run to fall back to --baseline, got %v", err)
	}

	gotARM, err := loadBaselineForPlatform(rollingPath, "linux", "arm64")
	if err != nil {
		t.Fatalf("expected arm64 record appended to rolling ledger, got %v", err)
	}
	if gotARM.Benchmarks[0].NsPerOp != 290000 {
		t.Fatalf("got NsPerOp=%d, want 290000", gotARM.Benchmarks[0].NsPerOp)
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

	rec, err := loadBaselineForPlatform(ledgerPath, runtime.GOOS, runtime.GOARCH)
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

func TestCommittedBaselineMatchesDefaultAndPassesControlPlane(t *testing.T) {
	basePath := filepath.Join("..", "..", "configs", "ilb-autoresearch-baseline.jsonl")
	cpPath := filepath.Join("..", "..", "configs", "control-plane.json")

	suite, err := ilbsim.RunAll(ilbsim.DefaultPolicy())
	if err != nil {
		t.Fatalf("RunAll(DefaultPolicy) failed: %v", err)
	}
	scenarios, err := ilbsim.RunScenarios(ilbsim.DefaultPolicy())
	if err != nil {
		t.Fatalf("RunScenarios(DefaultPolicy) failed: %v", err)
	}
	wantSim := buildSimulationReport(suite, scenarios, ilbopt.DefaultConfig().Objective)

	for _, arch := range []string{"amd64", "arm64"} {
		base, err := loadBaselineForPlatform(basePath, "linux", arch)
		if err != nil {
			t.Fatalf("loadBaselineForPlatform(linux/%s) failed: %v", arch, err)
		}
		if base.Simulation.P95LatencyMs != wantSim.P95LatencyMs {
			t.Errorf("linux/%s baseline p95_latency_ms = %v, want %v", arch, base.Simulation.P95LatencyMs, wantSim.P95LatencyMs)
		}
		if base.Simulation.ObjectiveScore != wantSim.ObjectiveScore {
			t.Errorf("linux/%s baseline objective_score = %v, want %v", arch, base.Simulation.ObjectiveScore, wantSim.ObjectiveScore)
		}
		if base.Simulation.Objective == nil {
			t.Errorf("linux/%s baseline missing simulation.objective", arch)
		}
		for i, sr := range base.Simulation.Seeds {
			if sr.ObjectiveScore != wantSim.Seeds[i].ObjectiveScore {
				t.Errorf("linux/%s seed %d objective_score = %v, want %v", arch, sr.Seed, sr.ObjectiveScore, wantSim.Seeds[i].ObjectiveScore)
			}
		}
	}

	var stdout, stderr bytes.Buffer
	cfg, err := parseFlags([]string{"--policy", cpPath, "--baseline", basePath, "--deterministic-only"}, &stderr)
	if err != nil {
		t.Fatalf("parseFlags failed: %v", err)
	}
	deps := runtimeDeps{
		runBench: func(_ ilb.PolicyConfig, _ string) ([]BenchmarkMetric, error) {
			return []BenchmarkMetric{
				{Name: "Schedule128", Iterations: 1000, NsPerOp: 100000, BytesPerOp: 21760, AllocsPerOp: 2},
				{Name: "Schedule128ToolchainPSI", Iterations: 1000, NsPerOp: 200000, BytesPerOp: 24512, AllocsPerOp: 5},
			}, nil
		},
		gitSHA: func() string { return "deadbeef" },
		now:    func() time.Time { return time.Date(2026, 12, 29, 0, 0, 0, 0, time.UTC) },
		goos:   "linux",
		goarch: "amd64",
	}
	if err := runWithDeps(cfg, &stdout, &stderr, deps); err != nil {
		t.Fatalf("control-plane.json failed against committed baseline: %v", err)
	}
	var rec LedgerRecord
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &rec); err != nil {
		t.Fatalf("unmarshal stdout record failed: %v", err)
	}
	if !rec.Simulation.AllGoldenMatch {
		t.Fatalf("expected control-plane.json AllGoldenMatch=true, got false")
	}
	if rec.Simulation.P95LatencyMs != wantSim.P95LatencyMs {
		t.Fatalf("control-plane.json p95_latency_ms = %v, want %v", rec.Simulation.P95LatencyMs, wantSim.P95LatencyMs)
	}
}
