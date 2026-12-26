package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbopt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbsim"
)

type objectiveOverrides struct {
	optConfigPath      string
	refMeanLatencyMs   float64
	refP95LatencyMs    float64
	refCostPerDecision float64
}

func registerObjectiveFlags(fs *flag.FlagSet, ov *objectiveOverrides) {
	fs.StringVar(&ov.optConfigPath, "opt-config", "", "path to JSON optimizer config overriding default weights, scaling, and bounds")
	fs.Float64Var(&ov.refMeanLatencyMs, "ref-mean-latency-ms", 0, "override objective scaling reference mean latency in ms (> 0)")
	fs.Float64Var(&ov.refP95LatencyMs, "ref-p95-latency-ms", 0, "override objective scaling reference p95 latency in ms (> 0)")
	fs.Float64Var(&ov.refCostPerDecision, "ref-cost-per-decision", 0, "override objective scaling reference cost per decision (> 0)")
}

func resolveOptimizerConfig(ov objectiveOverrides) (ilbopt.Config, error) {
	optCfg := ilbopt.DefaultConfig()
	if strings.TrimSpace(ov.optConfigPath) != "" {
		loaded, err := ilbopt.LoadConfig(ov.optConfigPath)
		if err != nil {
			return ilbopt.Config{}, err
		}
		optCfg = loaded
	}
	if ov.refMeanLatencyMs < 0 || ov.refP95LatencyMs < 0 || ov.refCostPerDecision < 0 {
		return ilbopt.Config{}, fmt.Errorf("objective scaling reference overrides must be > 0 when set")
	}
	if ov.refMeanLatencyMs > 0 {
		optCfg.Objective.Scaling.RefMeanLatencyMs = ov.refMeanLatencyMs
	}
	if ov.refP95LatencyMs > 0 {
		optCfg.Objective.Scaling.RefP95LatencyMs = ov.refP95LatencyMs
	}
	if ov.refCostPerDecision > 0 {
		optCfg.Objective.Scaling.RefCostPerDecision = ov.refCostPerDecision
	}
	if err := optCfg.Validate(); err != nil {
		return ilbopt.Config{}, err
	}
	return optCfg, nil
}

type cliConfig struct {
	policyPath     string
	benchFilter    string
	ledgerPath     string
	baselinePath   string
	checkGolden    bool
	checkGoldenSet bool
	thresholds     CompareThresholds
	objective      objectiveOverrides
}

type runtimeDeps struct {
	runBench func(policy ilb.PolicyConfig, filter string) ([]BenchmarkMetric, error)
	gitSHA   func() string
	now      func() time.Time
}

func defaultDeps() runtimeDeps {
	return runtimeDeps{
		runBench: runBenchmarks,
		gitSHA:   resolveGitSHA,
		now:      func() time.Time { return time.Now().UTC() },
	}
}

func registerThresholdFlags(fs *flag.FlagSet, th *CompareThresholds, defaultAllowDigestDrift bool) {
	fs.Float64Var(&th.MaxLatencyRegressionPct, "max-latency-regression-pct", 10.0, "maximum allowed ns/op regression percentage vs baseline")
	fs.Float64Var(&th.MaxAllocsRegressionPct, "max-allocs-regression-pct", 5.0, "maximum allowed allocs/op regression percentage vs baseline")
	fs.Float64Var(&th.MaxBytesRegressionPct, "max-bytes-regression-pct", 5.0, "maximum allowed B/op regression percentage vs baseline")
	fs.Float64Var(&th.MaxDegradedRatioRegression, "max-degraded-ratio-regression", 0.02, "maximum allowed absolute increase in mean degraded ratio vs baseline")
	fs.IntVar(&th.MaxRecoveryReentriesDrop, "max-recovery-reentries-drop", 0, "maximum allowed drop in min recovery re-entries vs baseline")
	fs.Float64Var(&th.MaxSimMeanLatencyRegressionPct, "max-sim-mean-latency-regression-pct", 5.0, "maximum allowed simulated mean latency regression percentage vs baseline")
	fs.Float64Var(&th.MaxSimP95LatencyRegressionPct, "max-sim-p95-latency-regression-pct", 5.0, "maximum allowed simulated p95 latency regression percentage vs baseline")
	fs.Float64Var(&th.MaxFailureRateRegression, "max-failure-rate-regression", 0.01, "maximum allowed absolute increase in simulated failure rate vs baseline")
	fs.Float64Var(&th.MaxCostRegressionPct, "max-cost-regression-pct", 5.0, "maximum allowed simulated total cost regression percentage vs baseline")
	fs.BoolVar(&th.AllowDigestDrift, "allow-digest-drift", defaultAllowDigestDrift, "allow seed digest changes when comparing against a baseline")
}

func validateThresholds(th CompareThresholds) error {
	if th.MaxLatencyRegressionPct < 0 || th.MaxAllocsRegressionPct < 0 || th.MaxBytesRegressionPct < 0 ||
		th.MaxDegradedRatioRegression < 0 || th.MaxRecoveryReentriesDrop < 0 ||
		th.MaxSimMeanLatencyRegressionPct < 0 || th.MaxSimP95LatencyRegressionPct < 0 ||
		th.MaxFailureRateRegression < 0 || th.MaxCostRegressionPct < 0 {
		return fmt.Errorf("regression thresholds must be >= 0")
	}
	return nil
}

func parseFlags(args []string, stderr io.Writer) (cliConfig, error) {
	fs := flag.NewFlagSet("ilb-autoresearch", flag.ContinueOnError)
	fs.SetOutput(stderr)

	var cfg cliConfig
	fs.StringVar(&cfg.policyPath, "policy", "", "path to JSON or YAML PolicyConfig file (defaults to standard policy)")
	fs.StringVar(&cfg.benchFilter, "bench-filter", "^Schedule128", "regex selecting in-process benchmarks to execute")
	fs.StringVar(&cfg.ledgerPath, "ledger", "", "append JSONL experiment record to file path instead of stdout")
	fs.StringVar(&cfg.baselinePath, "baseline", "", "path to baseline JSON record or JSONL ledger for regression comparison")
	registerThresholdFlags(fs, &cfg.thresholds, false)
	registerObjectiveFlags(fs, &cfg.objective)
	fs.BoolVar(&cfg.checkGolden, "check-golden", false, "fail if any seed digest differs from goldenDigests (default true when --policy is omitted)")

	if err := fs.Parse(args); err != nil {
		return cliConfig{}, err
	}
	if fs.NArg() != 0 {
		return cliConfig{}, fmt.Errorf("unexpected positional arguments: %v", fs.Args())
	}
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "check-golden" {
			cfg.checkGoldenSet = true
		}
	})
	if !cfg.checkGoldenSet && strings.TrimSpace(cfg.policyPath) == "" {
		cfg.checkGolden = true
	}
	if err := validateThresholds(cfg.thresholds); err != nil {
		return cliConfig{}, err
	}
	return cfg, nil
}

func run(args []string, stdout, stderr io.Writer) error {
	if len(args) > 0 && args[0] == "optimize" {
		cfg, err := parseOptimizeFlags(args[1:], stderr)
		if err != nil {
			return err
		}
		return runOptimizeWithDeps(cfg, stdout, stderr, defaultDeps())
	}
	cfg, err := parseFlags(args, stderr)
	if err != nil {
		return err
	}
	return runWithDeps(cfg, stdout, stderr, defaultDeps())
}

func runWithDeps(cfg cliConfig, stdout, stderr io.Writer, deps runtimeDeps) error {
	policy, policySource, err := loadPolicy(cfg.policyPath)
	if err != nil {
		return err
	}
	polDigest, err := policyDigest(policy)
	if err != nil {
		return err
	}
	var baseline *LedgerRecord
	if strings.TrimSpace(cfg.baselinePath) != "" {
		base, loadErr := loadBaseline(cfg.baselinePath)
		if loadErr != nil {
			return loadErr
		}
		baseline = &base
	}
	benchmarks, err := deps.runBench(policy, cfg.benchFilter)
	if err != nil {
		return err
	}
	if len(benchmarks) == 0 {
		return fmt.Errorf("benchmark execution returned empty results")
	}
	suite, err := ilbsim.RunAll(policy)
	if err != nil {
		return fmt.Errorf("simulation failed: %w", err)
	}
	scenarios, err := ilbsim.RunScenarios(policy)
	if err != nil {
		return fmt.Errorf("scenario simulation failed: %w", err)
	}
	optCfg, err := resolveOptimizerConfig(cfg.objective)
	if err != nil {
		return err
	}
	simReport := buildSimulationReport(suite, scenarios, optCfg.Objective)
	rec := newLedgerRecord(deps.gitSHA(), deps.now(), policySource, polDigest, simReport, benchmarks)

	if err := writeLedgerRecord(cfg.ledgerPath, stdout, rec); err != nil {
		return err
	}
	writeSummary(stderr, rec)

	if failures := evaluateGates(cfg, rec, baseline); len(failures) > 0 {
		return fmt.Errorf("autoresearch gate failed:\n- %s", strings.Join(failures, "\n- "))
	}
	return nil
}

func evaluateGates(cfg cliConfig, rec LedgerRecord, baseline *LedgerRecord) []string {
	var failures []string
	simReport := rec.Simulation
	if simReport.TotalSafetyViolations > 0 {
		failures = append(failures, fmt.Sprintf("safety invariants failed: offline=%d psi=%d",
			simReport.TotalOfflineAssigns, simReport.TotalPSIAssigns))
	}
	if len(simReport.InvariantViolations) > 0 {
		failures = append(failures, fmt.Sprintf("simulation invariants failed (%d): %s",
			len(simReport.InvariantViolations), strings.Join(simReport.InvariantViolations, "; ")))
	}
	if len(simReport.ScenarioViolations) > 0 {
		failures = append(failures, fmt.Sprintf("scenario invariants failed (%d): %s",
			len(simReport.ScenarioViolations), strings.Join(simReport.ScenarioViolations, "; ")))
	}
	if cfg.checkGolden && !simReport.AllGoldenMatch {
		failures = append(failures, "seed digests did not match goldenDigests")
	}
	if baseline != nil {
		failures = append(failures, compareRecords(*baseline, rec, cfg.thresholds)...)
	}
	return failures
}

func writeSummary(w io.Writer, rec LedgerRecord) {
	_, _ = fmt.Fprintf(w, "ilb-autoresearch: policy=%s digest=%s seeds=%d golden=%t safety_violations=%d mean_degraded_ratio=%.4f min_recovery_reentries=%d mean_latency_ms=%.2f p95_latency_ms=%.2f failure_rate=%.4f total_cost=%d scenarios=%d scenario_violations=%d score=%.6f\n",
		rec.PolicySource,
		rec.PolicyDigest[:12],
		rec.Simulation.SeedCount,
		rec.Simulation.AllGoldenMatch,
		rec.Simulation.TotalSafetyViolations,
		rec.Simulation.MeanDegradedRatio,
		rec.Simulation.MinRecoveryReentries,
		rec.Simulation.MeanLatencyMs,
		rec.Simulation.P95LatencyMs,
		rec.Simulation.FailureRate,
		rec.Simulation.TotalCost,
		len(rec.Simulation.Scenarios),
		len(rec.Simulation.ScenarioViolations),
		rec.Simulation.ObjectiveScore,
	)
	for _, b := range rec.Benchmarks {
		_, _ = fmt.Fprintf(w, "  bench %s: %d ns/op, %d B/op, %d allocs/op (%d iters)\n",
			b.Name, b.NsPerOp, b.BytesPerOp, b.AllocsPerOp, b.Iterations)
	}
}

func main() {
	if err := run(os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
