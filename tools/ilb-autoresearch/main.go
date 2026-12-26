package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"runtime"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbsim"
)

type cliConfig struct {
	policyPath        string
	benchFilter       string
	ledgerPath        string
	rollingLedgerPath string
	baselinePath      string
	checkGolden       bool
	checkGoldenSet    bool
	thresholds        CompareThresholds
}

type runtimeDeps struct {
	runBench func(policy ilb.PolicyConfig, filter string) ([]BenchmarkMetric, error)
	gitSHA   func() string
	now      func() time.Time
	goos     string
	goarch   string
}

func defaultDeps() runtimeDeps {
	return runtimeDeps{
		runBench: runBenchmarks,
		gitSHA:   resolveGitSHA,
		now:      func() time.Time { return time.Now().UTC() },
		goos:     runtime.GOOS,
		goarch:   runtime.GOARCH,
	}
}

func parseFlags(args []string, stderr io.Writer) (cliConfig, error) {
	fs := flag.NewFlagSet("ilb-autoresearch", flag.ContinueOnError)
	fs.SetOutput(stderr)

	var cfg cliConfig
	fs.StringVar(&cfg.policyPath, "policy", "", "path to JSON or YAML PolicyConfig file (defaults to standard policy)")
	fs.StringVar(&cfg.benchFilter, "bench-filter", "^Schedule128", "regex selecting in-process benchmarks to execute")
	fs.StringVar(&cfg.ledgerPath, "ledger", "", "append JSONL experiment record to file path instead of stdout")
	fs.StringVar(&cfg.rollingLedgerPath, "rolling-ledger", "", "compare against latest matching-arch record in this JSONL ledger (falling back to --baseline if absent) and append the new record on pass")
	fs.StringVar(&cfg.baselinePath, "baseline", "", "path to baseline JSON record or JSONL ledger for regression comparison")
	fs.Float64Var(&cfg.thresholds.MaxLatencyRegressionPct, "max-latency-regression-pct", 10.0, "maximum allowed ns/op regression percentage vs baseline")
	fs.Float64Var(&cfg.thresholds.MaxAllocsRegressionPct, "max-allocs-regression-pct", 5.0, "maximum allowed allocs/op regression percentage vs baseline")
	fs.Float64Var(&cfg.thresholds.MaxBytesRegressionPct, "max-bytes-regression-pct", 5.0, "maximum allowed B/op regression percentage vs baseline")
	fs.Float64Var(&cfg.thresholds.MaxDegradedRatioRegression, "max-degraded-ratio-regression", 0.02, "maximum allowed absolute increase in mean degraded ratio vs baseline")
	fs.IntVar(&cfg.thresholds.MaxRecoveryReentriesDrop, "max-recovery-reentries-drop", 0, "maximum allowed drop in min recovery re-entries vs baseline")
	fs.Float64Var(&cfg.thresholds.MaxSimMeanLatencyRegressionPct, "max-sim-mean-latency-regression-pct", 5.0, "maximum allowed simulated mean latency regression percentage vs baseline")
	fs.Float64Var(&cfg.thresholds.MaxSimP95LatencyRegressionPct, "max-sim-p95-latency-regression-pct", 5.0, "maximum allowed simulated p95 latency regression percentage vs baseline")
	fs.Float64Var(&cfg.thresholds.MaxFailureRateRegression, "max-failure-rate-regression", 0.01, "maximum allowed absolute increase in simulated failure rate vs baseline")
	fs.Float64Var(&cfg.thresholds.MaxCostRegressionPct, "max-cost-regression-pct", 5.0, "maximum allowed simulated total cost regression percentage vs baseline")
	fs.BoolVar(&cfg.thresholds.AllowDigestDrift, "allow-digest-drift", false, "allow seed digest changes when comparing against a baseline")
	fs.BoolVar(&cfg.thresholds.SkipLatencyCheck, "deterministic-only", false, "PR mode: skip ns/op latency checks while enforcing invariants, digests, allocs/op, and B/op")
	fs.BoolVar(&cfg.checkGolden, "check-golden", false, "fail if any seed digest differs from goldenDigests (default true when --policy is omitted)")

	if err := fs.Parse(args); err != nil {
		return cliConfig{}, err
	}
	if fs.NArg() != 0 {
		return cliConfig{}, fmt.Errorf("unexpected positional arguments: %v", fs.Args())
	}
	if strings.TrimSpace(cfg.ledgerPath) != "" && strings.TrimSpace(cfg.rollingLedgerPath) != "" {
		return cliConfig{}, fmt.Errorf("--ledger and --rolling-ledger cannot be combined")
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

func validateThresholds(th CompareThresholds) error {
	if th.MaxLatencyRegressionPct < 0 || th.MaxAllocsRegressionPct < 0 || th.MaxBytesRegressionPct < 0 ||
		th.MaxDegradedRatioRegression < 0 || th.MaxRecoveryReentriesDrop < 0 ||
		th.MaxSimMeanLatencyRegressionPct < 0 || th.MaxSimP95LatencyRegressionPct < 0 ||
		th.MaxFailureRateRegression < 0 || th.MaxCostRegressionPct < 0 {
		return fmt.Errorf("regression thresholds must be >= 0")
	}
	return nil
}

func run(args []string, stdout, stderr io.Writer) error {
	cfg, err := parseFlags(args, stderr)
	if err != nil {
		return err
	}
	return runWithDeps(cfg, stdout, stderr, defaultDeps())
}

func effectivePlatform(deps runtimeDeps) (string, string) {
	goos := strings.TrimSpace(deps.goos)
	if goos == "" {
		goos = runtime.GOOS
	}
	goarch := strings.TrimSpace(deps.goarch)
	if goarch == "" {
		goarch = runtime.GOARCH
	}
	return goos, goarch
}

func resolveBaseline(cfg cliConfig, goos, goarch string) (*LedgerRecord, error) {
	rolling := strings.TrimSpace(cfg.rollingLedgerPath)
	fallback := strings.TrimSpace(cfg.baselinePath)
	if rolling != "" {
		if _, err := os.Stat(rolling); err == nil {
			base, loadErr := loadBaselineForPlatform(rolling, goos, goarch)
			if loadErr == nil {
				return &base, nil
			}
			if fallback == "" || !errors.Is(loadErr, errNoMatchingPlatformBaseline) {
				return nil, loadErr
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("stat rolling ledger %s: %w", rolling, err)
		}
	}
	if fallback != "" {
		base, loadErr := loadBaselineForPlatform(fallback, goos, goarch)
		if loadErr != nil {
			return nil, loadErr
		}
		return &base, nil
	}
	return nil, nil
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
	goos, goarch := effectivePlatform(deps)
	baseline, err := resolveBaseline(cfg, goos, goarch)
	if err != nil {
		return err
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
	simReport := buildSimulationReport(suite, scenarios)
	rec := newLedgerRecord(deps.gitSHA(), deps.now(), policySource, polDigest, simReport, benchmarks)
	rec.GOOS = goos
	rec.GOARCH = goarch

	rollingPath := strings.TrimSpace(cfg.rollingLedgerPath)
	if rollingPath == "" {
		if err := writeLedgerRecord(cfg.ledgerPath, stdout, rec); err != nil {
			return err
		}
	}
	writeSummary(stderr, rec)

	if failures := evaluateGates(cfg, rec, baseline); len(failures) > 0 {
		return fmt.Errorf("autoresearch gate failed:\n- %s", strings.Join(failures, "\n- "))
	}
	if rollingPath != "" {
		if err := writeLedgerRecord(rollingPath, stdout, rec); err != nil {
			return err
		}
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
	_, _ = fmt.Fprintf(w, "ilb-autoresearch: policy=%s digest=%s seeds=%d golden=%t safety_violations=%d mean_degraded_ratio=%.4f min_recovery_reentries=%d mean_latency_ms=%.2f p95_latency_ms=%.2f failure_rate=%.4f total_cost=%d scenarios=%d scenario_violations=%d\n",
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
