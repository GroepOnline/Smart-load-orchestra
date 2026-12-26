package main

import (
	"flag"
	"fmt"
	"io"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbopt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbsim"
)

type optimizeConfig struct {
	policyPath  string
	benchFilter string
	ledgerPath  string
	outputPath  string
	iterations  int
	seed        uint64
	stepScale   float64
	thresholds  CompareThresholds
}

func parseOptimizeFlags(args []string, stderr io.Writer) (optimizeConfig, error) {
	fs := flag.NewFlagSet("ilb-autoresearch optimize", flag.ContinueOnError)
	fs.SetOutput(stderr)

	var cfg optimizeConfig
	fs.StringVar(&cfg.policyPath, "policy", "", "path to JSON/YAML PolicyConfig or control-plane.json (defaults to standard policy)")
	fs.StringVar(&cfg.benchFilter, "bench-filter", "^Schedule128", "regex selecting in-process benchmarks for candidate verification")
	fs.StringVar(&cfg.ledgerPath, "ledger", "", "append JSONL iteration records to file path instead of stdout")
	fs.StringVar(&cfg.outputPath, "output", "", "write best verified candidate policy JSON to file path")
	fs.IntVar(&cfg.iterations, "iterations", 20, "number of bounded policy mutation iterations")
	fs.Uint64Var(&cfg.seed, "seed", 1, "deterministic ChaCha8 RNG seed for candidate search")
	fs.Float64Var(&cfg.stepScale, "step-scale", 0.25, "relative mutation step scale in (0, 1]")
	registerThresholdFlags(fs, &cfg.thresholds)

	if err := fs.Parse(args); err != nil {
		return optimizeConfig{}, err
	}
	if fs.NArg() != 0 {
		return optimizeConfig{}, fmt.Errorf("unexpected positional arguments: %v", fs.Args())
	}
	if cfg.iterations < 0 {
		return optimizeConfig{}, fmt.Errorf("iterations must be >= 0")
	}
	if cfg.stepScale <= 0 || cfg.stepScale > 1 {
		return optimizeConfig{}, fmt.Errorf("step-scale must be in (0, 1]")
	}
	if err := validateThresholds(cfg.thresholds); err != nil {
		return optimizeConfig{}, err
	}
	cfg.thresholds.AllowDigestDrift = true
	return cfg, nil
}

func buildBaselineRecord(initial ilb.PolicyConfig, policySource, gitSHA string, cfg optimizeConfig, deps runtimeDeps) (LedgerRecord, string, []BenchmarkMetric, error) {
	baseBench, err := deps.runBench(initial, cfg.benchFilter)
	if err != nil {
		return LedgerRecord{}, "", nil, err
	}
	if len(baseBench) == 0 {
		return LedgerRecord{}, "", nil, fmt.Errorf("benchmark execution returned empty results")
	}
	baseDigest, err := policyDigest(initial)
	if err != nil {
		return LedgerRecord{}, "", nil, err
	}
	baseSuite, err := ilbsim.RunAll(initial)
	if err != nil {
		return LedgerRecord{}, "", nil, fmt.Errorf("baseline simulation failed: %w", err)
	}
	baseExt, err := ilbsim.RunExtendedScenarios(initial)
	if err != nil {
		return LedgerRecord{}, "", nil, fmt.Errorf("baseline extended scenarios failed: %w", err)
	}
	baseReport := buildSimulationReport(baseSuite, ilbsim.CheckExtendedScenarios(baseExt))
	rec := newLedgerRecord(gitSHA, deps.now(), policySource, baseDigest, baseReport, baseBench)
	return rec, baseDigest, baseBench, nil
}

func writeOptimizeHistory(cfg optimizeConfig, stdout io.Writer, gitSHA, policySource string, deps runtimeDeps, history []ilbopt.IterationResult, benchByDigest map[string][]BenchmarkMetric) error {
	for _, item := range history {
		dig, err := policyDigest(item.Policy)
		if err != nil {
			return err
		}
		simRep := buildSimulationReport(item.Suite, ilbsim.CheckExtendedScenarios(item.Extended))
		rec := newLedgerRecord(gitSHA, deps.now(), policySource, dig, simRep, benchByDigest[dig])
		rec.Optimization = &OptimizationMeta{
			Iteration: item.Iteration,
			Decision:  item.Decision,
			Mutation:  item.Mutation,
			Reason:    item.Reason,
			BestScore: item.BestScore,
		}
		if err := writeLedgerRecord(cfg.ledgerPath, stdout, rec); err != nil {
			return err
		}
	}
	return nil
}

func runOptimizeWithDeps(cfg optimizeConfig, stdout, stderr io.Writer, deps runtimeDeps) error {
	initial, policySource, err := loadPolicy(cfg.policyPath)
	if err != nil {
		return err
	}
	gitSHA := deps.gitSHA()
	baselineRec, baseDigest, baseBench, err := buildBaselineRecord(initial, policySource, gitSHA, cfg, deps)
	if err != nil {
		return err
	}
	candBenchByDigest := map[string][]BenchmarkMetric{baseDigest: baseBench}

	optCfg := ilbopt.DefaultConfig()
	optCfg.Iterations = cfg.iterations
	optCfg.Seed = cfg.seed
	optCfg.StepScale = cfg.stepScale
	optCfg.VerifyCandidate = func(pol ilb.PolicyConfig, suite ilbsim.SuiteResult, ext ilbsim.ExtendedScenarioResult) error {
		benches, bErr := deps.runBench(pol, cfg.benchFilter)
		if bErr != nil {
			return bErr
		}
		if len(benches) == 0 {
			return fmt.Errorf("benchmark execution returned empty results")
		}
		dig, dErr := policyDigest(pol)
		if dErr != nil {
			return dErr
		}
		candBenchByDigest[dig] = benches
		simRep := buildSimulationReport(suite, ilbsim.CheckExtendedScenarios(ext))
		candRec := newLedgerRecord(gitSHA, deps.now(), policySource, dig, simRep, benches)
		if failures := compareRecords(baselineRec, candRec, cfg.thresholds); len(failures) > 0 {
			return fmt.Errorf("%s", strings.Join(failures, "; "))
		}
		return nil
	}

	res, err := ilbopt.Optimize(initial, optCfg)
	if err != nil {
		return err
	}
	if err := writeOptimizeHistory(cfg, stdout, gitSHA, policySource, deps, res.History, candBenchByDigest); err != nil {
		return err
	}
	if strings.TrimSpace(cfg.outputPath) != "" {
		if err := writePolicyJSON(cfg.outputPath, res.Best.Policy); err != nil {
			return err
		}
	}
	writeOptimizeSummary(stderr, policySource, res, cfg.outputPath)
	return nil
}

func writeOptimizeSummary(w io.Writer, source string, res ilbopt.Result, outputPath string) {
	_, _ = fmt.Fprintf(w, "ilb-autoresearch optimize: policy=%s iterations=%d kept=%d reverted=%d baseline_score=%.6f best_score=%.6f best_iter=%d\n",
		source,
		len(res.History)-1,
		res.KeptCount,
		res.RevertedCount,
		res.Baseline.ObjectiveScore,
		res.Best.ObjectiveScore,
		res.Best.Iteration,
	)
	if strings.TrimSpace(outputPath) != "" {
		_, _ = fmt.Fprintf(w, "  wrote best policy to %s\n", outputPath)
	}
}
