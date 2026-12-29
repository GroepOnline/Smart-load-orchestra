package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbopt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbsim"
)

type optimizeConfig struct {
	policyPath    string
	benchFilter   string
	ledgerPath    string
	outputPath    string
	iterations    int
	iterationsSet bool
	seed          uint64
	seedSet       bool
	stepScale     float64
	stepScaleSet  bool
	thresholds    CompareThresholds
	objective     objectiveOverrides
}

func parseOptimizeFlags(args []string, stderr io.Writer) (optimizeConfig, error) {
	fs := flag.NewFlagSet("ilb-autoresearch optimize", flag.ContinueOnError)
	fs.SetOutput(stderr)

	defaults := ilbopt.DefaultConfig()
	var cfg optimizeConfig
	fs.StringVar(&cfg.policyPath, "policy", "", "path to JSON/YAML PolicyConfig or control-plane.json (defaults to standard policy)")
	fs.StringVar(&cfg.benchFilter, "bench-filter", "^Schedule128", "regex selecting in-process benchmarks for candidate verification")
	fs.StringVar(&cfg.ledgerPath, "ledger", "", "append JSONL iteration records to file path instead of stdout")
	fs.StringVar(&cfg.outputPath, "output", "", "write best verified candidate policy JSON to file path")
	fs.IntVar(&cfg.iterations, "iterations", defaults.Iterations, "number of bounded policy mutation iterations")
	fs.Uint64Var(&cfg.seed, "seed", defaults.Seed, "deterministic ChaCha8 RNG seed for candidate search")
	fs.Float64Var(&cfg.stepScale, "step-scale", defaults.StepScale, "relative mutation step scale in (0, 1]")
	registerThresholdFlags(fs, &cfg.thresholds, true)
	registerObjectiveFlags(fs, &cfg.objective)

	if err := fs.Parse(args); err != nil {
		return optimizeConfig{}, err
	}
	if fs.NArg() != 0 {
		return optimizeConfig{}, fmt.Errorf("unexpected positional arguments: %v", fs.Args())
	}
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "iterations":
			cfg.iterationsSet = true
		case "seed":
			cfg.seedSet = true
		case "step-scale":
			cfg.stepScaleSet = true
		}
	})
	if cfg.iterations < 0 {
		return optimizeConfig{}, fmt.Errorf("iterations must be >= 0")
	}
	if cfg.stepScale <= 0 || cfg.stepScale > 1 {
		return optimizeConfig{}, fmt.Errorf("step-scale must be in (0, 1]")
	}
	if err := validateThresholds(cfg.thresholds); err != nil {
		return optimizeConfig{}, err
	}
	return cfg, nil
}

func buildBaselineArtifacts(
	initial ilb.PolicyConfig,
	policySource, gitSHA string,
	cfg optimizeConfig,
	obj ilbopt.ObjectiveConfig,
	deps runtimeDeps,
) (ilbopt.Evaluation, LedgerRecord, string, []BenchmarkMetric, error) {
	baseDigest, err := policyDigest(initial)
	if err != nil {
		return ilbopt.Evaluation{}, LedgerRecord{}, "", nil, err
	}
	baseEval, err := ilbopt.Evaluate(initial, obj)
	if err != nil {
		return ilbopt.Evaluation{}, LedgerRecord{}, "", nil, fmt.Errorf("baseline evaluation failed: %w", err)
	}
	baseBench, err := deps.runBench(initial, cfg.benchFilter)
	if err != nil {
		return ilbopt.Evaluation{}, LedgerRecord{}, "", nil, err
	}
	if len(baseBench) == 0 {
		return ilbopt.Evaluation{}, LedgerRecord{}, "", nil, fmt.Errorf("benchmark execution returned empty results")
	}
	baseReport := buildSimulationReport(baseEval.Suite, baseEval.Scenarios, obj)
	goos, goarch := effectivePlatform(deps)
	rec := newLedgerRecord(gitSHA, deps.now(), policySource, baseDigest, baseReport, baseBench)
	rec.GOOS = goos
	rec.GOARCH = goarch
	if failures := evaluateGates(cliConfig{}, rec, nil); len(failures) > 0 {
		return ilbopt.Evaluation{}, LedgerRecord{}, "", nil, fmt.Errorf("baseline gate failed:\n- %s", strings.Join(failures, "\n- "))
	}
	return baseEval, rec, baseDigest, baseBench, nil
}

func writeOptimizeHistory(
	cfg optimizeConfig,
	obj ilbopt.ObjectiveConfig,
	stdout io.Writer,
	gitSHA, policySource string,
	deps runtimeDeps,
	history []ilbopt.IterationResult,
	benchByDigest map[string][]BenchmarkMetric,
) error {
	goos, goarch := effectivePlatform(deps)
	for _, item := range history {
		dig, err := policyDigest(item.Policy)
		if err != nil {
			return err
		}
		var benches []BenchmarkMetric
		if item.Decision == ilbopt.DecisionRevert {
			benches = []BenchmarkMetric{}
		} else {
			var ok bool
			benches, ok = benchByDigest[dig]
			if !ok {
				benches, err = deps.runBench(item.Policy, cfg.benchFilter)
				if err != nil {
					return err
				}
				if len(benches) == 0 {
					return fmt.Errorf("benchmark execution returned empty results")
				}
				benchByDigest[dig] = benches
			}
		}
		simRep := buildSimulationReport(item.Suite, item.Scenarios, obj)
		rec := newLedgerRecord(gitSHA, deps.now(), policySource, dig, simRep, benches)
		rec.GOOS = goos
		rec.GOARCH = goarch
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

func buildOptimizeConfig(cfg optimizeConfig) (ilbopt.Config, error) {
	optCfg, err := resolveOptimizerConfig(cfg.objective)
	if err != nil {
		return ilbopt.Config{}, err
	}
	if cfg.iterationsSet {
		optCfg.Iterations = cfg.iterations
	}
	if cfg.seedSet {
		optCfg.Seed = cfg.seed
	}
	if cfg.stepScaleSet {
		optCfg.StepScale = cfg.stepScale
	}
	if err := optCfg.Validate(); err != nil {
		return ilbopt.Config{}, err
	}
	return optCfg, nil
}

func canonicalFilePath(p string) string {
	abs, err := filepath.Abs(p)
	if err != nil {
		abs = filepath.Clean(p)
	}
	if resolved, err := filepath.EvalSymlinks(abs); err == nil {
		return resolved
	}
	if resolvedDir, err := filepath.EvalSymlinks(filepath.Dir(abs)); err == nil {
		return filepath.Join(resolvedDir, filepath.Base(abs))
	}
	return abs
}

func sameFilePath(a, b string) bool {
	if strings.TrimSpace(a) == "" || strings.TrimSpace(b) == "" {
		return false
	}
	if canonicalFilePath(a) == canonicalFilePath(b) {
		return true
	}
	infoA, errA := os.Stat(a)
	infoB, errB := os.Stat(b)
	return errA == nil && errB == nil && os.SameFile(infoA, infoB)
}

func runOptimizeWithDeps(cfg optimizeConfig, stdout, stderr io.Writer, deps runtimeDeps) error {
	if sameFilePath(cfg.outputPath, cfg.ledgerPath) {
		return fmt.Errorf("--output and --ledger must not resolve to the same file (%s)", cfg.outputPath)
	}
	initial, policySource, err := loadPolicy(cfg.policyPath)
	if err != nil {
		return err
	}
	optCfg, err := buildOptimizeConfig(cfg)
	if err != nil {
		return err
	}
	if err := optCfg.Bounds.ValidatePolicy(initial); err != nil {
		return fmt.Errorf("initial policy outside search bounds: %w", err)
	}

	gitSHA := deps.gitSHA()
	goos, goarch := effectivePlatform(deps)
	baseEval, baselineRec, baseDigest, baseBench, err := buildBaselineArtifacts(initial, policySource, gitSHA, cfg, optCfg.Objective, deps)
	if err != nil {
		return err
	}
	candBenchByDigest := map[string][]BenchmarkMetric{baseDigest: baseBench}

	optCfg.Baseline = &baseEval
	optCfg.VerifyCandidate = func(pol ilb.PolicyConfig, suite ilbsim.SuiteResult, scenarios []ilbsim.ScenarioResult) error {
		dig, dErr := policyDigest(pol)
		if dErr != nil {
			return dErr
		}
		benches, ok := candBenchByDigest[dig]
		if !ok {
			var bErr error
			benches, bErr = deps.runBench(pol, cfg.benchFilter)
			if bErr != nil {
				return bErr
			}
			if len(benches) == 0 {
				return fmt.Errorf("benchmark execution returned empty results")
			}
			candBenchByDigest[dig] = benches
		}
		simRep := buildSimulationReport(suite, scenarios, optCfg.Objective)
		candRec := newLedgerRecord(gitSHA, deps.now(), policySource, dig, simRep, benches)
		candRec.GOOS = goos
		candRec.GOARCH = goarch
		if failures := compareRecords(baselineRec, candRec, cfg.thresholds); len(failures) > 0 {
			return fmt.Errorf("%s", strings.Join(failures, "; "))
		}
		return nil
	}

	res, err := ilbopt.Optimize(initial, optCfg)
	if err != nil {
		return err
	}
	if strings.TrimSpace(cfg.outputPath) != "" {
		if err := writePolicyJSON(cfg.outputPath, res.Best.Policy); err != nil {
			return err
		}
	}
	if err := writeOptimizeHistory(cfg, optCfg.Objective, stdout, gitSHA, policySource, deps, res.History, candBenchByDigest); err != nil {
		return err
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
