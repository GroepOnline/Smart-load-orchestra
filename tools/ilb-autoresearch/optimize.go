package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbopt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbsim"
)

type optimizeConfig struct {
	policyPath       string
	benchFilter      string
	replayBundlePath string
	replayWeight     float64
	ledgerPath       string
	outputPath       string
	submitShadow     shadowSubmitConfig
	iterations       int
	iterationsSet    bool
	seed             uint64
	seedSet          bool
	stepScale        float64
	stepScaleSet     bool
	thresholds       CompareThresholds
	objective        objectiveOverrides
}

func parseOptimizeFlags(args []string, stderr io.Writer) (optimizeConfig, error) {
	fs := flag.NewFlagSet("ilb-autoresearch optimize", flag.ContinueOnError)
	fs.SetOutput(stderr)

	defaults := ilbopt.DefaultConfig()
	var cfg optimizeConfig
	fs.StringVar(&cfg.policyPath, "policy", "", "path to JSON/YAML PolicyConfig or control-plane.json (defaults to standard policy)")
	fs.StringVar(&cfg.benchFilter, "bench-filter", "^Schedule128", "regex selecting in-process benchmarks for candidate verification")
	fs.StringVar(&cfg.replayBundlePath, "replay-bundle", "", "path to anonymized JSONL production telemetry replay bundle")
	fs.Float64Var(&cfg.replayWeight, "replay-weight", 0.5, "composite score blend weight for replay bundle in [0, 1]")
	fs.StringVar(&cfg.ledgerPath, "ledger", "", "append JSONL iteration records to file path instead of stdout")
	fs.StringVar(&cfg.outputPath, "output", "", "write best verified candidate policy JSON to file path")
	fs.StringVar(&cfg.submitShadow.baseURL, "submit-shadow-url", "", "optional Control Plane base URL to submit the best verified policy as a shadow candidate")
	fs.StringVar(&cfg.submitShadow.ifMatch, "submit-if-match", "", "optional If-Match ETag header for shadow submission (auto-fetched when omitted)")
	fs.StringVar(&cfg.submitShadow.bearerToken, "submit-bearer-token", "", "optional Bearer token for Control Plane shadow submission (defaults to SLO_CONTROL_TOKEN env)")
	fs.BoolVar(&cfg.submitShadow.dryRun, "submit-dry-run", false, "submit winning shadow policy with ?dry_run=true")
	fs.Int64Var(&cfg.submitShadow.minObservations, "submit-min-observations", 100, "minimum shadow observations required before promotion")
	fs.Int64Var(&cfg.submitShadow.minObservationWindowS, "submit-min-window-sec", 300, "minimum shadow observation window in seconds before promotion")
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
	bundle *ilbsim.ReplayBundle,
	deps runtimeDeps,
) (ilbopt.Evaluation, LedgerRecord, string, []BenchmarkMetric, error) {
	baseDigest, err := policyDigest(initial)
	if err != nil {
		return ilbopt.Evaluation{}, LedgerRecord{}, "", nil, err
	}
	baseEval, err := ilbopt.EvaluateWithReplay(initial, obj, bundle, cfg.replayWeight)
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
	attachReplayReport(&baseReport, baseEval.Replay, obj, cfg.replayWeight)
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

const maxCanonicalSymlinkHops = 40

func joinReversedSuffix(base string, suffix []string) string {
	parts := make([]string, 0, len(suffix)+1)
	parts = append(parts, base)
	for _, s := range slices.Backward(suffix) {
		parts = append(parts, s)
	}
	return filepath.Join(parts...)
}

func resolveSymlinkStep(abs string) (string, string, bool) {
	cur := abs
	var suffix []string
	for {
		if eval, err := filepath.EvalSymlinks(cur); err == nil {
			return joinReversedSuffix(eval, suffix), "", true
		}
		if target, err := os.Readlink(cur); err == nil {
			if !filepath.IsAbs(target) {
				dir := filepath.Dir(cur)
				if evalDir, dirErr := filepath.EvalSymlinks(dir); dirErr == nil {
					dir = evalDir
				}
				target = filepath.Join(dir, target)
			}
			return "", joinReversedSuffix(filepath.Clean(target), suffix), false
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return abs, "", true
		}
		suffix = append(suffix, filepath.Base(cur))
		cur = parent
	}
}

func canonicalFilePath(p string) string {
	abs, err := filepath.Abs(p)
	if err != nil {
		abs = filepath.Clean(p)
	}
	for range maxCanonicalSymlinkHops {
		resolved, next, done := resolveSymlinkStep(abs)
		if done {
			return resolved
		}
		abs = next
	}
	return abs
}

func sameFilePath(a, b, goos string) bool {
	if strings.TrimSpace(a) == "" || strings.TrimSpace(b) == "" {
		return false
	}
	canonA := canonicalFilePath(a)
	canonB := canonicalFilePath(b)
	if canonA == canonB {
		return true
	}
	if (goos == "windows" || goos == "darwin") && strings.EqualFold(canonA, canonB) {
		return true
	}
	infoA, errA := os.Stat(a)
	infoB, errB := os.Stat(b)
	return errA == nil && errB == nil && os.SameFile(infoA, infoB)
}

func buildCandidateVerifier(
	cfg optimizeConfig,
	objective ilbopt.ObjectiveConfig,
	gitSHA, policySource string,
	baselineRec LedgerRecord,
	candBenchByDigest map[string][]BenchmarkMetric,
	deps runtimeDeps,
) func(ilb.PolicyConfig, ilbsim.SuiteResult, []ilbsim.ScenarioResult) error {
	goos, goarch := effectivePlatform(deps)
	return func(pol ilb.PolicyConfig, suite ilbsim.SuiteResult, scenarios []ilbsim.ScenarioResult) error {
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
		simRep := buildSimulationReport(suite, scenarios, objective)
		candRec := newLedgerRecord(gitSHA, deps.now(), policySource, dig, simRep, benches)
		candRec.GOOS = goos
		candRec.GOARCH = goarch
		if failures := compareRecords(baselineRec, candRec, cfg.thresholds); len(failures) > 0 {
			return fmt.Errorf("%s", strings.Join(failures, "; "))
		}
		return nil
	}
}

func maybeSubmitShadowPolicy(submitCfg shadowSubmitConfig, policy ilb.PolicyConfig, stderr io.Writer) error {
	if strings.TrimSpace(submitCfg.baseURL) == "" {
		return nil
	}
	if strings.TrimSpace(submitCfg.bearerToken) == "" {
		submitCfg.bearerToken = os.Getenv("SLO_CONTROL_TOKEN")
	}
	status, etag, subErr := submitShadowPolicy(context.Background(), nil, submitCfg, policy)
	if subErr != nil {
		return fmt.Errorf("submit winning shadow policy: %w", subErr)
	}
	_, _ = fmt.Fprintf(stderr, "  submitted shadow policy to %s (etag=%s shadow_digest=%s)\n",
		submitCfg.baseURL, etag, status.ShadowDigest)
	return nil
}

func runOptimizeWithDeps(cfg optimizeConfig, stdout, stderr io.Writer, deps runtimeDeps) error {
	goos, _ := effectivePlatform(deps)
	if sameFilePath(cfg.outputPath, cfg.ledgerPath, goos) {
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

	var replayBundle *ilbsim.ReplayBundle
	if strings.TrimSpace(cfg.replayBundlePath) != "" {
		loaded, loadErr := ilbsim.LoadReplayBundleFile(cfg.replayBundlePath)
		if loadErr != nil {
			return loadErr
		}
		replayBundle = &loaded
		optCfg.ReplayBundle = replayBundle
		optCfg.ReplayWeight = cfg.replayWeight
	}

	gitSHA := deps.gitSHA()
	baseEval, baselineRec, baseDigest, baseBench, err := buildBaselineArtifacts(initial, policySource, gitSHA, cfg, optCfg.Objective, replayBundle, deps)
	if err != nil {
		return err
	}
	candBenchByDigest := map[string][]BenchmarkMetric{baseDigest: baseBench}

	optCfg.Baseline = &baseEval
	optCfg.VerifyCandidate = buildCandidateVerifier(cfg, optCfg.Objective, gitSHA, policySource, baselineRec, candBenchByDigest, deps)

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
	if err := maybeSubmitShadowPolicy(cfg.submitShadow, res.Best.Policy, stderr); err != nil {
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
