package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbopt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbsim"
)

func TestParseOptimizeFlagsValidation(t *testing.T) {
	var stderr bytes.Buffer
	cfg, err := parseOptimizeFlags([]string{"--iterations", "5", "--seed", "7", "--step-scale", "0.2"}, &stderr)
	if err != nil {
		t.Fatalf("parseOptimizeFlags failed: %v", err)
	}
	if cfg.iterations != 5 || cfg.seed != 7 || cfg.stepScale != 0.2 || !cfg.thresholds.AllowDigestDrift {
		t.Fatalf("unexpected optimizeConfig: %+v", cfg)
	}

	// Explicit --allow-digest-drift=false must be respected.
	noDrift, err := parseOptimizeFlags([]string{"--allow-digest-drift=false"}, &stderr)
	if err != nil {
		t.Fatalf("parseOptimizeFlags --allow-digest-drift=false failed: %v", err)
	}
	if noDrift.thresholds.AllowDigestDrift {
		t.Fatal("expected explicit --allow-digest-drift=false to set AllowDigestDrift=false")
	}

	badCases := [][]string{
		{"extra-arg"},
		{"--iterations", "-1"},
		{"--step-scale", "0"},
		{"--step-scale", "1.5"},
		{"--max-cost-regression-pct", "-1"},
	}
	for _, args := range badCases {
		if _, err := parseOptimizeFlags(args, &stderr); err == nil {
			t.Errorf("expected error for args %v", args)
		}
	}
}

func TestRunOptimizeEndToEndLedgerReusableAsBaselineAndBestPolicyArtifact(t *testing.T) {
	dir := t.TempDir()
	ledgerPath := filepath.Join(dir, "opt.jsonl")
	outPath := filepath.Join(dir, "best-policy.json")

	var stdout, stderr bytes.Buffer
	cfg, err := parseOptimizeFlags([]string{
		"--iterations", "6",
		"--seed", "1",
		"--ref-mean-latency-ms", "80",
		"--ledger", ledgerPath,
		"--output", outPath,
	}, &stderr)
	if err != nil {
		t.Fatalf("parseOptimizeFlags failed: %v", err)
	}
	if err := runOptimizeWithDeps(cfg, &stdout, &stderr, stubDeps(100000, 70000, 500)); err != nil {
		t.Fatalf("runOptimizeWithDeps failed: %v", err)
	}
	if stdout.Len() != 0 {
		t.Fatalf("expected empty stdout when --ledger is set, got %q", stdout.String())
	}
	if !strings.Contains(stderr.String(), "ilb-autoresearch optimize:") {
		t.Fatalf("expected optimize summary on stderr, got %q", stderr.String())
	}

	raw, err := os.ReadFile(ledgerPath)
	if err != nil {
		t.Fatalf("read ledger failed: %v", err)
	}
	if strings.Contains(string(raw), `"benchmarks":null`) {
		t.Fatalf("ledger must not contain null benchmarks:\n%s", string(raw))
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(lines) != 7 {
		t.Fatalf("got %d ledger lines, want 7 (baseline + 6 iterations)", len(lines))
	}
	var lastRec LedgerRecord
	for i, line := range lines {
		var rec LedgerRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("line %d invalid JSON: %v", i, err)
		}
		if rec.Optimization == nil {
			t.Fatalf("line %d missing optimization metadata", i)
		}
		if rec.Optimization.Iteration != i {
			t.Fatalf("line %d iteration=%d, want %d", i, rec.Optimization.Iteration, i)
		}
		if i == 0 && rec.Optimization.Decision != ilbopt.DecisionBaseline {
			t.Fatalf("line 0 decision=%q, want %q", rec.Optimization.Decision, ilbopt.DecisionBaseline)
		}
		if rec.Optimization.Decision != ilbopt.DecisionRevert && len(rec.Benchmarks) == 0 {
			t.Fatalf("line %d (decision=%s) has empty benchmarks", i, rec.Optimization.Decision)
		}
		if rec.Simulation.Objective == nil || rec.Simulation.Objective.Scaling.RefMeanLatencyMs != 80 {
			t.Fatalf("line %d missing or wrong persisted objective config: %+v", i, rec.Simulation.Objective)
		}
		lastRec = rec
	}
	if lastRec.Optimization.Decision != ilbopt.DecisionRevert {
		t.Fatalf("expected final iteration to be reverted to exercise trailing-revert baseline selection, got %+v", lastRec.Optimization)
	}

	// Optimize ledger must be directly reusable as --baseline even when last line is reverted.
	baseRec, err := loadBaselineForPlatform(ledgerPath, runtime.GOOS, runtime.GOARCH)
	if err != nil {
		t.Fatalf("loadBaseline on optimize ledger failed: %v", err)
	}
	if baseRec.Optimization != nil && baseRec.Optimization.Decision == ilbopt.DecisionRevert {
		t.Fatalf("loadBaseline selected a reverted candidate: %+v", baseRec.Optimization)
	}

	bestPol, _, err := loadPolicy(outPath)
	if err != nil {
		t.Fatalf("loadPolicy on written best policy failed: %v", err)
	}
	if err := bestPol.Validate(); err != nil {
		t.Fatalf("best policy failed Validate: %v", err)
	}
	bestDigest, err := policyDigest(bestPol)
	if err != nil {
		t.Fatalf("policyDigest failed: %v", err)
	}
	if baseRec.PolicyDigest != bestDigest {
		t.Fatalf("loadBaseline digest=%s does not match best policy digest=%s", baseRec.PolicyDigest, bestDigest)
	}

	// End-to-end verification: --policy best --baseline optimize.jsonl must pass
	// without --allow-digest-drift even when trailing iterations were reverted.
	var evalStdout, evalStderr bytes.Buffer
	evalCfg, err := parseFlags([]string{
		"--policy", outPath,
		"--baseline", ledgerPath,
		"--ref-mean-latency-ms", "80",
	}, &evalStderr)
	if err != nil {
		t.Fatalf("parseFlags failed: %v", err)
	}
	if err := runWithDeps(evalCfg, &evalStdout, &evalStderr, stubDeps(100000, 70000, 500)); err != nil {
		t.Fatalf("end-to-end --policy best --baseline optimize.jsonl failed: %v", err)
	}
}

func TestRunOptimizeRejectsBenchmarkRegressionInvalidBaselineAndSupportsControlPlaneConfig(t *testing.T) {
	t.Run("benchmark_regression_blocks_promotion", func(t *testing.T) {
		calls := 0
		deps := stubDeps(100000, 70000, 500)
		deps.runBench = func(_ ilb.PolicyConfig, _ string) ([]BenchmarkMetric, error) {
			calls++
			ns := int64(100000)
			if calls > 1 {
				ns = 250000 // +150% regression on candidate
			}
			return []BenchmarkMetric{{Name: "Schedule128", Iterations: 500, NsPerOp: ns, BytesPerOp: 70000, AllocsPerOp: 500}}, nil
		}
		var stdout, stderr bytes.Buffer
		cfg, err := parseOptimizeFlags([]string{"--iterations", "10", "--seed", "1"}, &stderr)
		if err != nil {
			t.Fatalf("parseOptimizeFlags failed: %v", err)
		}
		if err := runOptimizeWithDeps(cfg, &stdout, &stderr, deps); err != nil {
			t.Fatalf("runOptimizeWithDeps failed: %v", err)
		}
		if !strings.Contains(stderr.String(), "kept=0") {
			t.Fatalf("expected kept=0 when benchmark regresses, got %q", stderr.String())
		}
	})

	t.Run("failing_baseline_rejected_without_writing_output", func(t *testing.T) {
		dir := t.TempDir()
		badPol := ilbsim.DefaultPolicy()
		badPol.PSILimits = ilb.PSILimits{} // causes safety violation in baseline
		badPath := filepath.Join(dir, "bad-policy.json")
		if err := writePolicyJSON(badPath, badPol); err != nil {
			t.Fatalf("writePolicyJSON failed: %v", err)
		}
		outPath := filepath.Join(dir, "should-not-exist.json")
		var stdout, stderr bytes.Buffer
		cfg, err := parseOptimizeFlags([]string{
			"--policy", badPath,
			"--iterations", "0",
			"--output", outPath,
		}, &stderr)
		if err != nil {
			t.Fatalf("parseOptimizeFlags failed: %v", err)
		}
		if err := runOptimizeWithDeps(cfg, &stdout, &stderr, stubDeps(100000, 70000, 500)); err == nil {
			t.Fatal("expected runOptimizeWithDeps to fail on violating baseline")
		}
		if _, statErr := os.Stat(outPath); !os.IsNotExist(statErr) {
			t.Fatalf("expected output policy not to be written on baseline failure, stat err=%v", statErr)
		}
	})

	t.Run("control_plane_invariant_violations_rejected_without_writing_output", func(t *testing.T) {
		dir := t.TempDir()
		badPol := ilbsim.DefaultPolicy()
		badPol.PSILimits.CPUAvg10 = 50_000_000
		badPol.PSILimits.MemoryAvg10 = 50_000_000
		badPol.PSILimits.IOAvg10 = 50_000_000
		wrapped, err := json.Marshal(map[string]any{
			"schema_version": 1,
			"ilb":            toCanonicalPolicy(badPol),
		})
		if err != nil {
			t.Fatalf("marshal wrapped violating policy failed: %v", err)
		}
		cpPath := filepath.Join(dir, "violating-cp.json")
		if err := os.WriteFile(cpPath, wrapped, 0o600); err != nil {
			t.Fatalf("write violating control-plane policy failed: %v", err)
		}
		outPath := filepath.Join(dir, "should-not-exist-cp.json")
		var stdout, stderr bytes.Buffer
		cfg, err := parseOptimizeFlags([]string{
			"--policy", cpPath,
			"--iterations", "0",
			"--output", outPath,
		}, &stderr)
		if err != nil {
			t.Fatalf("parseOptimizeFlags failed: %v", err)
		}
		err = runOptimizeWithDeps(cfg, &stdout, &stderr, stubDeps(100000, 70000, 500))
		if err == nil || !strings.Contains(err.Error(), "simulation invariants failed") {
			t.Fatalf("expected baseline invariant gate failure for violating control-plane config, got %v", err)
		}
		if _, statErr := os.Stat(outPath); !os.IsNotExist(statErr) {
			t.Fatalf("expected output policy not to be written on baseline invariant failure, stat err=%v", statErr)
		}
	})

	t.Run("wrapped_control_plane_and_opt_config", func(t *testing.T) {
		cpPath := filepath.Join("..", "..", "configs", "control-plane.json")
		var stdout, stderr bytes.Buffer
		optPath := filepath.Join("..", "..", "configs", "ilb-optimizer.json")
		cfg, err := parseOptimizeFlags([]string{
			"--policy", cpPath,
			"--opt-config", optPath,
			"--iterations", "2",
			"--seed", "1",
		}, &stderr)
		if err != nil {
			t.Fatalf("parseOptimizeFlags failed: %v", err)
		}
		if err := runOptimizeWithDeps(cfg, &stdout, &stderr, stubDeps(100000, 70000, 500)); err != nil {
			t.Fatalf("runOptimizeWithDeps on configs/control-plane.json failed: %v", err)
		}
	})
}

func TestRunOptimizeSkipsEarlyRevertedBenchmarksWritesOutputFirstAndUsesEffectivePlatform(t *testing.T) {
	t.Run("skips_runBench_for_early_reverted_candidates", func(t *testing.T) {
		dir := t.TempDir()
		ledgerPath := filepath.Join(dir, "opt.jsonl")
		baseDeps := stubDeps(100000, 70000, 500)
		benchCalls := 0
		deps := baseDeps
		deps.runBench = func(pol ilb.PolicyConfig, filter string) ([]BenchmarkMetric, error) {
			benchCalls++
			return baseDeps.runBench(pol, filter)
		}

		var stdout, stderr bytes.Buffer
		cfg, err := parseOptimizeFlags([]string{
			"--iterations", "6",
			"--seed", "1",
			"--ledger", ledgerPath,
		}, &stderr)
		if err != nil {
			t.Fatalf("parseOptimizeFlags failed: %v", err)
		}
		if err := runOptimizeWithDeps(cfg, &stdout, &stderr, deps); err != nil {
			t.Fatalf("runOptimizeWithDeps failed: %v", err)
		}

		raw, err := os.ReadFile(ledgerPath)
		if err != nil {
			t.Fatalf("read ledger failed: %v", err)
		}
		if strings.Contains(string(raw), `"benchmarks":null`) {
			t.Fatalf("ledger must not contain null benchmarks:\n%s", string(raw))
		}
		if !strings.Contains(string(raw), `"benchmarks":[]`) {
			t.Fatalf("expected unverified reverted rows to serialize empty benchmarks array:\n%s", string(raw))
		}

		lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
		if len(lines) != 7 {
			t.Fatalf("got %d ledger lines, want 7", len(lines))
		}
		verifiedDigests := map[string]struct{}{}
		unverifiedReverted := 0
		for i, line := range lines {
			var rec LedgerRecord
			if err := json.Unmarshal([]byte(line), &rec); err != nil {
				t.Fatalf("line %d invalid JSON: %v", i, err)
			}
			if rec.Optimization.Decision != ilbopt.DecisionRevert {
				if len(rec.Benchmarks) == 0 {
					t.Fatalf("line %d (%s) missing benchmarks", i, rec.Optimization.Decision)
				}
				verifiedDigests[rec.PolicyDigest] = struct{}{}
				continue
			}
			if len(rec.Benchmarks) != 0 {
				t.Fatalf("line %d reverted row unexpectedly included benchmarks: %+v", i, rec.Benchmarks)
			}
			if strings.HasPrefix(rec.Optimization.Reason, "verification rejected:") {
				verifiedDigests[rec.PolicyDigest] = struct{}{}
			} else {
				unverifiedReverted++
			}
		}
		if unverifiedReverted == 0 {
			t.Fatal("expected at least one unverified reverted row with empty benchmarks")
		}
		if benchCalls != len(verifiedDigests) {
			t.Fatalf("got %d runBench calls, want %d (baseline + verified candidates only, skipping %d unverified reverts)",
				benchCalls, len(verifiedDigests), unverifiedReverted)
		}
	})

	t.Run("reverted_rows_never_receive_cached_benchmarks_regardless_of_order", func(t *testing.T) {
		basePol := ilbsim.DefaultPolicy()
		keptPol := ilbsim.DefaultPolicy()
		keptPol.EWMADecay = 0.25
		uncachedPol := ilbsim.DefaultPolicy()
		uncachedPol.EWMADecay = 0.35

		baseDig, err := policyDigest(basePol)
		if err != nil {
			t.Fatalf("policyDigest(basePol) failed: %v", err)
		}
		keptDig, err := policyDigest(keptPol)
		if err != nil {
			t.Fatalf("policyDigest(keptPol) failed: %v", err)
		}
		cachedMetric := []BenchmarkMetric{{Name: "Schedule128", Iterations: 500, NsPerOp: 100000, BytesPerOp: 70000, AllocsPerOp: 500}}
		benchByDigest := map[string][]BenchmarkMetric{
			baseDig: cachedMetric,
			keptDig: cachedMetric,
		}

		benchCalls := 0
		deps := stubDeps(100000, 70000, 500)
		deps.runBench = func(_ ilb.PolicyConfig, _ string) ([]BenchmarkMetric, error) {
			benchCalls++
			return cachedMetric, nil
		}

		history := []ilbopt.IterationResult{
			{Iteration: 0, Policy: basePol, Decision: ilbopt.DecisionBaseline, Reason: "baseline"},
			{Iteration: 1, Policy: keptPol, Decision: ilbopt.DecisionKeep, Reason: "improved"},
			{Iteration: 2, Policy: basePol, Decision: ilbopt.DecisionRevert, Reason: "reverted cached baseline digest"},
			{Iteration: 3, Policy: keptPol, Decision: ilbopt.DecisionRevert, Reason: "verification rejected: regressed"},
			{Iteration: 4, Policy: uncachedPol, Decision: ilbopt.DecisionRevert, Reason: "reverted uncached digest"},
		}

		var stdout bytes.Buffer
		if err := writeOptimizeHistory(optimizeConfig{}, ilbopt.DefaultObjectiveConfig(), &stdout, "deadbeef", "default", deps, history, benchByDigest); err != nil {
			t.Fatalf("writeOptimizeHistory failed: %v", err)
		}
		if benchCalls != 0 {
			t.Fatalf("got %d runBench calls, want 0", benchCalls)
		}
		if strings.Contains(stdout.String(), `"benchmarks":null`) {
			t.Fatalf("ledger must not contain null benchmarks:\n%s", stdout.String())
		}

		lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
		if len(lines) != len(history) {
			t.Fatalf("got %d ledger lines, want %d", len(lines), len(history))
		}
		for i, line := range lines {
			var rec LedgerRecord
			if err := json.Unmarshal([]byte(line), &rec); err != nil {
				t.Fatalf("line %d invalid JSON: %v", i, err)
			}
			if rec.Optimization.Decision == ilbopt.DecisionRevert {
				if len(rec.Benchmarks) != 0 {
					t.Fatalf("line %d reverted row must have empty benchmarks even when digest is cached, got %+v", i, rec.Benchmarks)
				}
				continue
			}
			if len(rec.Benchmarks) == 0 {
				t.Fatalf("line %d (%s) missing benchmarks", i, rec.Optimization.Decision)
			}
		}
	})

	t.Run("rejects_matching_output_and_ledger_paths", func(t *testing.T) {
		dir := t.TempDir()
		realDir := filepath.Join(dir, "real")
		if err := os.Mkdir(realDir, 0o755); err != nil {
			t.Fatalf("mkdir failed: %v", err)
		}
		linkDir := filepath.Join(dir, "link")
		if err := os.Symlink(realDir, linkDir); err != nil {
			t.Fatalf("symlink failed: %v", err)
		}
		target := filepath.Join(realDir, "same.json")
		nestedTarget := filepath.Join(realDir, "missing", "nested", "same.json")
		danglingOut := filepath.Join(dir, "dangling-out.json")
		if err := os.Symlink(target, danglingOut); err != nil {
			t.Fatalf("dangling symlink failed: %v", err)
		}
		danglingNestedOut := filepath.Join(dir, "dangling-nested-out.json")
		if err := os.Symlink(filepath.Join("link", "missing", "nested", "same.json"), danglingNestedOut); err != nil {
			t.Fatalf("dangling nested symlink failed: %v", err)
		}

		cases := []struct {
			name      string
			goos      string
			output    string
			ledger    string
			checkPath string
		}{
			{name: "exact", output: target, ledger: target, checkPath: target},
			{name: "unclean", output: target, ledger: filepath.Join(realDir, "sub", "..", "same.json"), checkPath: target},
			{name: "symlink_dir", output: target, ledger: filepath.Join(linkDir, "same.json"), checkPath: target},
			{name: "symlink_ancestor_missing_nested_dirs", output: nestedTarget, ledger: filepath.Join(linkDir, "missing", "nested", "same.json"), checkPath: nestedTarget},
			{name: "dangling_output_symlink", output: danglingOut, ledger: target, checkPath: target},
			{name: "dangling_relative_symlink_via_symlinked_ancestor", output: danglingNestedOut, ledger: nestedTarget, checkPath: nestedTarget},
			{name: "windows_case_insensitive_missing_file", goos: "windows", output: filepath.Join(realDir, "Same.json"), ledger: target, checkPath: target},
			{name: "windows_case_insensitive_symlink_ancestor_missing_nested_dirs", goos: "windows", output: filepath.Join(realDir, "Missing", "Nested", "Same.json"), ledger: filepath.Join(linkDir, "missing", "nested", "same.json"), checkPath: nestedTarget},
			{name: "darwin_case_insensitive_missing_file", goos: "darwin", output: filepath.Join(realDir, "Same.json"), ledger: target, checkPath: target},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				benchCalls := 0
				deps := stubDeps(100000, 70000, 500)
				if tc.goos != "" {
					deps.goos = tc.goos
				}
				deps.runBench = func(_ ilb.PolicyConfig, _ string) ([]BenchmarkMetric, error) {
					benchCalls++
					return nil, nil
				}
				var stdout, stderr bytes.Buffer
				cfg, err := parseOptimizeFlags([]string{
					"--iterations", "1",
					"--output", tc.output,
					"--ledger", tc.ledger,
				}, &stderr)
				if err != nil {
					t.Fatalf("parseOptimizeFlags failed: %v", err)
				}
				err = runOptimizeWithDeps(cfg, &stdout, &stderr, deps)
				if err == nil || !strings.Contains(err.Error(), "--output") || !strings.Contains(err.Error(), "--ledger") {
					t.Fatalf("expected same-path error mentioning --output and --ledger, got %v", err)
				}
				if benchCalls != 0 {
					t.Fatalf("expected fail-fast before benchmarking, got %d runBench calls", benchCalls)
				}
				if _, statErr := os.Stat(tc.checkPath); !os.IsNotExist(statErr) {
					t.Fatalf("expected no file to be written at %s, stat err=%v", tc.checkPath, statErr)
				}
			})
		}

		if sameFilePath(filepath.Join(realDir, "Same.json"), target, "linux") {
			t.Fatal("expected distinct-case missing paths not to collide on linux")
		}
	})

	t.Run("writes_output_policy_even_if_history_write_fails", func(t *testing.T) {
		dir := t.TempDir()
		outPath := filepath.Join(dir, "best-policy.json")
		ledgerDir := filepath.Join(dir, "ledger-is-a-directory")
		if err := os.Mkdir(ledgerDir, 0o755); err != nil {
			t.Fatalf("mkdir failed: %v", err)
		}

		var stdout, stderr bytes.Buffer
		cfg, err := parseOptimizeFlags([]string{
			"--iterations", "4",
			"--seed", "1",
			"--output", outPath,
			"--ledger", ledgerDir,
		}, &stderr)
		if err != nil {
			t.Fatalf("parseOptimizeFlags failed: %v", err)
		}
		if err := runOptimizeWithDeps(cfg, &stdout, &stderr, stubDeps(100000, 70000, 500)); err == nil {
			t.Fatal("expected runOptimizeWithDeps to fail when --ledger points to a directory")
		}

		bestPol, _, err := loadPolicy(outPath)
		if err != nil {
			t.Fatalf("expected --output policy to be persisted before history write failure: %v", err)
		}
		if err := bestPol.Validate(); err != nil {
			t.Fatalf("persisted best policy failed Validate: %v", err)
		}
	})

	t.Run("applies_effective_platform_to_all_records", func(t *testing.T) {
		dir := t.TempDir()
		ledgerPath := filepath.Join(dir, "platform.jsonl")
		deps := stubDeps(100000, 70000, 500)
		deps.goos = "plan9"
		deps.goarch = "arm64"

		var stdout, stderr bytes.Buffer
		cfg, err := parseOptimizeFlags([]string{
			"--iterations", "4",
			"--seed", "1",
			"--ledger", ledgerPath,
		}, &stderr)
		if err != nil {
			t.Fatalf("parseOptimizeFlags failed: %v", err)
		}
		if err := runOptimizeWithDeps(cfg, &stdout, &stderr, deps); err != nil {
			t.Fatalf("runOptimizeWithDeps failed: %v", err)
		}

		raw, err := os.ReadFile(ledgerPath)
		if err != nil {
			t.Fatalf("read ledger failed: %v", err)
		}
		lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
		for i, line := range lines {
			var rec LedgerRecord
			if err := json.Unmarshal([]byte(line), &rec); err != nil {
				t.Fatalf("line %d invalid JSON: %v", i, err)
			}
			if rec.GOOS != "plan9" || rec.GOARCH != "arm64" {
				t.Fatalf("line %d platform=%s/%s, want plan9/arm64", i, rec.GOOS, rec.GOARCH)
			}
		}

		baseRec, err := loadBaselineForPlatform(ledgerPath, "plan9", "arm64")
		if err != nil {
			t.Fatalf("loadBaselineForPlatform failed: %v", err)
		}
		if baseRec.GOOS != "plan9" || baseRec.GOARCH != "arm64" {
			t.Fatalf("loaded baseline platform=%s/%s, want plan9/arm64", baseRec.GOOS, baseRec.GOARCH)
		}
	})
}
