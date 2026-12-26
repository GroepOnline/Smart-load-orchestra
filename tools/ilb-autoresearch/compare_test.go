package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func sampleRecord() LedgerRecord {
	return LedgerRecord{
		SchemaVersion: ledgerSchemaVersion,
		TimestampUTC:  "2026-12-21T00:00:00Z",
		GitSHA:        "abc123",
		GOOS:          "linux",
		GOARCH:        "amd64",
		GoVersion:     "go1.27.5",
		PolicySource:  "default",
		PolicyDigest:  strings.Repeat("a", 64),
		Simulation: SimulationReport{
			SeedCount:      2,
			AllGoldenMatch: true,
			Seeds: []SeedReport{
				{Seed: 0, Digest: "digest0", GoldenMatch: true},
				{Seed: 1, Digest: "digest1", GoldenMatch: true},
			},
		},
		Benchmarks: []BenchmarkMetric{
			{Name: "Schedule128", Iterations: 1000, NsPerOp: 100000, BytesPerOp: 50000, AllocsPerOp: 400},
		},
	}
}

func TestCompareRecordsPassAndRegressions(t *testing.T) {
	base := sampleRecord()
	th := CompareThresholds{
		MaxLatencyRegressionPct: 10,
		MaxAllocsRegressionPct:  5,
		MaxBytesRegressionPct:   5,
		AllowDigestDrift:        false,
	}

	if failures := compareRecords(base, base, th); len(failures) != 0 {
		t.Fatalf("expected identical records to pass, got %v", failures)
	}

	t.Run("latency_regression", func(t *testing.T) {
		cand := sampleRecord()
		cand.Benchmarks[0].NsPerOp = 120000 // +20%
		failures := compareRecords(base, cand, th)
		if len(failures) != 1 || !strings.Contains(failures[0], "latency regressed") {
			t.Fatalf("got %v, want latency regression", failures)
		}
	})

	t.Run("allocs_and_bytes_regression", func(t *testing.T) {
		cand := sampleRecord()
		cand.Benchmarks[0].AllocsPerOp = 440 // +10%
		cand.Benchmarks[0].BytesPerOp = 55000
		failures := compareRecords(base, cand, th)
		if len(failures) != 2 {
			t.Fatalf("got %v, want 2 regressions", failures)
		}
	})

	t.Run("digest_drift_blocked_and_allowed", func(t *testing.T) {
		cand := sampleRecord()
		cand.Simulation.Seeds[1].Digest = "different"
		failures := compareRecords(base, cand, th)
		if len(failures) != 1 || !strings.Contains(failures[0], "digest drifted") {
			t.Fatalf("got %v, want digest drift", failures)
		}
		allow := th
		allow.AllowDigestDrift = true
		if failures := compareRecords(base, cand, allow); len(failures) != 0 {
			t.Fatalf("expected digest drift allowed, got %v", failures)
		}
	})

	t.Run("safety_and_missing_benchmark", func(t *testing.T) {
		cand := sampleRecord()
		cand.Simulation.TotalSafetyViolations = 1
		cand.Simulation.TotalPSIAssigns = 1
		cand.Simulation.InvariantViolations = []string{"seed 0: safety violated"}
		cand.Benchmarks = nil
		failures := compareRecords(base, cand, th)
		if len(failures) != 3 {
			t.Fatalf("got %d failures (%v), want 3", len(failures), failures)
		}
	})
}

func TestCompareRecordsQualityRegressionsUnderDigestDrift(t *testing.T) {
	base := sampleRecord()
	base.Simulation.MeanDegradedRatio = 0.12
	base.Simulation.MinRecoveryReentries = 10
	base.Simulation.MeanLatencyMs = 60.0
	base.Simulation.P95LatencyMs = 100.0
	base.Simulation.FailureRate = 0.02
	base.Simulation.TotalCost = 1_000_000

	th := CompareThresholds{
		MaxLatencyRegressionPct:        10,
		MaxAllocsRegressionPct:         5,
		MaxBytesRegressionPct:          5,
		MaxDegradedRatioRegression:     0.02,
		MaxRecoveryReentriesDrop:       1,
		MaxSimMeanLatencyRegressionPct: 5,
		MaxSimP95LatencyRegressionPct:  5,
		MaxFailureRateRegression:       0.01,
		MaxCostRegressionPct:           5,
		AllowDigestDrift:               true,
	}

	makeCand := func() LedgerRecord {
		c := base
		c.Simulation.Seeds = append([]SeedReport(nil), base.Simulation.Seeds...)
		c.Simulation.Seeds[0].Digest = "drifted_digest"
		return c
	}

	if failures := compareRecords(base, makeCand(), th); len(failures) != 0 {
		t.Fatalf("expected drifted candidate with identical quality to pass, got %v", failures)
	}

	cases := []struct {
		name    string
		mutate  func(*LedgerRecord)
		wantSub string
	}{
		{
			name:    "degraded_ratio_regression",
			mutate:  func(c *LedgerRecord) { c.Simulation.MeanDegradedRatio = 0.20 },
			wantSub: "degraded ratio regressed",
		},
		{
			name:    "recovery_reentries_regression",
			mutate:  func(c *LedgerRecord) { c.Simulation.MinRecoveryReentries = 7 },
			wantSub: "recovery re-entries regressed",
		},
		{
			name:    "mean_latency_regression",
			mutate:  func(c *LedgerRecord) { c.Simulation.MeanLatencyMs = 70.0 },
			wantSub: "mean latency regressed",
		},
		{
			name:    "p95_latency_regression",
			mutate:  func(c *LedgerRecord) { c.Simulation.P95LatencyMs = 120.0 },
			wantSub: "p95 latency regressed",
		},
		{
			name:    "failure_rate_regression",
			mutate:  func(c *LedgerRecord) { c.Simulation.FailureRate = 0.05 },
			wantSub: "failure rate regressed",
		},
		{
			name:    "cost_regression",
			mutate:  func(c *LedgerRecord) { c.Simulation.TotalCost = 1_200_000 },
			wantSub: "total cost regressed",
		},
		{
			name: "scenario_violations",
			mutate: func(c *LedgerRecord) {
				c.Simulation.ScenarioViolations = []string{"scenario psi_staleness: assigned stale-PSI system"}
			},
			wantSub: "scenario invariant",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cand := makeCand()
			tc.mutate(&cand)
			failures := compareRecords(base, cand, th)
			if len(failures) != 1 || !strings.Contains(failures[0], tc.wantSub) {
				t.Fatalf("got %v, want single failure containing %q", failures, tc.wantSub)
			}
		})
	}
}

func TestLoadBaselineJSONAndJSONL(t *testing.T) {
	dir := t.TempDir()
	base1 := sampleRecord()
	base1.GitSHA = "older"
	base2 := sampleRecord()
	base2.GitSHA = "latest"

	ledgerPath := filepath.Join(dir, "ledger.jsonl")
	if err := writeLedgerRecord(ledgerPath, nil, base1); err != nil {
		t.Fatal(err)
	}
	if err := writeLedgerRecord(ledgerPath, nil, base2); err != nil {
		t.Fatal(err)
	}

	got, err := loadBaseline(ledgerPath)
	if err != nil {
		t.Fatalf("loadBaseline JSONL failed: %v", err)
	}
	if got.GitSHA != "latest" {
		t.Fatalf("got GitSHA=%q, want latest", got.GitSHA)
	}

	singlePath := filepath.Join(dir, "single.json")
	if err := writeLedgerRecord(singlePath, nil, base1); err != nil {
		t.Fatal(err)
	}
	gotSingle, err := loadBaseline(singlePath)
	if err != nil {
		t.Fatalf("loadBaseline single JSON failed: %v", err)
	}
	if gotSingle.GitSHA != "older" {
		t.Fatalf("got GitSHA=%q, want older", gotSingle.GitSHA)
	}

	emptyPath := filepath.Join(dir, "empty.jsonl")
	if err := os.WriteFile(emptyPath, []byte("\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadBaseline(emptyPath); err == nil {
		t.Fatal("expected error for empty baseline")
	}

	badSchema := filepath.Join(dir, "bad.json")
	if err := os.WriteFile(badSchema, []byte(`{"git_sha":"abc"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadBaseline(badSchema); err == nil {
		t.Fatal("expected error for missing schema_version")
	}
}
