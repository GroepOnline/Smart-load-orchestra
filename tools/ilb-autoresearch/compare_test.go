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

func TestCompareRecordsQualityRegressionsUnderAllowDigestDrift(t *testing.T) {
	base := sampleRecord()
	base.Simulation.MeanDegradedRatio = 0.10
	base.Simulation.MinRecoveryReentries = 10
	base.Simulation.MeanLatencyMs = 60.0
	base.Simulation.P95LatencyMs = 100.0
	base.Simulation.FailureRate = 0.02
	base.Simulation.TotalCost = 1_000_000

	th := CompareThresholds{
		MaxLatencyRegressionPct:        10,
		MaxAllocsRegressionPct:         5,
		MaxBytesRegressionPct:          5,
		MaxDegradedRatioIncrease:       0.02,
		MaxRecoveryReentriesDrop:       1,
		MaxSimMeanLatencyRegressionPct: 5,
		MaxSimP95LatencyRegressionPct:  10,
		MaxFailureRateIncrease:         0.005,
		MaxCostRegressionPct:           5,
		AllowDigestDrift:               true,
	}

	cand := base
	cand.Simulation.Seeds = []SeedReport{
		{Seed: 0, Digest: "drifted0"},
		{Seed: 1, Digest: "drifted1"},
	}
	if failures := compareRecords(base, cand, th); len(failures) != 0 {
		t.Fatalf("expected identical quality with digest drift to pass, got %v", failures)
	}

	cases := []struct {
		name   string
		mutate func(r *LedgerRecord)
		want   string
	}{
		{
			name:   "degraded_ratio",
			mutate: func(r *LedgerRecord) { r.Simulation.MeanDegradedRatio = 0.15 },
			want:   "mean degraded ratio regressed",
		},
		{
			name:   "recovery_reentries",
			mutate: func(r *LedgerRecord) { r.Simulation.MinRecoveryReentries = 7 },
			want:   "min recovery re-entries dropped",
		},
		{
			name:   "mean_latency",
			mutate: func(r *LedgerRecord) { r.Simulation.MeanLatencyMs = 70.0 },
			want:   "simulation mean latency regressed",
		},
		{
			name:   "p95_latency",
			mutate: func(r *LedgerRecord) { r.Simulation.P95LatencyMs = 120.0 },
			want:   "simulation p95 latency regressed",
		},
		{
			name:   "failure_rate",
			mutate: func(r *LedgerRecord) { r.Simulation.FailureRate = 0.035 },
			want:   "simulation failure rate regressed",
		},
		{
			name:   "total_cost",
			mutate: func(r *LedgerRecord) { r.Simulation.TotalCost = 1_100_000 },
			want:   "simulation total cost regressed",
		},
		{
			name:   "extended_violations",
			mutate: func(r *LedgerRecord) { r.Simulation.ExtendedViolations = []string{"stale PSI assigned 1 time(s)"} },
			want:   "extended scenario check",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := cand
			tc.mutate(&c)
			failures := compareRecords(base, c, th)
			joined := strings.Join(failures, "; ")
			if len(failures) == 0 || !strings.Contains(joined, tc.want) {
				t.Fatalf("got failures %v, want substring %q", failures, tc.want)
			}
		})
	}
}
