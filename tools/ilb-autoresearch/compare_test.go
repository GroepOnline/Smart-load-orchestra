package main

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func sampleRecord() LedgerRecord {
	return sampleRecordForPlatform(runtime.GOOS, runtime.GOARCH)
}

func sampleRecordForPlatform(goos, goarch string) LedgerRecord {
	return LedgerRecord{
		SchemaVersion: ledgerSchemaVersion,
		TimestampUTC:  "2026-12-21T00:00:00Z",
		GitSHA:        "abc123",
		GOOS:          goos,
		GOARCH:        goarch,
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

func TestCompareRecordsPlatformGuardsAndSkipLatency(t *testing.T) {
	base := sampleRecordForPlatform("linux", "amd64")
	th := CompareThresholds{
		MaxLatencyRegressionPct: 10,
		MaxAllocsRegressionPct:  5,
		MaxBytesRegressionPct:   5,
	}

	t.Run("goarch_mismatch_blocked", func(t *testing.T) {
		cand := sampleRecordForPlatform("linux", "arm64")
		cand.Benchmarks[0].NsPerOp = 999999 // must not emit latency error when platform mismatches
		failures := compareRecords(base, cand, th)
		if len(failures) != 1 || !strings.Contains(failures[0], "platform mismatch") {
			t.Fatalf("got %v, want single platform mismatch failure", failures)
		}
	})

	t.Run("goos_mismatch_blocked", func(t *testing.T) {
		cand := sampleRecordForPlatform("darwin", "amd64")
		failures := compareRecords(base, cand, th)
		if len(failures) != 1 || !strings.Contains(failures[0], "platform mismatch") {
			t.Fatalf("got %v, want single platform mismatch failure", failures)
		}
	})

	t.Run("empty_platform_blocked", func(t *testing.T) {
		cand := sampleRecordForPlatform("linux", "")
		failures := compareRecords(base, cand, th)
		if len(failures) != 1 || !strings.Contains(failures[0], "platform mismatch") {
			t.Fatalf("got %v, want single platform mismatch failure", failures)
		}
	})

	t.Run("skip_latency_check_still_enforces_allocs_and_bytes", func(t *testing.T) {
		det := th
		det.SkipLatencyCheck = true

		candSlow := sampleRecordForPlatform("linux", "amd64")
		candSlow.Benchmarks[0].NsPerOp = 500000 // +400% latency ignored in deterministic mode
		if failures := compareRecords(base, candSlow, det); len(failures) != 0 {
			t.Fatalf("expected deterministic mode to ignore latency, got %v", failures)
		}

		candAlloc := sampleRecordForPlatform("linux", "amd64")
		candAlloc.Benchmarks[0].NsPerOp = 500000
		candAlloc.Benchmarks[0].AllocsPerOp = 450
		candAlloc.Benchmarks[0].BytesPerOp = 60000
		failures := compareRecords(base, candAlloc, det)
		if len(failures) != 2 {
			t.Fatalf("got %v, want 2 failures (allocs + bytes)", failures)
		}
	})
}

func TestLoadBaselineFiltersByPlatform(t *testing.T) {
	dir := t.TempDir()
	ledgerPath := filepath.Join(dir, "multiarch.jsonl")

	amdOld := sampleRecordForPlatform("linux", "amd64")
	amdOld.GitSHA = "amd-old"
	armOld := sampleRecordForPlatform("linux", "arm64")
	armOld.GitSHA = "arm-old"
	amdNew := sampleRecordForPlatform("linux", "amd64")
	amdNew.GitSHA = "amd-new"
	armNew := sampleRecordForPlatform("linux", "arm64")
	armNew.GitSHA = "arm-new"

	for _, rec := range []LedgerRecord{amdOld, armOld, amdNew, armNew} {
		if err := writeLedgerRecord(ledgerPath, nil, rec); err != nil {
			t.Fatal(err)
		}
	}

	gotAMD, err := loadBaselineForPlatform(ledgerPath, "linux", "amd64")
	if err != nil || gotAMD.GitSHA != "amd-new" {
		t.Fatalf("amd64 load got (%q, %v), want (amd-new, nil)", gotAMD.GitSHA, err)
	}
	gotARM, err := loadBaselineForPlatform(ledgerPath, "linux", "arm64")
	if err != nil || gotARM.GitSHA != "arm-new" {
		t.Fatalf("arm64 load got (%q, %v), want (arm-new, nil)", gotARM.GitSHA, err)
	}
	if _, err := loadBaselineForPlatform(ledgerPath, "darwin", "arm64"); err == nil || !strings.Contains(err.Error(), "no record matching darwin/arm64") {
		t.Fatalf("expected missing platform error, got %v", err)
	}

	singleArmPath := filepath.Join(dir, "arm-only.json")
	if err := writeLedgerRecord(singleArmPath, nil, armNew); err != nil {
		t.Fatal(err)
	}
	if _, err := loadBaselineForPlatform(singleArmPath, "linux", "amd64"); err == nil || !strings.Contains(err.Error(), "does not match target linux/amd64") {
		t.Fatalf("expected single-record platform mismatch error, got %v", err)
	}
}
