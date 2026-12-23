package main

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func sampleRecord() LedgerRecord {
	return LedgerRecord{
		SchemaVersion: ledgerSchemaVersion,
		TimestampUTC:  "2026-12-21T00:00:00Z",
		GitSHA:        "abc123",
		GOOS:          runtime.GOOS,
		GOARCH:        runtime.GOARCH,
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

	t.Run("goarch_mismatch_rejects_without_false_latency", func(t *testing.T) {
		b := sampleRecord()
		b.GOOS = "linux"
		b.GOARCH = "amd64"
		c := sampleRecord()
		c.GOOS = "linux"
		c.GOARCH = "arm64"
		c.Benchmarks[0].NsPerOp = 500000 // would be +400% latency if compared cross-arch
		failures := compareRecords(b, c, th)
		if len(failures) != 1 || !strings.Contains(failures[0], "architecture mismatch") {
			t.Fatalf("got %v, want single architecture mismatch failure", failures)
		}
	})

	t.Run("goos_mismatch_rejects", func(t *testing.T) {
		b := sampleRecord()
		b.GOOS = "linux"
		b.GOARCH = "arm64"
		c := sampleRecord()
		c.GOOS = "darwin"
		c.GOARCH = "arm64"
		failures := compareRecords(b, c, th)
		if len(failures) != 1 || !strings.Contains(failures[0], "architecture mismatch") {
			t.Fatalf("got %v, want architecture mismatch failure", failures)
		}
	})

	t.Run("skip_latency_gate_enforces_allocs_and_bytes", func(t *testing.T) {
		skipTh := th
		skipTh.SkipLatencyGate = true

		candSlowOnly := sampleRecord()
		candSlowOnly.Benchmarks[0].NsPerOp = 500000 // +400% latency
		if failures := compareRecords(base, candSlowOnly, skipTh); len(failures) != 0 {
			t.Fatalf("expected skip-latency-gate to ignore latency regression, got %v", failures)
		}

		candAllocRegress := sampleRecord()
		candAllocRegress.Benchmarks[0].NsPerOp = 500000
		candAllocRegress.Benchmarks[0].AllocsPerOp = 440 // +10%
		candAllocRegress.Benchmarks[0].BytesPerOp = 55000
		failures := compareRecords(base, candAllocRegress, skipTh)
		if len(failures) != 2 {
			t.Fatalf("got %v, want 2 alloc/bytes failures without latency failure", failures)
		}
		for _, f := range failures {
			if strings.Contains(f, "latency regressed") {
				t.Fatalf("unexpected latency failure when SkipLatencyGate=true: %v", failures)
			}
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

	missingArchRec := sampleRecord()
	missingArchRec.GOOS = ""
	missingArchRec.GOARCH = ""
	missingArchPath := filepath.Join(dir, "missing-arch.json")
	if err := writeLedgerRecord(missingArchPath, nil, missingArchRec); err != nil {
		t.Fatal(err)
	}
	if _, err := loadBaseline(missingArchPath); err == nil || !strings.Contains(err.Error(), "missing goos/goarch") {
		t.Fatalf("expected missing goos/goarch error, got %v", err)
	}

	malformedPrettyPath := filepath.Join(dir, "malformed-pretty.json")
	malformedPretty := "{\n  \"schema_version\": \"ilb-autoresearch/v1\",\n  \"goos\": 12345\n}\n"
	if err := os.WriteFile(malformedPrettyPath, []byte(malformedPretty), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadBaseline(malformedPrettyPath); err == nil ||
		!strings.Contains(err.Error(), "cannot unmarshal number") ||
		strings.Contains(err.Error(), "record line 1") {
		t.Fatalf("expected whole-object decode error for malformed pretty-printed baseline, got %v", err)
	}
}

func TestLoadBaselineMultiArchSelectionAndMismatch(t *testing.T) {
	dir := t.TempDir()
	ledgerPath := filepath.Join(dir, "multi-arch.jsonl")

	amdOld := sampleRecord()
	amdOld.GOOS = "linux"
	amdOld.GOARCH = "amd64"
	amdOld.GitSHA = "amd64-old"

	armOnly := sampleRecord()
	armOnly.GOOS = "linux"
	armOnly.GOARCH = "arm64"
	armOnly.GitSHA = "arm64-latest"

	amdNew := sampleRecord()
	amdNew.GOOS = "linux"
	amdNew.GOARCH = "amd64"
	amdNew.GitSHA = "amd64-latest"

	for _, rec := range []LedgerRecord{amdOld, armOnly, amdNew} {
		if err := writeLedgerRecord(ledgerPath, nil, rec); err != nil {
			t.Fatal(err)
		}
	}

	gotAMD, err := loadBaselineForArch(ledgerPath, "linux", "amd64")
	if err != nil {
		t.Fatalf("loadBaselineForArch(linux/amd64) failed: %v", err)
	}
	if gotAMD.GitSHA != "amd64-latest" {
		t.Fatalf("got GitSHA=%q, want amd64-latest", gotAMD.GitSHA)
	}

	gotARM, err := loadBaselineForArch(ledgerPath, "linux", "arm64")
	if err != nil {
		t.Fatalf("loadBaselineForArch(linux/arm64) failed: %v", err)
	}
	if gotARM.GitSHA != "arm64-latest" {
		t.Fatalf("got GitSHA=%q, want arm64-latest", gotARM.GitSHA)
	}

	if _, err := loadBaselineForArch(ledgerPath, "darwin", "arm64"); err == nil ||
		!strings.Contains(err.Error(), "no record matching darwin/arm64") {
		t.Fatalf("expected missing architecture error, got %v", err)
	}

	singleArmPath := filepath.Join(dir, "single-arm64.json")
	if err := writeLedgerRecord(singleArmPath, nil, armOnly); err != nil {
		t.Fatal(err)
	}
	if _, err := loadBaselineForArch(singleArmPath, "linux", "amd64"); err == nil ||
		!strings.Contains(err.Error(), "is for linux/arm64, expected linux/amd64") {
		t.Fatalf("expected single-record architecture mismatch error, got %v", err)
	}
}

func TestCommittedBaselinesValidForBothArchitectures(t *testing.T) {
	cases := []struct {
		file   string
		goos   string
		goarch string
	}{
		{file: filepath.Join("baselines", "linux-amd64.jsonl"), goos: "linux", goarch: "amd64"},
		{file: filepath.Join("baselines", "linux-arm64.jsonl"), goos: "linux", goarch: "arm64"},
	}
	for _, tc := range cases {
		t.Run(tc.goos+"_"+tc.goarch, func(t *testing.T) {
			rec, err := loadBaselineForArch(tc.file, tc.goos, tc.goarch)
			if err != nil {
				t.Fatalf("committed baseline %s failed validation: %v", tc.file, err)
			}
			if !rec.Simulation.AllGoldenMatch || rec.Simulation.TotalSafetyViolations != 0 {
				t.Fatalf("committed baseline %s has unhealthy simulation: golden=%t safety=%d",
					tc.file, rec.Simulation.AllGoldenMatch, rec.Simulation.TotalSafetyViolations)
			}
		})
	}
}
