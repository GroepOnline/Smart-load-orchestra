package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"strings"
)

// CompareThresholds controls baseline regression budgets.
type CompareThresholds struct {
	MaxLatencyRegressionPct float64
	MaxAllocsRegressionPct  float64
	MaxBytesRegressionPct   float64
	AllowDigestDrift        bool
}

func loadBaseline(path string) (LedgerRecord, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return LedgerRecord{}, fmt.Errorf("read baseline %s: %w", path, err)
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return LedgerRecord{}, fmt.Errorf("baseline file %s is empty", path)
	}
	var rec LedgerRecord
	if err := json.Unmarshal(trimmed, &rec); err == nil {
		return validateBaselineRecord(path, rec)
	}
	var lastLine string
	scanner := bufio.NewScanner(bytes.NewReader(trimmed))
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line != "" {
			lastLine = line
		}
	}
	if err := scanner.Err(); err != nil {
		return LedgerRecord{}, fmt.Errorf("scan baseline ledger %s: %w", path, err)
	}
	if lastLine == "" {
		return LedgerRecord{}, fmt.Errorf("baseline ledger %s has no records", path)
	}
	if err := json.Unmarshal([]byte(lastLine), &rec); err != nil {
		return LedgerRecord{}, fmt.Errorf("decode baseline record in %s: %w", path, err)
	}
	return validateBaselineRecord(path, rec)
}

func validateBaselineRecord(path string, rec LedgerRecord) (LedgerRecord, error) {
	if rec.SchemaVersion == "" {
		return LedgerRecord{}, fmt.Errorf("baseline %s missing schema_version", path)
	}
	if len(rec.Simulation.Seeds) == 0 {
		return LedgerRecord{}, fmt.Errorf("baseline %s has no simulation seeds", path)
	}
	if len(rec.Benchmarks) == 0 {
		return LedgerRecord{}, fmt.Errorf("baseline %s has no benchmark metrics", path)
	}
	return rec, nil
}

func regressionPct(base, cand int64) float64 {
	if base <= 0 {
		if cand <= base {
			return 0
		}
		return 100
	}
	return float64(cand-base) * 100.0 / float64(base)
}

func compareBenchmarks(baseline, candidate []BenchmarkMetric, th CompareThresholds) []string {
	candByName := make(map[string]BenchmarkMetric, len(candidate))
	for _, b := range candidate {
		candByName[b.Name] = b
	}
	var failures []string
	for _, base := range baseline {
		cand, ok := candByName[base.Name]
		if !ok {
			failures = append(failures, fmt.Sprintf("benchmark %s missing from candidate results", base.Name))
			continue
		}
		if pct := regressionPct(base.NsPerOp, cand.NsPerOp); pct > th.MaxLatencyRegressionPct {
			failures = append(failures, fmt.Sprintf("benchmark %s latency regressed by %.2f%% (%d -> %d ns/op, max %.2f%%)",
				base.Name, pct, base.NsPerOp, cand.NsPerOp, th.MaxLatencyRegressionPct))
		}
		if pct := regressionPct(base.AllocsPerOp, cand.AllocsPerOp); pct > th.MaxAllocsRegressionPct {
			failures = append(failures, fmt.Sprintf("benchmark %s allocs regressed by %.2f%% (%d -> %d allocs/op, max %.2f%%)",
				base.Name, pct, base.AllocsPerOp, cand.AllocsPerOp, th.MaxAllocsRegressionPct))
		}
		if pct := regressionPct(base.BytesPerOp, cand.BytesPerOp); pct > th.MaxBytesRegressionPct {
			failures = append(failures, fmt.Sprintf("benchmark %s bytes/op regressed by %.2f%% (%d -> %d B/op, max %.2f%%)",
				base.Name, pct, base.BytesPerOp, cand.BytesPerOp, th.MaxBytesRegressionPct))
		}
	}
	return failures
}

func compareDigests(baseline, candidate []SeedReport) []string {
	if len(baseline) != len(candidate) {
		return []string{fmt.Sprintf("seed count mismatch: baseline=%d candidate=%d", len(baseline), len(candidate))}
	}
	var drift []string
	for i := range baseline {
		if baseline[i].Digest != candidate[i].Digest {
			drift = append(drift, fmt.Sprintf("seed %d digest drifted: baseline=%s candidate=%s",
				baseline[i].Seed, baseline[i].Digest, candidate[i].Digest))
		}
	}
	return drift
}

func compareRecords(baseline, candidate LedgerRecord, th CompareThresholds) []string {
	var failures []string
	if candidate.Simulation.TotalSafetyViolations > 0 {
		failures = append(failures, fmt.Sprintf("candidate has %d safety violations (offline=%d psi=%d)",
			candidate.Simulation.TotalSafetyViolations,
			candidate.Simulation.TotalOfflineAssigns,
			candidate.Simulation.TotalPSIAssigns))
	}
	if len(candidate.Simulation.InvariantViolations) > 0 {
		failures = append(failures, fmt.Sprintf("candidate failed %d simulation invariant(s): %s",
			len(candidate.Simulation.InvariantViolations),
			strings.Join(candidate.Simulation.InvariantViolations, "; ")))
	}
	if !th.AllowDigestDrift {
		failures = append(failures, compareDigests(baseline.Simulation.Seeds, candidate.Simulation.Seeds)...)
	}
	failures = append(failures, compareBenchmarks(baseline.Benchmarks, candidate.Benchmarks, th)...)
	return failures
}
