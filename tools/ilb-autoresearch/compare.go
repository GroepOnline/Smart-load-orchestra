package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"runtime"
	"sort"
	"strings"
)

// CompareThresholds controls baseline regression budgets.
type CompareThresholds struct {
	MaxLatencyRegressionPct float64
	MaxAllocsRegressionPct  float64
	MaxBytesRegressionPct   float64
	AllowDigestDrift        bool
	SkipLatencyGate         bool
}

func loadBaseline(path string) (LedgerRecord, error) {
	return loadBaselineForArch(path, runtime.GOOS, runtime.GOARCH)
}

func loadBaselineForArch(path, targetOS, targetArch string) (LedgerRecord, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return LedgerRecord{}, fmt.Errorf("read baseline %s: %w", path, err)
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return LedgerRecord{}, fmt.Errorf("baseline file %s is empty", path)
	}
	var rec LedgerRecord
	singleErr := json.Unmarshal(trimmed, &rec)
	if singleErr == nil {
		validated, valErr := validateBaselineRecord(path, rec)
		if valErr != nil {
			return LedgerRecord{}, valErr
		}
		if validated.GOOS != targetOS || validated.GOARCH != targetArch {
			return LedgerRecord{}, fmt.Errorf(
				"baseline %s is for %s/%s, expected %s/%s (refresh with make autoresearch-ilb-baseline)",
				path, validated.GOOS, validated.GOARCH, targetOS, targetArch,
			)
		}
		return validated, nil
	}
	return loadBaselineJSONLForArch(path, trimmed, targetOS, targetArch, singleErr)
}

func loadBaselineJSONLForArch(path string, trimmed []byte, targetOS, targetArch string, singleErr error) (LedgerRecord, error) {
	var (
		matched    LedgerRecord
		hasMatch   bool
		totalLines int
		seenArches = make(map[string]struct{})
	)
	scanner := bufio.NewScanner(bytes.NewReader(trimmed))
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for lineNo := 1; scanner.Scan(); lineNo++ {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		totalLines++
		var rec LedgerRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			return LedgerRecord{}, formatBaselineDecodeError(path, lineNo, line, err, singleErr)
		}
		if rec.GOOS != "" || rec.GOARCH != "" {
			seenArches[rec.GOOS+"/"+rec.GOARCH] = struct{}{}
		}
		if rec.GOOS == targetOS && rec.GOARCH == targetArch {
			matched = rec
			hasMatch = true
		}
	}
	if err := scanner.Err(); err != nil {
		return LedgerRecord{}, fmt.Errorf("scan baseline ledger %s: %w", path, err)
	}
	if totalLines == 0 {
		return LedgerRecord{}, fmt.Errorf("baseline ledger %s has no records", path)
	}
	if !hasMatch {
		return LedgerRecord{}, formatMissingArchError(path, targetOS, targetArch, seenArches)
	}
	return validateBaselineRecord(path, matched)
}

func formatBaselineDecodeError(path string, lineNo int, line string, lineErr, singleErr error) error {
	if lineNo == 1 && line == "{" && singleErr != nil {
		return fmt.Errorf("decode baseline %s: %w", path, singleErr)
	}
	return fmt.Errorf("decode baseline record line %d in %s: %w", lineNo, path, lineErr)
}

func formatMissingArchError(path, targetOS, targetArch string, seen map[string]struct{}) error {
	arches := make([]string, 0, len(seen))
	for a := range seen {
		arches = append(arches, a)
	}
	sort.Strings(arches)
	found := "none"
	if len(arches) > 0 {
		found = strings.Join(arches, ", ")
	}
	return fmt.Errorf(
		"baseline ledger %s has no record matching %s/%s (found: %s); refresh with make autoresearch-ilb-baseline",
		path, targetOS, targetArch, found,
	)
}

func validateBaselineRecord(path string, rec LedgerRecord) (LedgerRecord, error) {
	if rec.SchemaVersion == "" {
		return LedgerRecord{}, fmt.Errorf("baseline %s missing schema_version", path)
	}
	if strings.TrimSpace(rec.GOOS) == "" || strings.TrimSpace(rec.GOARCH) == "" {
		return LedgerRecord{}, fmt.Errorf("baseline %s missing goos/goarch", path)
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
		if !th.SkipLatencyGate {
			if pct := regressionPct(base.NsPerOp, cand.NsPerOp); pct > th.MaxLatencyRegressionPct {
				failures = append(failures, fmt.Sprintf("benchmark %s latency regressed by %.2f%% (%d -> %d ns/op, max %.2f%%)",
					base.Name, pct, base.NsPerOp, cand.NsPerOp, th.MaxLatencyRegressionPct))
			}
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
	if baseline.GOOS != candidate.GOOS || baseline.GOARCH != candidate.GOARCH {
		failures = append(failures, fmt.Sprintf("architecture mismatch: baseline=%s/%s candidate=%s/%s",
			baseline.GOOS, baseline.GOARCH, candidate.GOOS, candidate.GOARCH))
		return failures
	}
	failures = append(failures, compareBenchmarks(baseline.Benchmarks, candidate.Benchmarks, th)...)
	return failures
}
