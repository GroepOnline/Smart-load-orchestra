package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbopt"
)

const minBenchmarksForSuiteLatencyShift = 10

var errNoMatchingPlatformBaseline = errors.New("no baseline record matching target platform")

// CompareThresholds controls baseline regression budgets.
type CompareThresholds struct {
	MaxLatencyRegressionPct        float64
	MaxAllocsRegressionPct         float64
	MaxBytesRegressionPct          float64
	MaxDegradedRatioRegression     float64
	MaxRecoveryReentriesDrop       int
	MaxSimMeanLatencyRegressionPct float64
	MaxSimP95LatencyRegressionPct  float64
	MaxFailureRateRegression       float64
	MaxCostRegressionPct           float64
	AllowDigestDrift               bool
	SkipLatencyCheck               bool
}

func loadBaselineForPlatform(path, targetGOOS, targetGOARCH string) (LedgerRecord, error) {
	raw, err := os.ReadFile(path) //nolint:gosec // internal tool reads workspace file path
	if err != nil {
		return LedgerRecord{}, fmt.Errorf("read baseline %s: %w", path, err)
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return LedgerRecord{}, fmt.Errorf("baseline file %s is empty", path)
	}
	var rec LedgerRecord
	if err := json.Unmarshal(trimmed, &rec); err == nil {
		validated, valErr := validateBaselineRecord(path, rec)
		if valErr != nil {
			return LedgerRecord{}, valErr
		}
		if validated.GOOS != targetGOOS || validated.GOARCH != targetGOARCH {
			return LedgerRecord{}, fmt.Errorf("baseline %s platform %s/%s does not match target %s/%s: %w",
				path, validated.GOOS, validated.GOARCH, targetGOOS, targetGOARCH, errNoMatchingPlatformBaseline)
		}
		return validated, nil
	}
	return scanMatchingBaseline(trimmed, path, targetGOOS, targetGOARCH)
}

func isRevertedOptimizationRecord(rec LedgerRecord) bool {
	return rec.Optimization != nil && rec.Optimization.Decision == ilbopt.DecisionRevert
}

func scanMatchingBaseline(trimmed []byte, path, targetGOOS, targetGOARCH string) (LedgerRecord, error) {
	var (
		matched LedgerRecord
		found   bool
		records int
	)
	scanner := bufio.NewScanner(bytes.NewReader(trimmed))
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		records++
		var rec LedgerRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			return LedgerRecord{}, fmt.Errorf("decode baseline record %d in %s: %w", records, path, err)
		}
		if rec.GOOS == targetGOOS && rec.GOARCH == targetGOARCH && !isRevertedOptimizationRecord(rec) {
			matched = rec
			found = true
		}
	}
	if err := scanner.Err(); err != nil {
		return LedgerRecord{}, fmt.Errorf("scan baseline ledger %s: %w", path, err)
	}
	if records == 0 {
		return LedgerRecord{}, fmt.Errorf("baseline ledger %s has no records", path)
	}
	if !found {
		return LedgerRecord{}, fmt.Errorf("baseline ledger %s has no record matching %s/%s: %w",
			path, targetGOOS, targetGOARCH, errNoMatchingPlatformBaseline)
	}
	return validateBaselineRecord(path, matched)
}

func validateBaselineRecord(path string, rec LedgerRecord) (LedgerRecord, error) {
	if isRevertedOptimizationRecord(rec) {
		return LedgerRecord{}, fmt.Errorf("baseline %s is a reverted optimization candidate", path)
	}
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

func regressionPctFloat(base, cand float64) float64 {
	if base <= 0 {
		if cand <= base {
			return 0
		}
		return 100
	}
	return (cand - base) * 100.0 / base
}

func compareSimulationQuality(base, cand SimulationReport, th CompareThresholds) []string {
	var failures []string
	if delta := cand.MeanDegradedRatio - base.MeanDegradedRatio; delta > th.MaxDegradedRatioRegression {
		failures = append(failures, fmt.Sprintf("simulation mean degraded ratio regressed by %.4f (%.4f -> %.4f, max %.4f)",
			delta, base.MeanDegradedRatio, cand.MeanDegradedRatio, th.MaxDegradedRatioRegression))
	}
	if drop := base.MinRecoveryReentries - cand.MinRecoveryReentries; drop > th.MaxRecoveryReentriesDrop {
		failures = append(failures, fmt.Sprintf("simulation min recovery re-entries regressed by %d (%d -> %d, max drop %d)",
			drop, base.MinRecoveryReentries, cand.MinRecoveryReentries, th.MaxRecoveryReentriesDrop))
	}
	if pct := regressionPctFloat(base.MeanLatencyMs, cand.MeanLatencyMs); pct > th.MaxSimMeanLatencyRegressionPct {
		failures = append(failures, fmt.Sprintf("simulation mean latency regressed by %.2f%% (%.2f -> %.2f ms, max %.2f%%)",
			pct, base.MeanLatencyMs, cand.MeanLatencyMs, th.MaxSimMeanLatencyRegressionPct))
	}
	if pct := regressionPctFloat(base.P95LatencyMs, cand.P95LatencyMs); pct > th.MaxSimP95LatencyRegressionPct {
		failures = append(failures, fmt.Sprintf("simulation p95 latency regressed by %.2f%% (%.2f -> %.2f ms, max %.2f%%)",
			pct, base.P95LatencyMs, cand.P95LatencyMs, th.MaxSimP95LatencyRegressionPct))
	}
	if delta := cand.FailureRate - base.FailureRate; delta > th.MaxFailureRateRegression {
		failures = append(failures, fmt.Sprintf("simulation failure rate regressed by %.4f (%.4f -> %.4f, max %.4f)",
			delta, base.FailureRate, cand.FailureRate, th.MaxFailureRateRegression))
	}
	if pct := regressionPct(base.TotalCost, cand.TotalCost); pct > th.MaxCostRegressionPct {
		failures = append(failures, fmt.Sprintf("simulation total cost regressed by %.2f%% (%d -> %d, max %.2f%%)",
			pct, base.TotalCost, cand.TotalCost, th.MaxCostRegressionPct))
	}
	return failures
}

// suiteMedianLatencyShiftPct returns the positive median ns/op shift across a
// multi-benchmark suite (>= minBenchmarksForSuiteLatencyShift matched entries).
// When a shared runner experiences host-wide CPU contention, most unrelated
// benchmarks shift upward together; isolated regressions leave the median ~0%.
func suiteMedianLatencyShiftPct(baseline, candidate []BenchmarkMetric) float64 {
	if len(baseline) < minBenchmarksForSuiteLatencyShift || len(candidate) < minBenchmarksForSuiteLatencyShift {
		return 0
	}
	candByName := make(map[string]BenchmarkMetric, len(candidate))
	for _, b := range candidate {
		candByName[b.Name] = b
	}
	deltas := make([]float64, 0, len(baseline))
	for _, base := range baseline {
		if base.NsPerOp <= 0 {
			continue
		}
		cand, ok := candByName[base.Name]
		if !ok || cand.NsPerOp <= 0 {
			continue
		}
		deltas = append(deltas, regressionPct(base.NsPerOp, cand.NsPerOp))
	}
	if len(deltas) < minBenchmarksForSuiteLatencyShift {
		return 0
	}
	slices.Sort(deltas)
	mid := len(deltas) / 2
	var median float64
	if len(deltas)%2 == 1 {
		median = deltas[mid]
	} else {
		median = (deltas[mid-1] + deltas[mid]) / 2.0
	}
	if median <= 0 {
		return 0
	}
	return median
}

func compareBenchmarks(baseline, candidate []BenchmarkMetric, th CompareThresholds) []string {
	candByName := make(map[string]BenchmarkMetric, len(candidate))
	for _, b := range candidate {
		candByName[b.Name] = b
	}
	var suiteShiftPct float64
	if !th.SkipLatencyCheck {
		suiteShiftPct = suiteMedianLatencyShiftPct(baseline, candidate)
	}
	var failures []string
	for _, base := range baseline {
		cand, ok := candByName[base.Name]
		if !ok {
			failures = append(failures, fmt.Sprintf("benchmark %s missing from candidate results", base.Name))
			continue
		}
		if !th.SkipLatencyCheck {
			rawPct := regressionPct(base.NsPerOp, cand.NsPerOp)
			if suiteShiftPct > 0 && base.NsPerOp > 0 {
				adjBase := float64(base.NsPerOp) * (1.0 + suiteShiftPct/100.0)
				adjPct := regressionPctFloat(adjBase, float64(cand.NsPerOp))
				if adjPct > th.MaxLatencyRegressionPct {
					failures = append(failures, fmt.Sprintf("benchmark %s latency regressed by %.2f%% host-adjusted (raw %.2f%%, suite median +%.2f%%, %d -> %d ns/op, max %.2f%%)",
						base.Name, adjPct, rawPct, suiteShiftPct, base.NsPerOp, cand.NsPerOp, th.MaxLatencyRegressionPct))
				}
			} else if rawPct > th.MaxLatencyRegressionPct {
				failures = append(failures, fmt.Sprintf("benchmark %s latency regressed by %.2f%% (%d -> %d ns/op, max %.2f%%)",
					base.Name, rawPct, base.NsPerOp, cand.NsPerOp, th.MaxLatencyRegressionPct))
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
	if strings.TrimSpace(baseline.GOOS) == "" || strings.TrimSpace(baseline.GOARCH) == "" ||
		strings.TrimSpace(candidate.GOOS) == "" || strings.TrimSpace(candidate.GOARCH) == "" ||
		baseline.GOOS != candidate.GOOS || baseline.GOARCH != candidate.GOARCH {
		return []string{fmt.Sprintf("platform mismatch: baseline=%s/%s candidate=%s/%s",
			baseline.GOOS, baseline.GOARCH, candidate.GOOS, candidate.GOARCH)}
	}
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
	if len(candidate.Simulation.ScenarioViolations) > 0 {
		failures = append(failures, fmt.Sprintf("candidate failed %d scenario invariant(s): %s",
			len(candidate.Simulation.ScenarioViolations),
			strings.Join(candidate.Simulation.ScenarioViolations, "; ")))
	}
	if !th.AllowDigestDrift {
		failures = append(failures, compareDigests(baseline.Simulation.Seeds, candidate.Simulation.Seeds)...)
	}
	failures = append(failures, compareSimulationQuality(baseline.Simulation, candidate.Simulation, th)...)
	failures = append(failures, compareBenchmarks(baseline.Benchmarks, candidate.Benchmarks, th)...)
	return failures
}
