package main

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbsim"
)

const ledgerSchemaVersion = "1.0"

// SeedReport summarizes simulation metrics and digest for a single seed.
type SeedReport struct {
	Seed                byte     `json:"seed"`
	Digest              string   `json:"digest"`
	GoldenMatch         bool     `json:"golden_match"`
	Decisions           int      `json:"decisions"`
	DeadSelectors       int      `json:"dead_selectors"`
	Admissions          int      `json:"admissions"`
	Escalations         int      `json:"escalations"`
	OfflineAssigns      int      `json:"offline_assigns"`
	PSIAssigns          int      `json:"psi_assigns"`
	SafetyViolations    int      `json:"safety_violations"`
	DegradedRatio       float64  `json:"degraded_ratio"`
	RecoveryReentries   int      `json:"recovery_reentries"`
	MeanLatencyMs       float64  `json:"mean_latency_ms"`
	P95LatencyMs        int64    `json:"p95_latency_ms"`
	FailureRate         float64  `json:"failure_rate"`
	TotalCost           int64    `json:"total_cost"`
	InvariantViolations []string `json:"invariant_violations,omitempty"`
}

// SimulationReport aggregates metrics across all 10 deterministic seeds.
type SimulationReport struct {
	SeedCount             int                     `json:"seed_count"`
	TotalDecisions        int                     `json:"total_decisions"`
	TotalOfflineAssigns   int                     `json:"total_offline_assigns"`
	TotalPSIAssigns       int                     `json:"total_psi_assigns"`
	TotalSafetyViolations int                     `json:"total_safety_violations"`
	MeanDegradedRatio     float64                 `json:"mean_degraded_ratio"`
	MinRecoveryReentries  int                     `json:"min_recovery_reentries"`
	MeanLatencyMs         float64                 `json:"mean_latency_ms"`
	P95LatencyMs          float64                 `json:"p95_latency_ms"`
	FailureRate           float64                 `json:"failure_rate"`
	TotalCost             int64                   `json:"total_cost"`
	AllGoldenMatch        bool                    `json:"all_golden_match"`
	InvariantViolations   []string                `json:"invariant_violations,omitempty"`
	Scenarios             []ilbsim.ScenarioResult `json:"scenarios,omitempty"`
	ScenarioViolations    []string                `json:"scenario_violations,omitempty"`
	Seeds                 []SeedReport            `json:"seeds"`
}

// LedgerRecord is one versioned JSONL experiment record.
type LedgerRecord struct {
	SchemaVersion string            `json:"schema_version"`
	TimestampUTC  string            `json:"timestamp_utc"`
	GitSHA        string            `json:"git_sha"`
	GOOS          string            `json:"goos"`
	GOARCH        string            `json:"goarch"`
	GoVersion     string            `json:"go_version"`
	PolicySource  string            `json:"policy_source"`
	PolicyDigest  string            `json:"policy_digest"`
	Simulation    SimulationReport  `json:"simulation"`
	Benchmarks    []BenchmarkMetric `json:"benchmarks"`
}

func buildSimulationReport(suite ilbsim.SuiteResult, scenarios []ilbsim.ScenarioResult) SimulationReport {
	report := SimulationReport{
		SeedCount:      len(suite.Seeds),
		AllGoldenMatch: len(suite.Seeds) == ilbsim.SeedCount,
		Scenarios:      scenarios,
		Seeds:          make([]SeedReport, 0, len(suite.Seeds)),
	}
	var sumDegradedRatio float64
	var sumP95Latency int64
	var totalOutcomes int
	var totalFailures int
	var totalLatencyMs int64
	for i, res := range suite.Seeds {
		violations := ilbsim.CheckSeed(res)
		goldenMatch := int(res.Seed) < len(ilbsim.GoldenDigests) && res.Digest == ilbsim.GoldenDigests[res.Seed]
		if !goldenMatch {
			report.AllGoldenMatch = false
		}
		degradedRatio := res.Stats.DegradedRatio()
		reentries := res.Stats.RecoveryReentries()
		if i == 0 || reentries < report.MinRecoveryReentries {
			report.MinRecoveryReentries = reentries
		}
		sumDegradedRatio += degradedRatio
		out := res.Stats.Outcomes
		totalOutcomes += out.Count
		totalFailures += out.Failures
		totalLatencyMs += out.TotalLatencyMs
		sumP95Latency += out.P95LatencyMs
		report.TotalCost += out.TotalCost
		report.TotalDecisions += res.Stats.Decisions
		report.TotalOfflineAssigns += res.Stats.OfflineAssigns
		report.TotalPSIAssigns += res.Stats.PSIAssigns
		report.TotalSafetyViolations += res.Stats.SafetyViolations()
		for _, v := range violations {
			report.InvariantViolations = append(report.InvariantViolations, fmt.Sprintf("seed %d: %s", res.Seed, v))
		}
		report.Seeds = append(report.Seeds, SeedReport{
			Seed:                res.Seed,
			Digest:              res.Digest,
			GoldenMatch:         goldenMatch,
			Decisions:           res.Stats.Decisions,
			DeadSelectors:       res.Stats.DeadSelectors,
			Admissions:          res.Stats.Admissions,
			Escalations:         res.Stats.Escalations,
			OfflineAssigns:      res.Stats.OfflineAssigns,
			PSIAssigns:          res.Stats.PSIAssigns,
			SafetyViolations:    res.Stats.SafetyViolations(),
			DegradedRatio:       degradedRatio,
			RecoveryReentries:   reentries,
			MeanLatencyMs:       out.MeanLatencyMs,
			P95LatencyMs:        out.P95LatencyMs,
			FailureRate:         out.FailureRate,
			TotalCost:           out.TotalCost,
			InvariantViolations: violations,
		})
	}
	if len(suite.Seeds) > 0 {
		report.MeanDegradedRatio = sumDegradedRatio / float64(len(suite.Seeds))
		report.P95LatencyMs = float64(sumP95Latency) / float64(len(suite.Seeds))
	}
	if totalOutcomes > 0 {
		report.MeanLatencyMs = float64(totalLatencyMs) / float64(totalOutcomes)
		report.FailureRate = float64(totalFailures) / float64(totalOutcomes)
	}
	for _, sc := range scenarios {
		for _, v := range sc.Violations {
			report.ScenarioViolations = append(report.ScenarioViolations, fmt.Sprintf("scenario %s: %s", sc.Name, v))
		}
	}
	return report
}

func resolveGitSHA() string {
	out, err := exec.Command("git", "rev-parse", "HEAD").Output()
	if err != nil {
		return "unknown"
	}
	sha := strings.TrimSpace(string(out))
	if sha == "" {
		return "unknown"
	}
	return sha
}

func newLedgerRecord(
	gitSHA string,
	now time.Time,
	policySource string,
	polDigest string,
	sim SimulationReport,
	benchmarks []BenchmarkMetric,
) LedgerRecord {
	return LedgerRecord{
		SchemaVersion: ledgerSchemaVersion,
		TimestampUTC:  now.UTC().Format(time.RFC3339),
		GitSHA:        gitSHA,
		GOOS:          runtime.GOOS,
		GOARCH:        runtime.GOARCH,
		GoVersion:     runtime.Version(),
		PolicySource:  policySource,
		PolicyDigest:  polDigest,
		Simulation:    sim,
		Benchmarks:    benchmarks,
	}
}

func writeLedgerRecord(ledgerPath string, stdout io.Writer, rec LedgerRecord) error {
	line, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("marshal ledger record: %w", err)
	}
	line = append(line, '\n')
	if strings.TrimSpace(ledgerPath) == "" {
		_, err = stdout.Write(line)
		return err
	}
	if dir := filepath.Dir(ledgerPath); dir != "" && dir != "." {
		if mkErr := os.MkdirAll(dir, 0o755); mkErr != nil {
			return fmt.Errorf("create ledger directory %s: %w", dir, mkErr)
		}
	}
	f, err := os.OpenFile(ledgerPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("open ledger %s: %w", ledgerPath, err)
	}
	if _, err := f.Write(line); err != nil {
		_ = f.Close()
		return fmt.Errorf("append ledger %s: %w", ledgerPath, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("close ledger %s: %w", ledgerPath, err)
	}
	return nil
}
