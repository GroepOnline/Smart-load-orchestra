package main

import (
	"io"
	"math/big"
	"regexp"
	"slices"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

const (
	parityKind                         = "chef.bridge.parity_report"
	paritySchemaVersion                = "1.4"
	parityCostModelRunnerBudgetV1      = "runner_budget_seconds_microunits_v1"
	parityArtifactModeLogsOnly         = "logs-only"
	parityArtifactModeContractRequired = "artifact-contract-required"
)

var (
	artifactHashRe = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
	headSHARe      = regexp.MustCompile(`^[0-9a-f]{40}$`)
	repoRe         = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9-]*/[A-Za-z0-9_.-]+$`)
)

type parityLimits struct {
	MaxDurationIncreasePercent int64 `json:"max_duration_increase_percent"`
	MaxCostIncreasePercent     int64 `json:"max_cost_increase_percent"`
}

type parityKey struct {
	EventID   string `json:"event_id"`
	Repo      string `json:"repo"`
	Ref       string `json:"ref"`
	HeadSHA   string `json:"head_sha"`
	Workflow  string `json:"workflow"`
	Job       string `json:"job"`
	Gate      string `json:"gate"`
	EventType string `json:"event_type"`
	Injection string `json:"injection"`
}

type parityRecord struct {
	EventID        string              `json:"event_id"`
	Repo           string              `json:"repo"`
	Ref            string              `json:"ref"`
	HeadSHA        string              `json:"head_sha"`
	Workflow       string              `json:"workflow"`
	Job            string              `json:"job"`
	Gate           string              `json:"gate"`
	EventType      string              `json:"event_type"`
	Injection      string              `json:"injection"`
	Outcome        string              `json:"outcome"`
	OutcomeClass   domain.OutcomeClass `json:"outcome_class,omitempty"`
	DurationMS     *int64              `json:"duration_ms"`
	CostMicros     *int64              `json:"cost_micros"`
	CostModel      string              `json:"cost_model"`
	CacheState     string              `json:"cache_state"`
	Stability      string              `json:"stability"`
	ArtifactHashes map[string]string   `json:"artifact_hashes"`
	ArtifactMode   string              `json:"artifact_mode,omitempty"`
	LogComplete    *bool               `json:"log_complete"`
}

func (r parityRecord) key() parityKey {
	return parityKey{
		EventID:   r.EventID,
		Repo:      r.Repo,
		Ref:       r.Ref,
		HeadSHA:   r.HeadSHA,
		Workflow:  r.Workflow,
		Job:       r.Job,
		Gate:      r.Gate,
		EventType: r.EventType,
		Injection: r.Injection,
	}
}

func (k parityKey) sortString() string {
	return strings.Join([]string{k.EventID, k.Repo, k.Ref, k.HeadSHA, k.Workflow, k.Job, k.Gate, k.EventType, k.Injection}, "\x1f")
}

type parityEntry struct {
	Key                      parityKey `json:"key"`
	CostModel                string    `json:"cost_model,omitempty"`
	IncumbentOutcome         string    `json:"incumbent_outcome,omitempty"`
	OrchestratorOutcome      string    `json:"orchestrator_outcome,omitempty"`
	OrchestratorOutcomeClass string    `json:"orchestrator_outcome_class,omitempty"`
	DurationDeltaMS          int64     `json:"duration_delta_ms,omitempty"`
	CostDeltaMicros          int64     `json:"cost_delta_micros,omitempty"`
	Status                   string    `json:"status"`
	Issues                   []string  `json:"issues"`
}

type parityTotals struct {
	IncumbentRecords      int `json:"incumbent_records"`
	OrchestratorRecords   int `json:"orchestrator_records"`
	Compared              int `json:"compared"`
	Matches               int `json:"matches"`
	Failures              int `json:"failures"`
	Uncomparable          int `json:"uncomparable"`
	FalseGreen            int `json:"false_green"`
	FlakyIncumbent        int `json:"flaky_incumbent"`
	FlakyOrchestrator     int `json:"flaky_orchestrator"`
	FlakyBoth             int `json:"flaky_both"`
	StabilityUnclassified int `json:"stability_unclassified"`
}

type parityReport struct {
	Kind                string        `json:"kind"`
	SchemaVersion       string        `json:"schema_version"`
	OrchestratorRelease string        `json:"orchestrator_release"`
	Limits              parityLimits  `json:"limits"`
	Totals              parityTotals  `json:"totals"`
	ZeroFalseGreen      bool          `json:"zero_false_green"`
	GoNoGo              string        `json:"go_no_go"`
	Entries             []parityEntry `json:"entries"`
}

func compareParity(incumbent, orchestrator map[parityKey]parityRecord, limits parityLimits) parityReport {
	keys := unionParityKeys(incumbent, orchestrator)
	report := parityReport{
		Kind:          parityKind,
		SchemaVersion: paritySchemaVersion,
		Totals: parityTotals{
			IncumbentRecords:    len(incumbent),
			OrchestratorRecords: len(orchestrator),
		},
		Limits:  limits,
		Entries: make([]parityEntry, 0, len(keys)),
	}
	for _, key := range keys {
		inc, hasInc := incumbent[key]
		orch, hasOrch := orchestrator[key]
		entry := compareParityEntry(key, inc, hasInc, orch, hasOrch, limits)
		accumulateParityEntry(&report, entry, hasInc && hasOrch)
	}
	report.ZeroFalseGreen = report.Totals.FalseGreen == 0
	if report.Totals.Failures == 0 && report.Totals.Uncomparable == 0 && report.Totals.FalseGreen == 0 {
		report.GoNoGo = "go"
	} else {
		report.GoNoGo = "no-go"
	}
	return report
}

func unionParityKeys(incumbent, orchestrator map[parityKey]parityRecord) []parityKey {
	seen := make(map[parityKey]bool, len(incumbent)+len(orchestrator))
	keys := make([]parityKey, 0, len(incumbent)+len(orchestrator))
	for key := range incumbent {
		seen[key] = true
		keys = append(keys, key)
	}
	for key := range orchestrator {
		if !seen[key] {
			keys = append(keys, key)
		}
	}
	slices.SortFunc(keys, func(a, b parityKey) int {
		return strings.Compare(a.sortString(), b.sortString())
	})
	return keys
}

func compareParityEntry(key parityKey, incumbent parityRecord, hasIncumbent bool, orchestrator parityRecord, hasOrchestrator bool, limits parityLimits) parityEntry {
	entry := parityEntry{Key: key, Status: "pass", Issues: []string{}}
	if !hasIncumbent {
		entry.Status = "uncomparable"
		entry.Issues = append(entry.Issues, "missing_incumbent")
		return entry
	}
	if !hasOrchestrator {
		entry.Status = "uncomparable"
		entry.Issues = append(entry.Issues, "missing_orchestrator")
		return entry
	}
	entry.CostModel = orchestrator.CostModel
	entry.Issues = append(entry.Issues, compareCostModelEvidence(incumbent, orchestrator)...)
	entry.IncumbentOutcome = incumbent.Outcome
	entry.OrchestratorOutcome = orchestrator.Outcome
	entry.OrchestratorOutcomeClass = string(orchestrator.OutcomeClass)
	entry.DurationDeltaMS = *orchestrator.DurationMS - *incumbent.DurationMS
	entry.CostDeltaMicros = *orchestrator.CostMicros - *incumbent.CostMicros
	stabilityIssue := compareParityStability(incumbent.Stability, orchestrator.Stability)
	if stabilityIssue != "" {
		entry.Issues = append(entry.Issues, stabilityIssue)
	}
	if incumbent.Outcome != "success" && orchestrator.Outcome == "success" {
		entry.Issues = append(entry.Issues, "false_green")
	} else if incumbent.Outcome != orchestrator.Outcome && stabilityIssue == "" {
		entry.Issues = append(entry.Issues, "outcome_mismatch")
	}
	if incumbent.CacheState != orchestrator.CacheState {
		entry.Issues = append(entry.Issues, "cache_state_mismatch")
	}
	if !*incumbent.LogComplete {
		entry.Issues = append(entry.Issues, "uncomparable_incumbent_log")
	} else if !*orchestrator.LogComplete {
		entry.Issues = append(entry.Issues, "log_incomplete")
	}
	entry.Issues = append(entry.Issues, compareArtifactEvidence(incumbent, orchestrator)...)
	if regressionBeyondLimit(*incumbent.DurationMS, *orchestrator.DurationMS, limits.MaxDurationIncreasePercent) {
		entry.Issues = append(entry.Issues, "duration_regression")
	}
	if regressionBeyondLimit(*incumbent.CostMicros, *orchestrator.CostMicros, limits.MaxCostIncreasePercent) {
		entry.Issues = append(entry.Issues, "cost_regression")
	}
	if hasUncomparableParityIssue(entry.Issues) {
		entry.Status = "uncomparable"
	} else if len(entry.Issues) > 0 {
		entry.Status = "fail"
	}
	return entry
}

func compareParityStability(incumbent, orchestrator string) string {
	if incumbent == "unknown" || orchestrator == "unknown" {
		return "stability_unclassified"
	}
	if incumbent == "flaky" && orchestrator == "flaky" {
		return "flaky_both"
	}
	if incumbent == "flaky" {
		return "flaky_incumbent"
	}
	if orchestrator == "flaky" {
		return "flaky_orchestrator"
	}
	return ""
}

func hasUncomparableParityIssue(issues []string) bool {
	for _, issue := range issues {
		switch issue {
		case "uncomparable_incumbent_log", "stability_unclassified", "flaky_incumbent", "flaky_orchestrator", "flaky_both", "artifact_evidence_missing", "artifact_mode_mismatch", "cost_model_mismatch":
			return true
		}
	}
	return false
}

func compareCostModelEvidence(incumbent, orchestrator parityRecord) []string {
	if incumbent.CostModel != orchestrator.CostModel {
		return []string{"cost_model_mismatch"}
	}
	return nil
}

func compareArtifactEvidence(incumbent, orchestrator parityRecord) []string {
	issues := []string{}
	if incumbent.ArtifactMode != orchestrator.ArtifactMode {
		issues = append(issues, "artifact_mode_mismatch")
	}
	if len(incumbent.ArtifactHashes) == 0 && len(orchestrator.ArtifactHashes) == 0 {
		if incumbent.ArtifactMode == parityArtifactModeLogsOnly && orchestrator.ArtifactMode == parityArtifactModeLogsOnly {
			return dedupeIssues(issues)
		}
		// Without an explicit logs-only artifact contract, two empty artifact
		// maps prove nothing; never read them as parity.
		return dedupeIssues(append(issues, "artifact_evidence_missing"))
	}
	return append(issues, compareArtifactHashes(incumbent.ArtifactHashes, orchestrator.ArtifactHashes)...)
}

func compareArtifactHashes(incumbent, orchestrator map[string]string) []string {
	issues := []string{}
	for name, incumbentHash := range incumbent {
		orchestratorHash, ok := orchestrator[name]
		if !ok {
			issues = append(issues, "artifact_missing")
			continue
		}
		if orchestratorHash != incumbentHash {
			issues = append(issues, "artifact_mismatch")
		}
	}
	for name := range orchestrator {
		if _, ok := incumbent[name]; !ok {
			issues = append(issues, "artifact_mismatch")
		}
	}
	return dedupeIssues(issues)
}

func regressionBeyondLimit(baseline, actual, increasePercent int64) bool {
	if actual <= baseline {
		return false
	}
	if baseline == 0 {
		return actual > 0
	}
	actualHundredths := new(big.Int).Mul(big.NewInt(actual), big.NewInt(100))
	allowedPercent := new(big.Int).Add(big.NewInt(increasePercent), big.NewInt(100))
	allowed := new(big.Int).Mul(big.NewInt(baseline), allowedPercent)
	return actualHundredths.Cmp(allowed) > 0
}

func dedupeIssues(issues []string) []string {
	slices.Sort(issues)
	return slices.Compact(issues)
}

func accumulateParityEntry(report *parityReport, entry parityEntry, compared bool) {
	if compared {
		report.Totals.Compared++
	}
	if slices.Contains(entry.Issues, "false_green") {
		report.Totals.FalseGreen++
	}
	if slices.Contains(entry.Issues, "flaky_incumbent") {
		report.Totals.FlakyIncumbent++
	}
	if slices.Contains(entry.Issues, "flaky_orchestrator") {
		report.Totals.FlakyOrchestrator++
	}
	if slices.Contains(entry.Issues, "flaky_both") {
		report.Totals.FlakyBoth++
	}
	if slices.Contains(entry.Issues, "stability_unclassified") {
		report.Totals.StabilityUnclassified++
	}
	if entry.Status == "uncomparable" {
		report.Totals.Uncomparable++
	} else if len(entry.Issues) > 0 {
		report.Totals.Failures++
	} else {
		report.Totals.Matches++
	}
	report.Entries = append(report.Entries, entry)
}

func cmdParityReport(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("parity-report", stderr)
	incumbentPath := fs.String("incumbent", "", "path to incumbent JSONL results (required)")
	orchestratorPath := fs.String("orchestrator", "", "path to orchestrator JSONL results (required)")
	durationLimit := fs.Int64("max-duration-increase-percent", -1, "maximum allowed orchestrator duration increase percent (required)")
	costLimit := fs.Int64("max-cost-increase-percent", -1, "maximum allowed orchestrator cost increase percent (required)")
	orchestratorRelease := fs.String("orchestrator-release", "", "exact orchestrator release or build identifier (required)")
	if code := parseFlags(fs, args); code >= 0 {
		return code
	}
	if fs.NArg() != 0 {
		warn(stderr, "chef-bridge parity-report: unexpected arguments: %v\n", fs.Args())
		return 1
	}
	if *incumbentPath == "" || *orchestratorPath == "" {
		warn(stderr, "chef-bridge parity-report: --incumbent and --orchestrator are required\n")
		return 1
	}
	if *durationLimit < 0 || *costLimit < 0 {
		warn(stderr, "chef-bridge parity-report: increase limits must be >= 0\n")
		return 1
	}
	if strings.TrimSpace(*orchestratorRelease) == "" {
		warn(stderr, "chef-bridge parity-report: --orchestrator-release is required\n")
		return 1
	}
	incumbent, err := loadParityJSONL(*incumbentPath)
	if err != nil {
		warn(stderr, "chef-bridge parity-report: incumbent: %v\n", err)
		return 1
	}
	orchestrator, err := loadParityJSONL(*orchestratorPath)
	if err != nil {
		warn(stderr, "chef-bridge parity-report: orchestrator: %v\n", err)
		return 1
	}
	if err := requireOrchestratorOutcomeClasses(orchestrator); err != nil {
		warn(stderr, "chef-bridge parity-report: orchestrator: %v\n", err)
		return 1
	}
	report := compareParity(incumbent, orchestrator, parityLimits{
		MaxDurationIncreasePercent: *durationLimit,
		MaxCostIncreasePercent:     *costLimit,
	})
	report.OrchestratorRelease = *orchestratorRelease
	if err := printJSON(stdout, report); err != nil {
		warn(stderr, "chef-bridge parity-report: %v\n", err)
		return 1
	}
	if report.GoNoGo != "go" {
		return 1
	}
	return 0
}
