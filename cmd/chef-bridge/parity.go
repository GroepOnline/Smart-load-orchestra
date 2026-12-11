package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/big"
	"os"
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

// parityJSONFrame tracks one open JSON object or array while scanning.
type parityJSONFrame struct {
	isObj     bool
	expectKey bool
	keys      map[string]struct{}
}

// rejectDuplicateObjectKeys rejects JSON objects with a repeated key, which
// encoding/json would silently collapse with last-write-wins semantics.
func rejectDuplicateObjectKeys(raw []byte) error {
	stack := []parityJSONFrame{}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	for {
		tok, err := decoder.Token()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		switch t := tok.(type) {
		case json.Delim:
			switch t {
			case '{':
				stack = append(stack, parityJSONFrame{isObj: true, expectKey: true, keys: map[string]struct{}{}})
			case '[':
				stack = append(stack, parityJSONFrame{})
			case '}', ']':
				if len(stack) == 0 {
					return fmt.Errorf("unbalanced delimiter %q", string(t))
				}
				stack = stack[:len(stack)-1]
				markValueComplete(stack)
			}
		default:
			if err := markValue(stack, t); err != nil {
				return err
			}
		}
	}
}

func markValueComplete(stack []parityJSONFrame) {
	if len(stack) == 0 {
		return
	}
	top := &stack[len(stack)-1]
	if top.isObj {
		top.expectKey = true
	}
}

func markValue(stack []parityJSONFrame, value any) error {
	if len(stack) == 0 {
		return nil
	}
	top := &stack[len(stack)-1]
	if !top.isObj {
		// A scalar element of an array changes nothing.
		return nil
	}
	if top.expectKey {
		key, ok := value.(string)
		if !ok {
			return fmt.Errorf("object key must be a string")
		}
		if _, duplicate := top.keys[key]; duplicate {
			return fmt.Errorf("duplicate object key %q", key)
		}
		top.keys[key] = struct{}{}
		top.expectKey = false
		return nil
	}
	top.expectKey = true
	return nil
}

func loadParityJSONL(path string) (map[parityKey]parityRecord, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = file.Close() }()
	records := make(map[parityKey]parityRecord)
	reader := bufio.NewReader(file)
	lineNumber := 0
	for {
		rawLine, readErr := reader.ReadBytes('\n')
		if len(rawLine) > 0 {
			lineNumber++
			line := bytes.TrimSpace(rawLine)
			if len(line) == 0 {
				return nil, fmt.Errorf("%s:%d: blank JSONL line", path, lineNumber)
			}
			if err := rejectDuplicateObjectKeys(line); err != nil {
				return nil, fmt.Errorf("%s:%d: %w", path, lineNumber, err)
			}
			var record parityRecord
			decoder := json.NewDecoder(bytes.NewReader(line))
			decoder.DisallowUnknownFields()
			if err := decoder.Decode(&record); err != nil {
				return nil, fmt.Errorf("%s:%d: decode parity record: %w", path, lineNumber, err)
			}
			var trailing json.RawMessage
			if err := decoder.Decode(&trailing); err != io.EOF {
				return nil, fmt.Errorf("%s:%d: trailing data after parity record", path, lineNumber)
			}
			if err := validateParityRecord(record); err != nil {
				return nil, fmt.Errorf("%s:%d: %w", path, lineNumber, err)
			}
			key := record.key()
			if _, duplicate := records[key]; duplicate {
				return nil, fmt.Errorf("%s:%d: duplicate parity key %q", path, lineNumber, key.EventID)
			}
			records[key] = record
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return nil, fmt.Errorf("read %s: %w", path, readErr)
		}
	}
	if len(records) == 0 {
		return nil, fmt.Errorf("%s: no parity records", path)
	}
	return records, nil
}

func validateParityRecord(record parityRecord) error {
	for field, value := range map[string]string{
		"event_id":    record.EventID,
		"repo":        record.Repo,
		"ref":         record.Ref,
		"head_sha":    record.HeadSHA,
		"workflow":    record.Workflow,
		"job":         record.Job,
		"gate":        record.Gate,
		"event_type":  record.EventType,
		"injection":   record.Injection,
		"outcome":     record.Outcome,
		"cost_model":  record.CostModel,
		"cache_state": record.CacheState,
		"stability":   record.Stability,
	} {
		if value == "" {
			return fmt.Errorf("%s must not be empty", field)
		}
	}
	if !repoRe.MatchString(record.Repo) {
		return fmt.Errorf("repo must use owner/name form")
	}
	if !strings.HasPrefix(record.Ref, "refs/") {
		return fmt.Errorf("ref must use refs/ form")
	}
	if !headSHARe.MatchString(record.HeadSHA) {
		return fmt.Errorf("head_sha must be 40 lowercase hex characters")
	}
	if err := validateParityClassifiedFields(record); err != nil {
		return err
	}
	if err := validateParityMeasurements(record); err != nil {
		return err
	}
	if err := validateParityArtifacts(record.ArtifactHashes); err != nil {
		return err
	}
	return validateParityArtifactMode(record)
}

func validateParityClassifiedFields(record parityRecord) error {
	if !oneOf(record.EventType, "pull_request", "push", "merge_group") {
		return fmt.Errorf("event_type %q is unsupported", record.EventType)
	}
	if !oneOf(record.Injection, "none", "error", "timeout", "tamper", "cachemiss", "cancel", "supersede") {
		return fmt.Errorf("injection %q is unsupported", record.Injection)
	}
	if !oneOf(record.Outcome, "success", "failure", "cancelled", "timed_out") {
		return fmt.Errorf("outcome %q is unsupported", record.Outcome)
	}
	if record.OutcomeClass != "" {
		if !record.OutcomeClass.Valid() {
			return fmt.Errorf("outcome_class %q is unsupported", record.OutcomeClass)
		}
		if err := validateParityOutcomeMapping(record); err != nil {
			return err
		}
	}
	if !oneOf(record.CacheState, "hit", "miss", "disabled") {
		return fmt.Errorf("cache_state %q is unsupported", record.CacheState)
	}
	if !oneOf(record.Stability, "stable", "flaky", "unknown") {
		return fmt.Errorf("stability %q is unsupported", record.Stability)
	}
	return nil
}

func validateParityArtifactMode(record parityRecord) error {
	if !oneOf(record.ArtifactMode, "", parityArtifactModeLogsOnly, parityArtifactModeContractRequired) {
		return fmt.Errorf("artifact_mode %q is unsupported", record.ArtifactMode)
	}
	if record.ArtifactMode == parityArtifactModeLogsOnly && len(record.ArtifactHashes) != 0 {
		return fmt.Errorf("artifact_mode logs-only requires empty artifact_hashes")
	}
	return nil
}

func validateParityMeasurements(record parityRecord) error {
	if record.DurationMS == nil {
		return fmt.Errorf("duration_ms is required")
	}
	if record.CostMicros == nil {
		return fmt.Errorf("cost_micros is required")
	}
	if *record.DurationMS < 0 {
		return fmt.Errorf("duration_ms must not be negative")
	}
	if *record.CostMicros < 0 {
		return fmt.Errorf("cost_micros must not be negative")
	}
	if record.CostModel != parityCostModelRunnerBudgetV1 {
		return fmt.Errorf("cost_model %q is unsupported", record.CostModel)
	}
	if *record.CostMicros%1000000 != 0 {
		return fmt.Errorf("cost_micros must be an exact integer number of budget seconds in micro-units")
	}
	seconds := *record.DurationMS / 1000
	if *record.DurationMS%1000 != 0 {
		seconds++
	}
	if seconds > math.MaxInt64/1000000 || seconds*1000000 != *record.CostMicros {
		return fmt.Errorf("cost_micros must exactly equal ceiling(duration_ms/1000) budget seconds in micro-units")
	}
	if record.LogComplete == nil {
		return fmt.Errorf("log_complete is required")
	}
	return nil
}

func validateParityArtifacts(artifacts map[string]string) error {
	if artifacts == nil {
		return fmt.Errorf("artifact_hashes is required")
	}
	for name, hash := range artifacts {
		if name == "" {
			return fmt.Errorf("artifact name must not be empty")
		}
		if !artifactHashRe.MatchString(hash) {
			return fmt.Errorf("artifact %q hash must use sha256:<64 lowercase hex>", name)
		}
	}
	return nil
}

func validateParityOutcomeMapping(record parityRecord) error {
	switch record.OutcomeClass {
	case domain.OutcomeClassPassed:
		if record.Outcome != "success" {
			return fmt.Errorf("outcome_class passed requires outcome success")
		}
	case domain.OutcomeClassFailed, domain.OutcomeClassInfraError, domain.OutcomeClassMissingEvidence:
		if record.Outcome != "failure" && record.Outcome != "timed_out" {
			return fmt.Errorf("outcome_class %q requires outcome failure or timed_out", record.OutcomeClass)
		}
	case domain.OutcomeClassTimedOut:
		if record.Outcome != "timed_out" {
			return fmt.Errorf("outcome_class %q requires outcome timed_out", record.OutcomeClass)
		}
	case domain.OutcomeClassSkipped, domain.OutcomeClassCancelled, domain.OutcomeClassSuperseded:
		if record.Outcome != "cancelled" {
			return fmt.Errorf("outcome_class %q requires outcome cancelled", record.OutcomeClass)
		}
	}
	return nil
}

func requireOrchestratorOutcomeClasses(records map[parityKey]parityRecord) error {
	keys := make([]parityKey, 0, len(records))
	for key := range records {
		keys = append(keys, key)
	}
	slices.SortFunc(keys, func(a, b parityKey) int {
		return strings.Compare(a.sortString(), b.sortString())
	})
	for _, key := range keys {
		if records[key].OutcomeClass == "" {
			return fmt.Errorf("orchestrator record %q missing outcome_class", key.EventID)
		}
	}
	return nil
}

func oneOf(value string, allowed ...string) bool {
	return slices.Contains(allowed, value)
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
