package parity

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func int64Pointer(value int64) *int64 {
	return &value
}

func parityOutcomeClass(outcome string) domain.OutcomeClass {
	switch outcome {
	case "success":
		return domain.OutcomeClassPassed
	case "timed_out":
		return domain.OutcomeClassInfraError
	case "cancelled":
		return domain.OutcomeClassCancelled
	default:
		return domain.OutcomeClassFailed
	}
}

func parityFixtureRecord(id, outcome string) parityRecord {
	complete := true
	duration := int64(10000)
	cost := int64(10000000)
	return parityRecord{
		EventID:        id,
		Repo:           testRepo,
		Ref:            "refs/pull/1/merge",
		HeadSHA:        "0123456789abcdef0123456789abcdef01234567",
		Workflow:       ".github/workflows/ci.yml",
		Job:            "test-build",
		Gate:           "test-build",
		EventType:      "pull_request",
		Injection:      "none",
		Outcome:        outcome,
		OutcomeClass:   parityOutcomeClass(outcome),
		DurationMS:     &duration,
		CostMicros:     &cost,
		CostModel:      parityCostModelRunnerBudgetV1,
		CacheState:     "hit",
		Stability:      "stable",
		ArtifactHashes: map[string]string{"test-log": "sha256:" + strings.Repeat("a", 64)},
		LogComplete:    &complete,
	}
}

func writeParityRecords(t *testing.T, name string, records ...parityRecord) string {
	t.Helper()
	var builder strings.Builder
	for _, record := range records {
		raw, err := json.Marshal(record)
		if err != nil {
			t.Fatal(err)
		}
		builder.Write(raw)
		builder.WriteByte('\n')
	}
	return writeFile(t, name, builder.String())
}

func decodeParityReport(t *testing.T, stdout string) parityReport {
	t.Helper()
	var report parityReport
	if err := json.Unmarshal([]byte(stdout), &report); err != nil {
		t.Fatalf("parity report is not JSON: %v\n%s", err, stdout)
	}
	return report
}

func TestParityReportMatchingRecords(t *testing.T) {
	incumbent := parityFixtureRecord("event-1", "success")
	orchestrator := incumbent
	orchestrator.DurationMS = int64Pointer(11000)
	orchestrator.CostMicros = int64Pointer(11000000)
	incumbentPath := writeParityRecords(t, "incumbent.jsonl", incumbent)
	orchestratorPath := writeParityRecords(t, "orchestrator.jsonl", orchestrator)

	code, out, errOut := invoke(t, []string{
		"parity-report", "--incumbent", incumbentPath, "--orchestrator", orchestratorPath,
		"--max-duration-increase-percent", "10", "--max-cost-increase-percent", "10",
		"--orchestrator-release", "fixture-release",
	}, nil)
	if code != 0 {
		t.Fatalf("code=%d stderr=%q", code, errOut)
	}
	report := decodeParityReport(t, out)
	if report.Kind != parityKind || report.SchemaVersion != paritySchemaVersion || report.GoNoGo != "go" || !report.ZeroFalseGreen || report.OrchestratorRelease != "fixture-release" || report.Limits.MaxDurationIncreasePercent != 10 || report.Limits.MaxCostIncreasePercent != 10 {
		t.Fatalf("report summary = %+v", report)
	}
	if report.Totals.Compared != 1 || report.Totals.Matches != 1 || report.Totals.Failures != 0 {
		t.Fatalf("totals = %+v", report.Totals)
	}
	if report.Entries[0].DurationDeltaMS != 1000 || report.Entries[0].CostDeltaMicros != 1000000 {
		t.Fatalf("entry = %+v", report.Entries[0])
	}
}

func TestParityReportLogsOnlyArtifactFreeRecords(t *testing.T) {
	incumbent := parityFixtureRecord("event-1", "success")
	incumbent.ArtifactHashes = map[string]string{}
	incumbent.ArtifactMode = parityArtifactModeLogsOnly
	incumbent.CacheState = "disabled"
	orchestrator := incumbent
	orchestrator.DurationMS = int64Pointer(10500)
	orchestrator.CostMicros = int64Pointer(11000000)
	incumbentPath := writeParityRecords(t, "incumbent.jsonl", incumbent)
	orchestratorPath := writeParityRecords(t, "orchestrator.jsonl", orchestrator)

	code, out, errOut := invoke(t, []string{
		"parity-report", "--incumbent", incumbentPath, "--orchestrator", orchestratorPath,
		"--max-duration-increase-percent", "10", "--max-cost-increase-percent", "10",
		"--orchestrator-release", "fixture-release",
	}, nil)
	if code != 0 {
		t.Fatalf("logs-only parity code=%d stderr=%q", code, errOut)
	}
	report := decodeParityReport(t, out)
	if report.GoNoGo != "go" || report.Totals.Matches != 1 || report.Totals.Uncomparable != 0 || len(report.Entries[0].Issues) != 0 {
		t.Fatalf("logs-only report = %+v", report)
	}
}

func TestParityReportFalseGreenIsNoGo(t *testing.T) {
	incumbent := parityFixtureRecord("event-1", "failure")
	incumbent.Injection = "tamper"
	orchestrator := incumbent
	orchestrator.Outcome = "success"
	orchestrator.OutcomeClass = domain.OutcomeClassPassed
	incumbentPath := writeParityRecords(t, "incumbent.jsonl", incumbent)
	orchestratorPath := writeParityRecords(t, "orchestrator.jsonl", orchestrator)

	code, out, _ := invoke(t, []string{
		"parity-report", "--incumbent", incumbentPath, "--orchestrator", orchestratorPath,
		"--max-duration-increase-percent", "100", "--max-cost-increase-percent", "100",
		"--orchestrator-release", "fixture-release",
	}, nil)
	if code == 0 {
		t.Fatal("false green unexpectedly passed")
	}
	report := decodeParityReport(t, out)
	if report.GoNoGo != "no-go" || report.ZeroFalseGreen || report.Totals.FalseGreen != 1 {
		t.Fatalf("report = %+v", report)
	}
	if !slices.Contains(report.Entries[0].Issues, "false_green") {
		t.Fatalf("issues = %v", report.Entries[0].Issues)
	}
}

func TestCompareParityEvidenceFailures(t *testing.T) {
	incumbent := parityFixtureRecord("event-1", "success")
	orchestrator := incumbent
	orchestrator.ArtifactHashes = map[string]string{}
	complete := false
	orchestrator.LogComplete = &complete
	orchestrator.DurationMS = int64Pointer(11501)
	orchestrator.CostMicros = int64Pointer(12000000)
	report := compareParity(
		map[parityKey]parityRecord{incumbent.key(): incumbent},
		map[parityKey]parityRecord{orchestrator.key(): orchestrator},
		parityLimits{MaxDurationIncreasePercent: 10, MaxCostIncreasePercent: 10},
	)
	issues := report.Entries[0].Issues
	for _, want := range []string{"artifact_missing", "log_incomplete", "duration_regression", "cost_regression"} {
		if !slices.Contains(issues, want) {
			t.Fatalf("issues %v missing %s", issues, want)
		}
	}
	if report.GoNoGo != "no-go" || report.Totals.Failures != 1 {
		t.Fatalf("report = %+v", report)
	}
}

func TestCompareParityStabilityIsUncomparable(t *testing.T) {
	for _, tt := range []struct {
		name         string
		incumbent    string
		orchestrator string
		want         string
	}{
		{"flaky incumbent", "flaky", "stable", "flaky_incumbent"},
		{"flaky orchestrator", "stable", "flaky", "flaky_orchestrator"},
		{"flaky both", "flaky", "flaky", "flaky_both"},
		{"unclassified", "unknown", "stable", "stability_unclassified"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			incumbent := parityFixtureRecord("event-1", "success")
			incumbent.Stability = tt.incumbent
			orchestrator := parityFixtureRecord("event-1", "success")
			orchestrator.Stability = tt.orchestrator
			report := compareParity(
				map[parityKey]parityRecord{incumbent.key(): incumbent},
				map[parityKey]parityRecord{orchestrator.key(): orchestrator},
				parityLimits{},
			)
			entry := report.Entries[0]
			if entry.Status != "uncomparable" || !slices.Contains(entry.Issues, tt.want) {
				t.Fatalf("entry = %+v", entry)
			}
			if report.Totals.Uncomparable != 1 || report.Totals.Matches != 0 || report.GoNoGo != "no-go" {
				t.Fatalf("report = %+v", report)
			}
		})
	}
}

func TestCompareParityMissingSidesAreUncomparable(t *testing.T) {
	incumbent := parityFixtureRecord("incumbent-only", "success")
	orchestrator := parityFixtureRecord("orchestrator-only", "success")
	report := compareParity(
		map[parityKey]parityRecord{incumbent.key(): incumbent},
		map[parityKey]parityRecord{orchestrator.key(): orchestrator},
		parityLimits{},
	)
	if report.Totals.Uncomparable != 2 || report.Totals.Compared != 0 || report.GoNoGo != "no-go" {
		t.Fatalf("report = %+v", report)
	}
	got := []string{report.Entries[0].Issues[0], report.Entries[1].Issues[0]}
	slices.Sort(got)
	if !slices.Equal(got, []string{"missing_incumbent", "missing_orchestrator"}) {
		t.Fatalf("missing-side issues = %v", got)
	}
}

func TestCompareParityIncumbentLogIsUncomparable(t *testing.T) {
	incumbent := parityFixtureRecord("event-1", "success")
	incomplete := false
	incumbent.LogComplete = &incomplete
	orchestrator := parityFixtureRecord("event-1", "success")
	report := compareParity(
		map[parityKey]parityRecord{incumbent.key(): incumbent},
		map[parityKey]parityRecord{orchestrator.key(): orchestrator},
		parityLimits{},
	)
	entry := report.Entries[0]
	if entry.Status != "uncomparable" || !slices.Contains(entry.Issues, "uncomparable_incumbent_log") {
		t.Fatalf("entry = %+v", entry)
	}
	if report.Totals.Uncomparable != 1 || report.Totals.Failures != 0 || report.GoNoGo != "no-go" {
		t.Fatalf("report = %+v", report)
	}
}

func TestParityOutcomeClassMapping(t *testing.T) {
	for _, tt := range []struct {
		class   domain.OutcomeClass
		outcome string
		valid   bool
	}{
		{domain.OutcomeClassPassed, "success", true},
		{domain.OutcomeClassPassed, "failure", false},
		{domain.OutcomeClassFailed, "failure", true},
		{domain.OutcomeClassMissingEvidence, "failure", true},
		{domain.OutcomeClassInfraError, "timed_out", true},
		{domain.OutcomeClassInfraError, "failure", true},
		{domain.OutcomeClassMissingEvidence, "timed_out", true},
		{domain.OutcomeClassTimedOut, "timed_out", true},
		{domain.OutcomeClassTimedOut, "failure", false},
		{domain.OutcomeClassSkipped, "cancelled", true},
		{domain.OutcomeClassCancelled, "cancelled", true},
		{domain.OutcomeClassSuperseded, "cancelled", true},
		{domain.OutcomeClassSuperseded, "success", false},
	} {
		record := parityFixtureRecord("event-1", "success")
		record.OutcomeClass = tt.class
		record.Outcome = tt.outcome
		err := validateParityOutcomeMapping(record)
		if (err == nil) != tt.valid {
			t.Fatalf("class=%s outcome=%s err=%v, want valid=%v", tt.class, tt.outcome, err, tt.valid)
		}
	}
}

func TestValidateParityArtifactModes(t *testing.T) {
	for _, tt := range []struct {
		name      string
		mode      string
		artifacts map[string]string
	}{
		{"legacy artifact evidence", "", map[string]string{"test-log": "sha256:" + strings.Repeat("a", 64)}},
		{"explicit artifact contract", parityArtifactModeContractRequired, map[string]string{"test-log": "sha256:" + strings.Repeat("a", 64)}},
		{"explicit logs-only", parityArtifactModeLogsOnly, map[string]string{}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			record := parityFixtureRecord("event-1", "success")
			record.ArtifactMode = tt.mode
			record.ArtifactHashes = tt.artifacts
			if err := validateParityRecord(record); err != nil {
				t.Fatalf("validateParityRecord() = %v", err)
			}
		})
	}
}

func TestLoadParityJSONLValidation(t *testing.T) {
	valid := parityFixtureRecord("event-1", "success")
	validRaw, err := json.Marshal(valid)
	if err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		name    string
		content string
		want    string
	}{
		{"blank line", "\n", "blank JSONL line"},
		{"unknown field", strings.Replace(string(validRaw), `"event_id"`, `"unexpected":1,"event_id"`, 1), "unknown field"},
		{"missing log complete", strings.Replace(string(validRaw), `,"log_complete":true`, "", 1), "log_complete is required"},
		{"missing duration", strings.Replace(string(validRaw), `,"duration_ms":10000`, "", 1), "duration_ms is required"},
		{"missing cost", strings.Replace(string(validRaw), `,"cost_micros":10000000`, "", 1), "cost_micros is required"},
		{"missing cost model", strings.Replace(string(validRaw), `,"cost_model":"runner_budget_seconds_microunits_v1"`, "", 1), "cost_model must not be empty"},
		{"bad cost model", strings.Replace(string(validRaw), `"cost_model":"runner_budget_seconds_microunits_v1"`, `"cost_model":"usd"`, 1), "cost_model"},
		{"inexact occupancy cost", strings.Replace(string(validRaw), `"cost_micros":10000000`, `"cost_micros":10000001`, 1), "cost_micros must be an exact integer number of budget seconds"},
		{"inconsistent budget cost", strings.Replace(string(validRaw), `"cost_micros":10000000`, `"cost_micros":11000000`, 1), "cost_micros must exactly equal ceiling(duration_ms/1000)"},
		{"missing artifact hashes", strings.Replace(string(validRaw), `,"artifact_hashes":{"test-log":"sha256:`+strings.Repeat("a", 64)+`"}`, "", 1), "artifact_hashes is required"},
		{"bad artifact mode", strings.Replace(string(validRaw), `"artifact_hashes"`, `"artifact_mode":"sometimes","artifact_hashes"`, 1), "artifact_mode"},
		{"logs-only with artifacts", strings.Replace(string(validRaw), `"artifact_hashes"`, `"artifact_mode":"logs-only","artifact_hashes"`, 1), "logs-only requires empty artifact_hashes"},
		{"missing stability", strings.Replace(string(validRaw), `,"stability":"stable"`, "", 1), "stability must not be empty"},
		{"bad stability", strings.Replace(string(validRaw), `"stability":"stable"`, `"stability":"sometimes"`, 1), "stability"},
		{"bad outcome class", strings.Replace(string(validRaw), `"outcome_class":"passed"`, `"outcome_class":"green"`, 1), "outcome_class"},
		{"inconsistent outcome class", strings.Replace(string(validRaw), `"outcome":"success"`, `"outcome":"failure"`, 1), "passed requires outcome success"},
		{"bad artifact hash", strings.Replace(string(validRaw), strings.Repeat("a", 64), "not-a-sha", 1), "sha256:<64 lowercase hex>"},
		{"bad head sha", strings.Replace(string(validRaw), "0123456789abcdef0123456789abcdef01234567", "not-a-sha", 1), "40 lowercase hex"},
		{"bad ref", strings.Replace(string(validRaw), "refs/pull/1/merge", "pull/1/merge", 1), "refs/ form"},
		{"duplicate", string(validRaw) + "\n" + string(validRaw) + "\n", "duplicate parity key"},
		{"duplicate object key", `{"event_id":"a","event_id":"b","repo":"o/r"}` + "\n", "duplicate object key"},
		{"trailing json", string(validRaw) + " {}\n", "trailing data"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			path := writeFile(t, "records.jsonl", tt.content)
			if _, err := loadParityJSONL(path); err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("err=%v; want %q", err, tt.want)
			}
		})
	}
}

func TestCompareParityEmptyArtifactsAreUncomparable(t *testing.T) {
	incumbent := parityFixtureRecord("event-1", "success")
	orchestrator := incumbent
	incumbent.ArtifactHashes = map[string]string{}
	orchestrator.ArtifactHashes = map[string]string{}
	report := compareParity(
		map[parityKey]parityRecord{incumbent.key(): incumbent},
		map[parityKey]parityRecord{orchestrator.key(): orchestrator},
		parityLimits{MaxDurationIncreasePercent: 10, MaxCostIncreasePercent: 10},
	)
	entry := report.Entries[0]
	if entry.Status != "uncomparable" {
		t.Fatalf("status = %q, want uncomparable; issues = %v", entry.Status, entry.Issues)
	}
	if !slices.Contains(entry.Issues, "artifact_evidence_missing") {
		t.Fatalf("issues %v missing artifact_evidence_missing", entry.Issues)
	}
}

func TestCompareParityArtifactModeMismatchIsUncomparable(t *testing.T) {
	incumbent := parityFixtureRecord("event-1", "success")
	incumbent.ArtifactHashes = map[string]string{}
	incumbent.ArtifactMode = parityArtifactModeLogsOnly
	orchestrator := incumbent
	orchestrator.ArtifactMode = ""
	report := compareParity(
		map[parityKey]parityRecord{incumbent.key(): incumbent},
		map[parityKey]parityRecord{orchestrator.key(): orchestrator},
		parityLimits{MaxDurationIncreasePercent: 10, MaxCostIncreasePercent: 10},
	)
	entry := report.Entries[0]
	if entry.Status != "uncomparable" || !slices.Contains(entry.Issues, "artifact_mode_mismatch") {
		t.Fatalf("entry = %+v", entry)
	}
	if report.Totals.Uncomparable != 1 || report.GoNoGo != "no-go" {
		t.Fatalf("report = %+v", report)
	}
}

func TestCompareParityCacheStateMismatchFails(t *testing.T) {
	incumbent := parityFixtureRecord("event-1", "success")
	orchestrator := incumbent
	orchestrator.CacheState = "miss"
	report := compareParity(
		map[parityKey]parityRecord{incumbent.key(): incumbent},
		map[parityKey]parityRecord{orchestrator.key(): orchestrator},
		parityLimits{MaxDurationIncreasePercent: 10, MaxCostIncreasePercent: 10},
	)
	entry := report.Entries[0]
	if !slices.Contains(entry.Issues, "cache_state_mismatch") {
		t.Fatalf("issues %v missing cache_state_mismatch", entry.Issues)
	}
	if entry.Status != "fail" {
		t.Fatalf("status = %q, want fail", entry.Status)
	}
}

func TestParityReportRequiresExplicitInputs(t *testing.T) {
	for i, args := range [][]string{
		{"parity-report"},
		{"parity-report", "--incumbent", "x"},
		{"parity-report", "--incumbent", "x", "--orchestrator", "y"},
		{"parity-report", "--incumbent", "x", "--orchestrator", "y", "--max-duration-increase-percent", "0", "--max-cost-increase-percent", "0"},
		{"parity-report", "--incumbent", "x", "--orchestrator", "y", "--max-duration-increase-percent", "-1", "--max-cost-increase-percent", "0", "--orchestrator-release", "fixture-release"},
	} {
		t.Run(fmt.Sprintf("case-%d", i), func(t *testing.T) {
			if code, _, _ := invoke(t, args, nil); code == 0 {
				t.Fatal("parity-report unexpectedly succeeded")
			}
		})
	}
}

func TestParityReportRequiresOrchestratorOutcomeClass(t *testing.T) {
	incumbent := parityFixtureRecord("event-1", "success")
	orchestrator := incumbent
	orchestrator.OutcomeClass = ""
	incumbentPath := writeParityRecords(t, "incumbent.jsonl", incumbent)
	orchestratorPath := writeParityRecords(t, "orchestrator.jsonl", orchestrator)
	code, _, errOut := invoke(t, []string{
		"parity-report", "--incumbent", incumbentPath, "--orchestrator", orchestratorPath,
		"--max-duration-increase-percent", "0", "--max-cost-increase-percent", "0",
		"--orchestrator-release", "fixture-release",
	}, nil)
	if code == 0 || !strings.Contains(errOut, "missing outcome_class") {
		t.Fatalf("code=%d stderr=%q", code, errOut)
	}
}

func TestParityReportRequiresOrchestratorRelease(t *testing.T) {
	record := parityFixtureRecord("event-1", "success")
	path := writeParityRecords(t, "records.jsonl", record)
	code, _, errOut := invoke(t, []string{
		"parity-report", "--incumbent", path, "--orchestrator", path,
		"--max-duration-increase-percent", "0", "--max-cost-increase-percent", "0",
	}, nil)
	if code == 0 || !strings.Contains(errOut, "--orchestrator-release is required") {
		t.Fatalf("code=%d stderr=%q", code, errOut)
	}
}

func TestRegressionBeyondLimitDoesNotOverflow(t *testing.T) {
	baseline := int64(1 << 62)
	if !regressionBeyondLimit(baseline, baseline+1, 0) {
		t.Fatal("zero-percent increase should fail")
	}
	if regressionBeyondLimit(baseline, baseline+1, int64(1<<62)) {
		t.Fatal("large explicit allowance overflowed")
	}
}

func TestParityReportFixtureCorpus(t *testing.T) {
	fixtureDir := filepath.Join("..", "..", "..", "docs", "ci03", "shadow-fixture")
	argsFor := func(orchestrator string) []string {
		return []string{
			"parity-report",
			"--incumbent", filepath.Join(fixtureDir, "incumbent.jsonl"),
			"--orchestrator", filepath.Join(fixtureDir, orchestrator),
			"--max-duration-increase-percent", "25",
			"--max-cost-increase-percent", "25",
			"--orchestrator-release", "fixture-release",
		}
	}
	code, out, errOut := invoke(t, argsFor("orchestrator.jsonl"), nil)
	if code != 0 {
		t.Fatalf("positive fixture code=%d stderr=%q", code, errOut)
	}
	positive := decodeParityReport(t, out)
	if positive.SchemaVersion != paritySchemaVersion || positive.GoNoGo != "go" || positive.Totals.Compared != 20 || positive.Totals.Matches != 20 || !positive.ZeroFalseGreen {
		t.Fatalf("positive fixture report = %+v", positive)
	}
	for _, entry := range positive.Entries {
		if entry.OrchestratorOutcomeClass == "" {
			t.Fatalf("positive fixture entry misses outcome class: %+v", entry)
		}
	}

	code, out, _ = invoke(t, argsFor("orchestrator-negative.jsonl"), nil)
	if code == 0 {
		t.Fatal("negative fixture unexpectedly passed")
	}
	negative := decodeParityReport(t, out)
	if negative.GoNoGo != "no-go" || negative.Totals.FalseGreen != 1 || negative.Totals.Failures != 4 || negative.Totals.Uncomparable != 2 {
		t.Fatalf("negative fixture report = %+v", negative)
	}
	for _, want := range []string{"artifact_mismatch", "cost_regression", "duration_regression", "false_green", "log_incomplete", "flaky_orchestrator", "stability_unclassified"} {
		found := false
		for _, entry := range negative.Entries {
			if slices.Contains(entry.Issues, want) {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("negative fixture does not detect %s", want)
		}
	}
}
