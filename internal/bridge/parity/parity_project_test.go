package parity

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

const parityProjectRepo = "GroepOnline/chefgroep-status"

func parityProjectDigest(seed string) string {
	return "sha256:" + strings.Repeat(seed, 64)
}

func parityProjectEvent(id, jobID, attemptID string, outcome domain.OutcomeClass, durationMS int64, createdAt time.Time) domain.Event {
	state := outcome.TerminalAttemptState()
	return domain.Event{
		Envelope: domain.Envelope{ID: id, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: createdAt, UpdatedAt: createdAt},
		Type:     "attempt.completed",
		Data: map[string]any{
			"attempt_id":           attemptID,
			"job_id":               jobID,
			"system_id":            "sys_01ARZ3NDEKTSV4RRFFQ69G5FAV",
			"state":                string(state),
			"outcome_class":        string(outcome),
			"measured_usage":       int64(3),
			"measured_duration_ms": durationMS,
			"log_complete":         true,
			"executor_digest":      parityProjectDigest("a"),
		},
	}
}

func parityProjectJob(jobID, headSHA, eventType string, createdAt time.Time) domain.Job {
	ref := "refs/heads/main"
	pullNumber := 0
	semantics := "EXACT_SOURCE_EVENT"
	triggerEvents := []string{"push"}
	if eventType == "pull_request" {
		ref = "feature-branch"
		pullNumber = 7
		semantics = "CANDIDATE_MERGE_EVENT"
		triggerEvents = []string{"pull_request"}
	}
	if eventType == "merge_group" {
		ref = "refs/heads/gh-readonly-queue/main/pr-7-3333333333333333333333333333333333333333"
		triggerEvents = []string{"merge_group"}
	}
	return domain.Job{
		Envelope:  domain.Envelope{ID: jobID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: createdAt, UpdatedAt: createdAt},
		PoolID:    "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		ProfileID: "prf_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		Impact: &domain.JobImpact{
			WorkloadID:        "verify",
			WorkloadVersion:   "v1",
			Repo:              parityProjectRepo,
			HeadSHA:           headSHA,
			FreshnessRef:      "refs/heads/main",
			TreeSHA:           strings.Repeat("2", 40),
			Command:           "echo ok",
			LockfileDigest:    parityProjectDigest("b"),
			Platform:          "linux/amd64",
			PolicyDigest:      parityProjectDigest("c"),
			ScanFreshnessSec:  300,
			ScannedAt:         createdAt,
			DependencyClosure: []domain.ImpactDependency{},
			SourceEvent: &domain.ImpactSourceEvent{
				EventType:                   eventType,
				Ref:                         ref,
				PullNumber:                  pullNumber,
				WorkflowPath:                ".github/workflows/ci.yml",
				WorkflowJobID:               "test-build",
				WorkflowBlobSHA:             strings.Repeat("3", 40),
				TriggerEvents:               triggerEvents,
				ExecutionSemantics:          semantics,
				SelectorState:               "STATIC",
				Selectors:                   []domain.ImpactWorkflowSelector{{Labels: []string{"chefgroep-ci-oci"}}},
				TargetUntrustedEphemeral:    true,
				Capabilities:                &domain.ImpactWorkflowCapabilities{WritePermissions: []string{}, PermissionResolution: "JOB_EXPLICIT", SecretReferences: []string{}},
				FindingCodes:                []string{},
				ClassificationMode:          domain.ImpactWorkflowClassificationMode,
				ClassificationSchemaVersion: domain.ImpactWorkflowClassificationSchemaVersion,
				ClassificationObservedAt:    createdAt,
			},
		},
	}
}

func startParityProjectAPIs(t *testing.T, events []domain.Event, jobs map[string]domain.Job) (string, string) {
	t.Helper()
	control := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || !strings.HasPrefix(r.URL.Path, "/v1/control/jobs/") {
			t.Errorf("control request %s %q", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		jobID := strings.TrimPrefix(r.URL.Path, "/v1/control/jobs/")
		job, ok := jobs[jobID]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(job)
	}))
	t.Cleanup(control.Close)
	telemetry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/v1/telemetry/events" {
			t.Errorf("telemetry request %s %q", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"items": events})
	}))
	t.Cleanup(telemetry.Close)
	return control.URL, telemetry.URL
}

func writeParityProjectCohort(t *testing.T, eventTypes ...string) string {
	t.Helper()
	eventType := "push"
	if len(eventTypes) != 0 {
		eventType = eventTypes[0]
	}
	return writeFile(t, "cohort.json", `{
  "schema_version": "ci03-shadow-cohort/v2",
  "repo": "GroepOnline/chefgroep-status",
  "workflow": ".github/workflows/ci.yml",
  "workflow_name": "ChefStatus CI",
  "runner_labels": ["chefgroep-ci-oci"],
  "minimum_events": 1,
  "minimum_comparisons": 1,
  "required_event_types": ["`+eventType+`"],
  "required_injections": ["none"],
  "required_gates": [{"job":"test-build","gate":"test-build","fixture_duration_scale":100}],
  "required_checks_evidence": {"type":"documented-required-checks","source_repository":"chefgroep-status","source_sha":"`+strings.Repeat("4", 40)+`","path":"docs/evidence.md","live_branch_protection":"not-verified"}
}`)
}

func invokeParityProjection(t *testing.T, controlURL, telemetryURL, cohortPath, outputPath string) (int, parityProjectionReport, string) {
	t.Helper()
	code, stdout, stderr := invoke(t, []string{
		"project-parity-evidence", "--control-url", controlURL, "--telemetry-url", telemetryURL,
		"--cohort", cohortPath, "--output", outputPath, "--stability-min-runs", "2",
		"--window-start", "2026-12-12T01:02:02Z", "--window-end", "2026-12-12T01:02:05Z",
	}, nil)
	var report parityProjectionReport
	if strings.TrimSpace(stdout) != "" {
		if err := json.Unmarshal([]byte(stdout), &report); err != nil {
			t.Fatalf("projection report is not JSON: %v\n%s", err, stdout)
		}
	}
	return code, report, stderr
}

func TestProjectParityEvidencePushRecord(t *testing.T) {
	now := time.Date(2026, 12, 12, 1, 2, 3, 0, time.UTC)
	headSHA := strings.Repeat("1", 40)
	jobID := "job_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	attemptID := "att_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	event := parityProjectEvent("evt_01ARZ3NDEKTSV4RRFFQ69G5FAV", jobID, attemptID, domain.OutcomeClassPassed, 2123, now)
	ignored := domain.Event{Envelope: domain.Envelope{ID: "evt_01ARZ3NDEKTSV4RRFFQ69G5FAW", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now}, Type: "job.created", Data: map[string]any{}}
	controlURL, telemetryURL := startParityProjectAPIs(t, []domain.Event{ignored, event}, map[string]domain.Job{jobID: parityProjectJob(jobID, headSHA, "push", now)})
	output := filepath.Join(t.TempDir(), "orchestrator.jsonl")

	code, report, stderr := invokeParityProjection(t, controlURL, telemetryURL, writeParityProjectCohort(t), output)
	if code != 0 {
		t.Fatalf("code=%d stderr=%q report=%+v", code, stderr, report)
	}
	if report.ScannedEvents != 2 || report.CompletionEvents != 1 || report.IgnoredEvents != 1 || report.ProjectedRecords != 1 || report.CostModel != parityProjectionCostModel || report.HistoryScanMode != "paginated_non_atomic_controlled_quiet_window" || report.WindowStart.IsZero() || report.WindowEnd.IsZero() {
		t.Fatalf("report=%+v", report)
	}
	records, err := loadParityJSONL(output)
	if err != nil || len(records) != 1 {
		t.Fatalf("load output len=%d err=%v", len(records), err)
	}
	var record parityRecord
	for _, item := range records {
		record = item
	}
	wantEventID := "direct-src-v1:push:GroepOnline/chefgroep-status:refs/heads/main:" + headSHA
	if record.EventID != wantEventID || record.Ref != "refs/heads/main" || record.HeadSHA != headSHA || record.Job != "test-build" || record.Gate != "test-build" || record.Injection != "none" {
		t.Fatalf("identity=%+v", record)
	}
	if record.Outcome != "success" || record.OutcomeClass != domain.OutcomeClassPassed || *record.DurationMS != 2123 || *record.CostMicros != 3000000 || record.CacheState != "disabled" || record.Stability != "unknown" || record.ArtifactMode != parityArtifactModeLogsOnly || len(record.ArtifactHashes) != 0 || record.LogComplete == nil || !*record.LogComplete {
		t.Fatalf("record=%+v", record)
	}
	info, err := os.Stat(output)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("output mode=%o, want 0600", info.Mode().Perm())
	}
}

func TestProjectParityEvidenceMeasurementWindowExcludesOutsideEvidence(t *testing.T) {
	now := time.Date(2026, 12, 12, 1, 2, 3, 0, time.UTC)
	headSHA := strings.Repeat("1", 40)
	jobID := "job_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	attemptID := "att_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	inside := parityProjectEvent("evt_01ARZ3NDEKTSV4RRFFQ69G5FAV", jobID, attemptID, domain.OutcomeClassPassed, 2123, now)
	outside := parityProjectEvent("evt_01ARZ3NDEKTSV4RRFFQ69G5FAW", "job_01ARZ3NDEKTSV4RRFFQ69G5FAW", "att_01ARZ3NDEKTSV4RRFFQ69G5FAW", domain.OutcomeClassPassed, 2123, now.Add(10*time.Second))
	controlURL, telemetryURL := startParityProjectAPIs(t, []domain.Event{outside, inside}, map[string]domain.Job{jobID: parityProjectJob(jobID, headSHA, "push", now)})
	output := filepath.Join(t.TempDir(), "orchestrator.jsonl")

	code, report, stderr := invokeParityProjection(t, controlURL, telemetryURL, writeParityProjectCohort(t), output)
	if code != 0 || report.OutsideWindowEvents != 1 || report.ProjectedRecords != 1 {
		t.Fatalf("code=%d stderr=%q report=%+v", code, stderr, report)
	}
}

func TestProjectParityEvidenceProjectsExactPullRequestMergeRecord(t *testing.T) {
	assertProjectedExactDirectParityRecord(t, "pull_request", "refs/pull/7/merge", strings.Repeat("5", 40))
}

func TestProjectParityEvidenceProjectsExactMergeGroupRecord(t *testing.T) {
	assertProjectedExactDirectParityRecord(t, "merge_group", "refs/heads/gh-readonly-queue/main/pr-7-3333333333333333333333333333333333333333", strings.Repeat("6", 40))
}

func assertProjectedExactDirectParityRecord(t *testing.T, eventType, ref, headSHA string) {
	t.Helper()
	now := time.Date(2026, 12, 12, 1, 2, 3, 0, time.UTC)
	jobID := "job_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	attemptID := "att_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	event := parityProjectEvent("evt_01ARZ3NDEKTSV4RRFFQ69G5FAV", jobID, attemptID, domain.OutcomeClassPassed, 2123, now)
	job := parityProjectJob(jobID, headSHA, eventType, now)
	job.Impact.FreshnessRef = ref
	controlURL, telemetryURL := startParityProjectAPIs(t, []domain.Event{event}, map[string]domain.Job{jobID: job})
	output := filepath.Join(t.TempDir(), "orchestrator.jsonl")

	code, report, stderr := invokeParityProjection(t, controlURL, telemetryURL, writeParityProjectCohort(t, eventType), output)
	if code != 0 || report.ProjectedRecords != 1 || report.SkippedCompletions != 0 {
		t.Fatalf("code=%d stderr=%q report=%+v", code, stderr, report)
	}
	records, err := loadParityJSONL(output)
	if err != nil || len(records) != 1 {
		t.Fatalf("load output len=%d err=%v", len(records), err)
	}
	wantEventID := "direct-src-v1:" + eventType + ":GroepOnline/chefgroep-status:" + ref + ":" + headSHA
	for _, record := range records {
		if record.EventID != wantEventID || record.Ref != ref || record.HeadSHA != headSHA || record.EventType != eventType {
			t.Fatalf("exact %s parity identity=%+v", eventType, record)
		}
	}
}

func TestProjectParityEvidenceRefusesMergeGroupFreshnessApproximation(t *testing.T) {
	now := time.Date(2026, 12, 12, 1, 2, 3, 0, time.UTC)
	headSHA := strings.Repeat("6", 40)
	jobID := "job_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	attemptID := "att_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	event := parityProjectEvent("evt_01ARZ3NDEKTSV4RRFFQ69G5FAV", jobID, attemptID, domain.OutcomeClassPassed, 2123, now)
	controlURL, telemetryURL := startParityProjectAPIs(t, []domain.Event{event}, map[string]domain.Job{jobID: parityProjectJob(jobID, headSHA, "merge_group", now)})
	output := filepath.Join(t.TempDir(), "orchestrator.jsonl")

	code, report, stderr := invokeParityProjection(t, controlURL, telemetryURL, writeParityProjectCohort(t, "merge_group"), output)
	if code == 0 {
		t.Fatalf("merge_group projection unexpectedly succeeded")
	}
	if report.SkippedCompletions != 1 || report.SkipReasons["merge_group_semantics_unproven"] != 1 || !strings.Contains(stderr, "no projectable cohort records") {
		t.Fatalf("code=%d stderr=%q report=%+v", code, stderr, report)
	}
	if _, err := os.Stat(output); !os.IsNotExist(err) {
		t.Fatalf("output exists after fail-closed projection: %v", err)
	}
}

func TestProjectParityEvidenceRefusesPullRequestMergeApproximation(t *testing.T) {
	now := time.Date(2026, 12, 12, 1, 2, 3, 0, time.UTC)
	headSHA := strings.Repeat("1", 40)
	jobID := "job_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	attemptID := "att_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	event := parityProjectEvent("evt_01ARZ3NDEKTSV4RRFFQ69G5FAV", jobID, attemptID, domain.OutcomeClassPassed, 2123, now)
	controlURL, telemetryURL := startParityProjectAPIs(t, []domain.Event{event}, map[string]domain.Job{jobID: parityProjectJob(jobID, headSHA, "pull_request", now)})
	output := filepath.Join(t.TempDir(), "orchestrator.jsonl")

	code, report, stderr := invokeParityProjection(t, controlURL, telemetryURL, writeParityProjectCohort(t), output)
	if code == 0 {
		t.Fatalf("pull_request projection unexpectedly succeeded")
	}
	if report.SkippedCompletions != 1 || report.SkipReasons["pull_request_merge_semantics_unproven"] != 1 || !strings.Contains(stderr, "no projectable cohort records") {
		t.Fatalf("code=%d stderr=%q report=%+v", code, stderr, report)
	}
	if _, err := os.Stat(output); !os.IsNotExist(err) {
		t.Fatalf("output exists after fail-closed projection: %v", err)
	}
}

func TestProjectParityEvidenceClassifiesRepeatedSubstantiveOutcomes(t *testing.T) {
	now := time.Date(2026, 12, 12, 1, 2, 3, 0, time.UTC)
	headSHA := strings.Repeat("1", 40)
	job1 := "job_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	job2 := "job_01ARZ3NDEKTSV4RRFFQ69G5FAW"
	att1 := "att_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	att2 := "att_01ARZ3NDEKTSV4RRFFQ69G5FAW"
	events := []domain.Event{
		parityProjectEvent("evt_01ARZ3NDEKTSV4RRFFQ69G5FAV", job1, att1, domain.OutcomeClassPassed, 2100, now),
		parityProjectEvent("evt_01ARZ3NDEKTSV4RRFFQ69G5FAW", job2, att2, domain.OutcomeClassPassed, 2200, now.Add(time.Second)),
	}
	jobs := map[string]domain.Job{
		job1: parityProjectJob(job1, headSHA, "push", now),
		job2: parityProjectJob(job2, headSHA, "push", now),
	}
	controlURL, telemetryURL := startParityProjectAPIs(t, events, jobs)
	output := filepath.Join(t.TempDir(), "orchestrator.jsonl")

	code, report, stderr := invokeParityProjection(t, controlURL, telemetryURL, writeParityProjectCohort(t), output)
	if code != 0 {
		t.Fatalf("code=%d stderr=%q report=%+v", code, stderr, report)
	}
	if report.ProjectedRecords != 1 || report.StabilityClassified != 1 {
		t.Fatalf("report=%+v", report)
	}
	records, err := loadParityJSONL(output)
	if err != nil || len(records) != 1 {
		t.Fatalf("load output len=%d err=%v", len(records), err)
	}
	for _, record := range records {
		if record.Stability != "stable" || *record.DurationMS != 2200 {
			t.Fatalf("record=%+v", record)
		}
	}
}

func TestProjectParityEvidenceMissingTerminalEvidenceFailsClosed(t *testing.T) {
	now := time.Date(2026, 12, 12, 1, 2, 3, 0, time.UTC)
	event := parityProjectEvent("evt_01ARZ3NDEKTSV4RRFFQ69G5FAV", "job_01ARZ3NDEKTSV4RRFFQ69G5FAV", "att_01ARZ3NDEKTSV4RRFFQ69G5FAV", domain.OutcomeClassPassed, 2123, now)
	delete(event.Data, "log_complete")
	jobID := "job_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	headSHA := strings.Repeat("1", 40)
	controlURL, telemetryURL := startParityProjectAPIs(t, []domain.Event{event}, map[string]domain.Job{jobID: parityProjectJob(jobID, headSHA, "push", now)})
	output := filepath.Join(t.TempDir(), "orchestrator.jsonl")

	code, report, stderr := invokeParityProjection(t, controlURL, telemetryURL, writeParityProjectCohort(t), output)
	if code == 0 {
		t.Fatalf("legacy incomplete projection unexpectedly succeeded")
	}
	if !strings.Contains(stderr, "cohort completion evidence") {
		t.Fatalf("stderr=%q report=%+v", stderr, report)
	}
}

func TestProjectParityEvidenceDuplicateTerminalAttemptFailsClosed(t *testing.T) {
	now := time.Date(2026, 12, 12, 1, 2, 3, 0, time.UTC)
	headSHA := strings.Repeat("1", 40)
	jobID := "job_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	attemptID := "att_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	events := []domain.Event{
		parityProjectEvent("evt_01ARZ3NDEKTSV4RRFFQ69G5FAV", jobID, attemptID, domain.OutcomeClassPassed, 2123, now),
		parityProjectEvent("evt_01ARZ3NDEKTSV4RRFFQ69G5FAW", jobID, attemptID, domain.OutcomeClassPassed, 2123, now.Add(time.Second)),
	}
	controlURL, telemetryURL := startParityProjectAPIs(t, events, map[string]domain.Job{jobID: parityProjectJob(jobID, headSHA, "push", now)})
	output := filepath.Join(t.TempDir(), "orchestrator.jsonl")

	code, _, stderr := invokeParityProjection(t, controlURL, telemetryURL, writeParityProjectCohort(t), output)
	if code == 0 || !strings.Contains(stderr, "duplicate terminal completion events") {
		t.Fatalf("code=%d stderr=%q, want duplicate attempt failure", code, stderr)
	}
}

func TestProjectParityEvidenceRefusesExistingOutput(t *testing.T) {
	now := time.Date(2026, 12, 12, 1, 2, 3, 0, time.UTC)
	headSHA := strings.Repeat("1", 40)
	jobID := "job_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	attemptID := "att_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	event := parityProjectEvent("evt_01ARZ3NDEKTSV4RRFFQ69G5FAV", jobID, attemptID, domain.OutcomeClassPassed, 2123, now)
	controlURL, telemetryURL := startParityProjectAPIs(t, []domain.Event{event}, map[string]domain.Job{jobID: parityProjectJob(jobID, headSHA, "push", now)})
	output := filepath.Join(t.TempDir(), "orchestrator.jsonl")
	if err := os.WriteFile(output, []byte("existing evidence\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	code, _, stderr := invokeParityProjection(t, controlURL, telemetryURL, writeParityProjectCohort(t), output)
	if code == 0 || !strings.Contains(stderr, "without replacing existing evidence") {
		t.Fatalf("code=%d stderr=%q, want existing output failure", code, stderr)
	}
	raw, err := os.ReadFile(output)
	if err != nil || string(raw) != "existing evidence\n" {
		t.Fatalf("existing output raw=%q err=%v", raw, err)
	}
}

func TestProjectParityEvidenceCohortCoverageFailsClosed(t *testing.T) {
	now := time.Date(2026, 12, 12, 1, 2, 3, 0, time.UTC)
	headSHA := strings.Repeat("1", 40)
	jobID := "job_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	attemptID := "att_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	event := parityProjectEvent("evt_01ARZ3NDEKTSV4RRFFQ69G5FAV", jobID, attemptID, domain.OutcomeClassPassed, 2123, now)
	controlURL, telemetryURL := startParityProjectAPIs(t, []domain.Event{event}, map[string]domain.Job{jobID: parityProjectJob(jobID, headSHA, "push", now)})
	cohortPath := writeParityProjectCohort(t)
	raw, err := os.ReadFile(cohortPath)
	if err != nil {
		t.Fatal(err)
	}
	cohortPath = writeFile(t, "cohort-incomplete.json", strings.Replace(string(raw), `"minimum_events": 1`, `"minimum_events": 2`, 1))
	output := filepath.Join(t.TempDir(), "orchestrator.jsonl")

	code, report, stderr := invokeParityProjection(t, controlURL, telemetryURL, cohortPath, output)
	if code == 0 || report.ProjectedRecords != 1 || !strings.Contains(stderr, "events=1 below minimum 2") {
		t.Fatalf("code=%d stderr=%q report=%+v, want cohort coverage failure", code, stderr, report)
	}
	if _, err := os.Stat(output); !os.IsNotExist(err) {
		t.Fatalf("incomplete cohort wrote comparator input: %v", err)
	}
}
