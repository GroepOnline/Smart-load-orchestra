package evidencepublish

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	githubbridge "github.com/GroepOnline/Smart-load-orchestra/internal/github"
)

const testDigest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

type fakeControl struct {
	job        domain.Job
	err        error
	attempt    domain.Attempt
	attemptErr error
}

func (f fakeControl) GetJob(context.Context, string) (domain.Job, error) { return f.job, f.err }

func (f fakeControl) GetAttempt(context.Context, string) (domain.Attempt, error) {
	return f.attempt, f.attemptErr
}

type checkCall struct {
	kind string
	id   int64
	in   any
}

type fakeChecks struct {
	runs                 []githubbridge.CheckRun
	calls                []checkCall
	listErr              error
	createErr            error
	updateErr            error
	createDuplicateProof bool
}

func (f *fakeChecks) ListCheckRunsForRef(context.Context, string, string, string) ([]githubbridge.CheckRun, error) {
	return append([]githubbridge.CheckRun(nil), f.runs...), f.listErr
}

func (f *fakeChecks) CreateCheckRun(_ context.Context, _, _ string, in githubbridge.CreateCheckRunInput) (int64, error) {
	f.calls = append(f.calls, checkCall{kind: "create", in: in})
	if f.createErr == nil {
		f.runs = append(f.runs, githubbridge.CheckRun{ID: 123, Name: in.Name, HeadSHA: in.HeadSHA, ExternalID: in.ExternalID})
		if f.createDuplicateProof {
			f.runs = append(f.runs, githubbridge.CheckRun{ID: 124, Name: in.Name, HeadSHA: in.HeadSHA, ExternalID: in.ExternalID})
		}
	}
	return 123, f.createErr
}

func (f *fakeChecks) UpdateCheckRun(_ context.Context, _, _ string, id int64, in githubbridge.UpdateCheckRunInput) error {
	f.calls = append(f.calls, checkCall{kind: "update", id: id, in: in})
	return f.updateErr
}

func testCompletionEvent() domain.Event {
	now := time.Date(2026, 12, 11, 1, 2, 3, 0, time.UTC)
	return domain.Event{
		ID: "evt_01ARZ3NDEKTSV4RRFFQ69G5FAV", CreatedAt: now, UpdatedAt: now, Revision: 1, SchemaVersion: domain.SchemaV1,
		Type: "attempt.completed",
		Data: map[string]any{
			"attempt_id":           "att_01ARZ3NDEKTSV4RRFFQ69G5FAV",
			"job_id":               "job_01ARZ3NDEKTSV4RRFFQ69G5FAV",
			"system_id":            "sys_01ARZ3NDEKTSV4RRFFQ69G5FAV",
			"state":                string(domain.AttemptSucceeded),
			"outcome_class":        string(domain.OutcomeClassPassed),
			"measured_usage":       int64(42),
			"measured_duration_ms": int64(4123),
			"log_complete":         true,
			"executor_digest":      testDigest,
		},
	}
}

func testJob() domain.Job {
	return domain.Job{
		ID: "job_01ARZ3NDEKTSV4RRFFQ69G5FAV", Revision: 1, SchemaVersion: domain.SchemaV1,
		PoolID:    "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		ProfileID: "prf_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		Impact: &domain.JobImpact{
			WorkloadID:        "verify-unit",
			WorkloadVersion:   "v1",
			Repo:              "GroepOnline/private-repo",
			HeadSHA:           "0123456789abcdef0123456789abcdef01234567",
			TreeSHA:           "89abcdef0123456789abcdef0123456789abcdef",
			Command:           "go test ./...",
			LockfileDigest:    "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
			Platform:          "linux/amd64",
			PolicyDigest:      "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
			ScanFreshnessSec:  300,
			ScannedAt:         time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC),
			DependencyClosure: []domain.ImpactDependency{},
			SourceEvent: &domain.ImpactSourceEvent{
				EventType:                   "pull_request",
				Ref:                         "feature-branch",
				PullNumber:                  7,
				WorkflowPath:                ".github/workflows/verify.yml",
				WorkflowJobID:               "unit",
				WorkflowBlobSHA:             "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
				TriggerEvents:               []string{"pull_request"},
				ExecutionSemantics:          "CANDIDATE_MERGE_EVENT",
				SelectorState:               "STATIC",
				Selectors:                   []domain.ImpactWorkflowSelector{{Labels: []string{"chefgroep-ci-oci"}}},
				Capabilities:                &domain.ImpactWorkflowCapabilities{WritePermissions: []string{}, PermissionResolution: "JOB_EXPLICIT", SecretReferences: []string{}},
				FindingCodes:                []string{},
				ClassificationMode:          domain.ImpactWorkflowClassificationMode,
				ClassificationSchemaVersion: domain.ImpactWorkflowClassificationSchemaVersion,
				ClassificationObservedAt:    time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC),
			},
		},
	}
}

func newTestPublisher(control ControlPlane, checks *fakeChecks) *Publisher {
	return &Publisher{Control: control, Checks: checks, DetailsBaseURL: "https://telemetry.example.test/"}
}

func TestPublishCompletionCreatesExactNamespacedCheckRun(t *testing.T) {
	checks := &fakeChecks{}
	publisher := newTestPublisher(fakeControl{job: testJob()}, checks)
	if err := publisher.PublishCompletion(context.Background(), testCompletionEvent()); err != nil {
		t.Fatalf("PublishCompletion: %v", err)
	}
	if len(checks.calls) != 1 || checks.calls[0].kind != "create" {
		t.Fatalf("calls = %#v, want one create", checks.calls)
	}
	in := checks.calls[0].in.(githubbridge.CreateCheckRunInput)
	if in.Name != CheckName {
		t.Fatalf("name = %q, want %q", in.Name, CheckName)
	}
	if in.ExternalID != "smart-local-ci:v1:job_01ARZ3NDEKTSV4RRFFQ69G5FAV:att_01ARZ3NDEKTSV4RRFFQ69G5FAV" {
		t.Fatalf("external id = %q", in.ExternalID)
	}
	if in.Conclusion != "success" || in.Status != "completed" {
		t.Fatalf("status/conclusion = %q/%q", in.Status, in.Conclusion)
	}
	if in.Output == nil || !strings.Contains(in.Output.Text, testDigest) || !strings.Contains(in.Output.Text, "measured_duration_ms:") || !strings.Contains(in.Output.Text, "4123") || !strings.Contains(in.Output.Text, "log_complete:") || !strings.Contains(in.Output.Text, "true") || strings.Contains(in.Output.Text, "raw log payload") {
		t.Fatalf("output does not contain exact digest/duration metadata or contains forbidden raw logs: %#v", in.Output)
	}
	if strings.Contains(in.Name, "required") {
		t.Fatalf("check name must not use a required-check namespace: %q", in.Name)
	}
}

func TestPublishCompletionUpdatesExistingExternalIDWithoutDuplicate(t *testing.T) {
	externalID := "smart-local-ci:v1:job_01ARZ3NDEKTSV4RRFFQ69G5FAV:att_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	checks := &fakeChecks{runs: []githubbridge.CheckRun{{ID: 99, Name: CheckName, HeadSHA: testJob().Impact.HeadSHA, ExternalID: externalID}}}
	publisher := newTestPublisher(fakeControl{job: testJob()}, checks)
	if err := publisher.PublishCompletion(context.Background(), testCompletionEvent()); err != nil {
		t.Fatalf("PublishCompletion: %v", err)
	}
	if len(checks.calls) != 1 || checks.calls[0].kind != "update" || checks.calls[0].id != 99 {
		t.Fatalf("calls = %#v, want one update id 99", checks.calls)
	}
}

func TestPublishCompletionFailsClosedOnDuplicateOrCollidingRemoteEvidence(t *testing.T) {
	externalID := "smart-local-ci:v1:job_01ARZ3NDEKTSV4RRFFQ69G5FAV:att_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	for _, tc := range []struct {
		name string
		runs []githubbridge.CheckRun
	}{
		{"duplicate", []githubbridge.CheckRun{{ID: 1, ExternalID: externalID}, {ID: 2, ExternalID: externalID}}},
		{"collision", []githubbridge.CheckRun{{ID: 1, Name: "required/check", ExternalID: externalID, HeadSHA: testJob().Impact.HeadSHA}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checks := &fakeChecks{runs: tc.runs}
			publisher := newTestPublisher(fakeControl{job: testJob()}, checks)
			if err := publisher.PublishCompletion(context.Background(), testCompletionEvent()); err == nil {
				t.Fatal("PublishCompletion succeeded; want fail-closed error")
			}
			if len(checks.calls) != 0 {
				t.Fatalf("mutation calls = %#v, want none", checks.calls)
			}
		})
	}
}

func TestPublisherRejectsTrustedBaseSourceImpact(t *testing.T) {
	control := &fakeControl{job: testJob()}
	control.job.Impact.SourceEvent.EventType = "pull_request_target"
	control.job.Impact.SourceEvent.ExecutionSemantics = "TRUSTED_BASE_EVENT"
	control.job.Impact.SourceEvent.TriggerEvents = []string{"pull_request_target"}
	publisher := &Publisher{Control: control, Checks: &fakeChecks{}, DetailsBaseURL: "https://telemetry.example.test"}
	err := publisher.PublishCompletion(context.Background(), testCompletionEvent())
	if !IsUnpublishable(err) {
		t.Fatalf("err=%v, want permanent unpublishable trusted-base impact rejection", err)
	}
}

func TestPublishCompletionSkipsLegacyMissingExecutorDigestWithoutSuccess(t *testing.T) {
	event := testCompletionEvent()
	delete(event.Data, "executor_digest")
	checks := &fakeChecks{}
	publisher := newTestPublisher(fakeControl{job: testJob()}, checks)
	err := publisher.PublishCompletion(context.Background(), event)
	if !IsUnpublishable(err) {
		t.Fatalf("error = %v, want permanent unpublishable evidence error", err)
	}
	if len(checks.calls) != 0 {
		t.Fatalf("mutation calls = %#v, want none", checks.calls)
	}
}

func TestPublishCompletionDetectsDuplicateAfterCreateRace(t *testing.T) {
	checks := &fakeChecks{createDuplicateProof: true}
	publisher := newTestPublisher(fakeControl{job: testJob()}, checks)
	if err := publisher.PublishCompletion(context.Background(), testCompletionEvent()); err == nil {
		t.Fatal("PublishCompletion succeeded after duplicate create race; want fail-closed error")
	}
}

func TestPublishCompletionRejectsOutcomeStateMismatch(t *testing.T) {
	event := testCompletionEvent()
	event.Data["state"] = string(domain.AttemptFailed)
	event.Data["outcome_class"] = string(domain.OutcomeClassPassed)
	publisher := newTestPublisher(fakeControl{job: testJob()}, &fakeChecks{})
	err := publisher.PublishCompletion(context.Background(), event)
	if !IsUnpublishable(err) {
		t.Fatalf("error = %v, want unpublishable fail-closed evidence error", err)
	}
}

func TestPublishCompletionDoesNotMutateWhenJobImpactMissing(t *testing.T) {
	job := testJob()
	job.Impact = nil
	checks := &fakeChecks{}
	publisher := newTestPublisher(fakeControl{job: job}, checks)
	err := publisher.PublishCompletion(context.Background(), testCompletionEvent())
	if !IsUnpublishable(err) {
		t.Fatalf("error = %v, want permanent unpublishable job evidence error", err)
	}
	if len(checks.calls) != 0 {
		t.Fatalf("mutation calls = %#v, want none", checks.calls)
	}
}

type fakeSource struct {
	pages []EventPage
	err   error
	seen  []string
}

func (f *fakeSource) ListEvents(_ context.Context, cursor string) (EventPage, error) {
	f.seen = append(f.seen, cursor)
	if len(f.pages) == 0 {
		return EventPage{}, f.err
	}
	page := f.pages[0]
	f.pages = f.pages[1:]
	return page, nil
}

func (f *fakeSource) ListEventsFiltered(ctx context.Context, query EventQuery) (EventPage, error) {
	return f.ListEvents(ctx, query.Cursor)
}

func TestProcessBatchSkipsUnpublishableAndAdvancesCursor(t *testing.T) {
	event := testCompletionEvent()
	delete(event.Data, "executor_digest")
	source := &fakeSource{pages: []EventPage{{Items: []domain.Event{event}, SequenceCursor: new("seq:1")}}}
	checks := &fakeChecks{}
	publisher := newTestPublisher(fakeControl{job: testJob()}, checks)
	saved := []string{}
	result, err := ProcessBatch(context.Background(), source, publisher, "", 10, func(cursor string) error {
		saved = append(saved, cursor)
		return nil
	})
	if err != nil {
		t.Fatalf("ProcessBatch: %v", err)
	}
	if result.Scanned != 1 || result.Skipped != 1 || result.Published != 0 || result.LastCursor == "" {
		t.Fatalf("result = %#v", result)
	}
	state, err := decodeEvidenceCursor(result.LastCursor)
	if err != nil || state.Version != 2 || state.SequenceCursor != "seq:1" {
		t.Fatalf("cursor state=%+v err=%v result=%#v", state, err, result)
	}
	if len(saved) != 1 || saved[0] != result.LastCursor {
		t.Fatalf("saved cursors = %#v result=%#v", saved, result)
	}
	if len(checks.calls) != 0 {
		t.Fatalf("mutation calls = %#v, want none", checks.calls)
	}
}

func TestProcessBatchUsesServerNextCursor(t *testing.T) {
	completion := testCompletionEvent()
	nonCompletion := testCompletionEvent()
	nonCompletion.ID = "evt_01ARZ3NDEKTSV4RRFFQ69G5FAW"
	nonCompletion.Type = "job.admitted"
	next := "seq:1"
	source := &fakeSource{pages: []EventPage{
		{Items: []domain.Event{completion}, NextCursor: &next, SequenceCursor: new("seq:1")},
		{Items: []domain.Event{nonCompletion}, SequenceCursor: new("seq:2")},
	}}
	publisher := newTestPublisher(fakeControl{job: testJob()}, &fakeChecks{})
	saved := []string{}
	result, err := ProcessBatch(context.Background(), source, publisher, "", 10, func(cursor string) error {
		saved = append(saved, cursor)
		return nil
	})
	if err != nil {
		t.Fatalf("ProcessBatch: %v", err)
	}
	if result.Scanned != 2 || result.Published != 1 || result.Skipped != 1 {
		t.Fatalf("result = %#v", result)
	}
	if len(source.seen) != 2 || source.seen[0] != "" || source.seen[1] != next {
		t.Fatalf("source cursors = %#v", source.seen)
	}
	if len(saved) != 1 || saved[0] != result.LastCursor {
		t.Fatalf("saved cursors = %#v result=%#v", saved, result)
	}
	state, err := decodeEvidenceCursor(result.LastCursor)
	if err != nil || state.Version != 2 || state.SequenceCursor != "seq:2" {
		t.Fatalf("cursor state=%+v err=%v", state, err)
	}
}

func TestProcessBatchStopsBeforeCursorOnRemoteFailure(t *testing.T) {
	event := testCompletionEvent()
	source := &fakeSource{pages: []EventPage{{Items: []domain.Event{event}, SequenceCursor: new("seq:1")}}}
	checks := &fakeChecks{createErr: errors.New("github unavailable")}
	publisher := newTestPublisher(fakeControl{job: testJob()}, checks)
	saved := []string{}
	result, err := ProcessBatch(context.Background(), source, publisher, "", 10, func(cursor string) error {
		saved = append(saved, cursor)
		return nil
	})
	if err == nil {
		t.Fatal("ProcessBatch succeeded; want remote failure")
	}
	if !result.TerminalError || result.Published != 0 || result.LastCursor != "" {
		t.Fatalf("result = %#v", result)
	}
	if len(saved) != 0 {
		t.Fatalf("saved cursors = %#v, want none before confirmed disposition", saved)
	}
}

func TestProcessBatchDoesNotReportUnpersistedCursor(t *testing.T) {
	event := testCompletionEvent()
	source := &fakeSource{pages: []EventPage{{Items: []domain.Event{event}, SequenceCursor: new("seq:1")}}}
	publisher := newTestPublisher(fakeControl{job: testJob()}, &fakeChecks{})
	result, err := ProcessBatch(context.Background(), source, publisher, "", 10, func(string) error { return errors.New("disk unavailable") })
	if err == nil || !result.TerminalError {
		t.Fatalf("result=%#v err=%v; want cursor persistence failure", result, err)
	}
	if result.LastCursor != "" {
		t.Fatalf("LastCursor=%q, want unpersisted previous cursor", result.LastCursor)
	}
}

func TestAPIClientGetJobListEventsAndRedaction(t *testing.T) {
	job := testJob()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer secret-token" {
			t.Errorf("authorization=%q", got)
		}
		switch r.URL.Path {
		case "/v1/control/jobs/job_01ARZ3NDEKTSV4RRFFQ69G5FAV":
			_ = json.NewEncoder(w).Encode(job)
		case "/v1/telemetry/events":
			if r.URL.Query().Get("cursor") != "evt_0" {
				t.Errorf("cursor=%q", r.URL.RawQuery)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []domain.Event{testCompletionEvent()}})
		default:
			w.WriteHeader(http.StatusTeapot)
			_, _ = w.Write([]byte("upstream echoed secret-token"))
		}
	}))
	defer server.Close()
	client, err := NewAPIClient(server.URL, "secret-token", "test-version", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	gotJob, err := client.GetJob(context.Background(), "job_01ARZ3NDEKTSV4RRFFQ69G5FAV")
	if err != nil {
		t.Fatal(err)
	}
	if gotJob.ID != job.ID {
		t.Fatalf("job=%#v", gotJob)
	}
	page, err := client.ListEvents(context.Background(), "evt_0")
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 1 || page.Items[0].ID != "evt_01ARZ3NDEKTSV4RRFFQ69G5FAV" {
		t.Fatalf("page=%#v", page)
	}
	var out any
	err = client.getJSON(context.Background(), "/missing", &out)
	if err == nil || strings.Contains(err.Error(), "secret-token") || !strings.Contains(err.Error(), "[redacted]") {
		t.Fatalf("API error did not redact bearer token: %v", err)
	}
}

func TestAPIClientRejectsCredentialCarryingBaseURL(t *testing.T) {
	for _, raw := range []string{"https://user:pass@example.test", "https://example.test?token=x", "ftp://example.test"} {
		if _, err := NewAPIClient(raw, "token", "test-version", time.Second); err == nil {
			t.Errorf("base URL %q accepted", raw)
		}
	}
}

func TestConclusionForOutcomeClasses(t *testing.T) {
	for _, tc := range []struct {
		outcome domain.OutcomeClass
		want    string
	}{
		{domain.OutcomeClassPassed, "success"},
		{domain.OutcomeClassFailed, "failure"},
		{domain.OutcomeClassInfraError, "failure"},
		{domain.OutcomeClassMissingEvidence, "failure"},
		{domain.OutcomeClassTimedOut, "timed_out"},
		{domain.OutcomeClassSkipped, "skipped"},
		{domain.OutcomeClassCancelled, "cancelled"},
		{domain.OutcomeClassSuperseded, "cancelled"},
	} {
		got, err := conclusionFor(tc.outcome)
		if err != nil || got != tc.want {
			t.Errorf("conclusionFor(%q)=%q,%v; want %q", tc.outcome, got, err, tc.want)
		}
	}
	if _, err := conclusionFor(domain.OutcomeClass("unknown")); err == nil {
		t.Fatal("unknown outcome mapped to a check conclusion")
	}
}

func TestDecodeCompletionEvidenceAcceptsExplicitIncompleteLogs(t *testing.T) {
	event := testCompletionEvent()
	event.Data["log_complete"] = false
	evidence, err := DecodeCompletionEvidence(event)
	if err != nil {
		t.Fatalf("explicit incomplete log evidence rejected: %v", err)
	}
	if evidence.LogComplete {
		t.Fatal("false log completeness decoded as true")
	}
}

func TestDecodeCompletionEvidenceRejectsInconsistentAndMalformedEvidence(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(map[string]any)
	}{
		{"outcome_state_mismatch", func(data map[string]any) { data["outcome_class"] = string(domain.OutcomeClassFailed) }},
		{"fractional_usage", func(data map[string]any) { data["measured_usage"] = 1.5 }},
		{"negative_usage", func(data map[string]any) { data["measured_usage"] = int64(-1) }},
		{"missing_duration", func(data map[string]any) { delete(data, "measured_duration_ms") }},
		{"fractional_duration", func(data map[string]any) { data["measured_duration_ms"] = 1.5 }},
		{"negative_duration", func(data map[string]any) { data["measured_duration_ms"] = int64(-1) }},
		{"missing_log_complete", func(data map[string]any) { delete(data, "log_complete") }},
		{"nonboolean_log_complete", func(data map[string]any) { data["log_complete"] = "true" }},
		{"malformed_digest", func(data map[string]any) { data["executor_digest"] = "sha256:nothex" }},
		{"malformed_attempt_id", func(data map[string]any) { data["attempt_id"] = "att_1" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			event := testCompletionEvent()
			data := make(map[string]any, len(event.Data))
			maps.Copy(data, event.Data)
			tc.mutate(data)
			event.Data = data
			if _, err := DecodeCompletionEvidence(event); err == nil {
				t.Fatal("malformed completion evidence accepted")
			}
		})
	}
}

func TestProcessBatchRejectsInvalidInputsAndNonAdvancingCursor(t *testing.T) {
	publisher := newTestPublisher(fakeControl{job: testJob()}, &fakeChecks{})
	save := func(string) error { return nil }
	if _, err := ProcessBatch(context.Background(), nil, publisher, "", 1, save); err == nil {
		t.Fatal("nil source accepted")
	}
	if _, err := ProcessBatch(context.Background(), &fakeSource{}, publisher, "", 0, save); err == nil {
		t.Fatal("zero max events accepted")
	}
	event := testCompletionEvent()
	next := "seq:1"
	source := &fakeSource{pages: []EventPage{
		{Items: []domain.Event{event}, NextCursor: &next, SequenceCursor: &next},
		{Items: []domain.Event{event}, NextCursor: &next, SequenceCursor: &next},
	}}
	result, err := ProcessBatch(context.Background(), source, publisher, "", 10, save)
	if err == nil || !result.TerminalError {
		t.Fatalf("result=%#v err=%v; want non-advancing cursor terminal error", result, err)
	}
}

func completionEventWith(id, attemptID string, createdAt time.Time) domain.Event {
	event := testCompletionEvent()
	event.ID = id
	event.CreatedAt = createdAt
	event.UpdatedAt = createdAt
	data := make(map[string]any, len(event.Data))
	maps.Copy(data, event.Data)
	data["attempt_id"] = attemptID
	event.Data = data
	return event
}

func TestProcessBatchSequenceCursorDoesNotMissLexicographicallyLowerCompletion(t *testing.T) {
	firstTime := time.Date(2026, 12, 11, 1, 2, 3, 0, time.UTC)
	secondTime := firstTime.Add(time.Second)
	highID := "evt_7" + strings.Repeat("Z", 25)
	lowID := "evt_0" + strings.Repeat("0", 25)
	first := completionEventWith(highID, "att_01ARZ3NDEKTSV4RRFFQ69G5FAV", firstTime)
	second := completionEventWith(lowID, "att_01ARZ3NDEKTSV4RRFFQ69G5FAW", secondTime)
	checks := &fakeChecks{}
	publisher := newTestPublisher(fakeControl{job: testJob()}, checks)

	firstSource := &fakeSource{pages: []EventPage{{Items: []domain.Event{first}, SequenceCursor: new("seq:1")}}}
	firstResult, err := ProcessBatch(context.Background(), firstSource, publisher, "", 10, func(string) error { return nil })
	if err != nil || firstResult.Published != 1 {
		t.Fatalf("first result=%#v err=%v", firstResult, err)
	}
	// Second batch resumes incrementally from seq:1 and receives the lower-sorting ID at seq:2.
	secondSource := &fakeSource{pages: []EventPage{{Items: []domain.Event{second}, SequenceCursor: new("seq:2")}}}
	secondResult, err := ProcessBatch(context.Background(), secondSource, publisher, firstResult.LastCursor, 10, func(string) error { return nil })
	if err != nil {
		t.Fatalf("second ProcessBatch: %v", err)
	}
	if len(secondSource.seen) == 0 || secondSource.seen[0] != "seq:1" {
		t.Fatalf("sequence batch did not resume from seq:1: cursors=%v", secondSource.seen)
	}
	if secondResult.Published != 1 || secondResult.Skipped != 0 {
		t.Fatalf("second result=%#v", secondResult)
	}
	state, err := decodeEvidenceCursor(secondResult.LastCursor)
	if err != nil || state.Version != 2 || state.SequenceCursor != "seq:2" {
		t.Fatalf("second cursor state=%+v err=%v", state, err)
	}
	if len(checks.calls) != 2 {
		t.Fatalf("check mutation calls=%d, want two distinct attempts", len(checks.calls))
	}
}

func TestProcessBatchSameTimestampBoundaryIsExactAndConverges(t *testing.T) {
	when := time.Date(2026, 12, 11, 1, 2, 3, 0, time.UTC)
	first := completionEventWith("evt_01ARZ3NDEKTSV4RRFFQ69G5FAV", "att_01ARZ3NDEKTSV4RRFFQ69G5FAV", when)
	second := completionEventWith("evt_01ARZ3NDEKTSV4RRFFQ69G5FAW", "att_01ARZ3NDEKTSV4RRFFQ69G5FAW", when)
	checks := &fakeChecks{}
	publisher := newTestPublisher(fakeControl{job: testJob()}, checks)

	firstSource := &fakeSource{pages: []EventPage{{Items: []domain.Event{first}, SequenceCursor: new("seq:1")}}}
	firstResult, err := ProcessBatch(context.Background(), firstSource, publisher, "", 10, func(string) error { return nil })
	if err != nil || firstResult.Published != 1 {
		t.Fatalf("first result=%#v err=%v", firstResult, err)
	}
	secondSource := &fakeSource{pages: []EventPage{{Items: []domain.Event{second}, SequenceCursor: new("seq:2")}}}
	secondResult, err := ProcessBatch(context.Background(), secondSource, publisher, firstResult.LastCursor, 10, func(string) error { return nil })
	if err != nil || secondResult.Published != 1 {
		t.Fatalf("same-batch late event was missed: result=%#v err=%v", secondResult, err)
	}
	state, err := decodeEvidenceCursor(secondResult.LastCursor)
	if err != nil || state.Version != 2 || state.SequenceCursor != "seq:2" {
		t.Fatalf("sequence cursor state=%+v err=%v", state, err)
	}
	thirdSource := &fakeSource{pages: []EventPage{{Items: nil, SequenceCursor: new("seq:2")}}}
	saved := 0
	thirdResult, err := ProcessBatch(context.Background(), thirdSource, publisher, secondResult.LastCursor, 10, func(string) error { saved++; return nil })
	if err != nil || thirdResult.Published != 0 || thirdResult.Skipped != 0 || saved != 0 || len(checks.calls) != 2 {
		t.Fatalf("clean sequence cursor did not converge: result=%#v err=%v saved=%d calls=%d", thirdResult, err, saved, len(checks.calls))
	}
}

func TestProcessBatchOversizedServerPageFailsClosedBeforeMutation(t *testing.T) {
	when := time.Date(2026, 12, 11, 1, 2, 3, 0, time.UTC)
	first := completionEventWith("evt_01ARZ3NDEKTSV4RRFFQ69G5FAV", "att_01ARZ3NDEKTSV4RRFFQ69G5FAV", when)
	second := completionEventWith("evt_01ARZ3NDEKTSV4RRFFQ69G5FAW", "att_01ARZ3NDEKTSV4RRFFQ69G5FAW", when.Add(time.Second))
	checks := &fakeChecks{}
	publisher := newTestPublisher(fakeControl{job: testJob()}, checks)
	source := &fakeSource{pages: []EventPage{{Items: []domain.Event{first, second}, SequenceCursor: new("seq:2")}}}
	result, err := ProcessBatch(context.Background(), source, publisher, "", 1, func(string) error { return nil })
	if err == nil || !result.TerminalError || len(checks.calls) != 0 {
		t.Fatalf("oversized server page result=%#v err=%v calls=%d", result, err, len(checks.calls))
	}
}

func TestProcessBatchLegacyEventIDCursorReprocessesConservatively(t *testing.T) {
	event := testCompletionEvent()
	checks := &fakeChecks{}
	publisher := newTestPublisher(fakeControl{job: testJob()}, checks)
	source := &fakeSource{pages: []EventPage{{Items: []domain.Event{event}, SequenceCursor: new("seq:1")}}}
	result, err := ProcessBatch(context.Background(), source, publisher, event.ID, 10, func(string) error { return nil })
	if err != nil || result.Published != 1 || len(source.seen) == 0 || source.seen[0] != "" || len(checks.calls) != 1 {
		t.Fatalf("legacy cursor migration result=%#v err=%v seen=%v calls=%d", result, err, source.seen, len(checks.calls))
	}
	state, err := decodeEvidenceCursor(result.LastCursor)
	if err != nil || state.Version != 2 || state.SequenceCursor != "seq:1" {
		t.Fatalf("legacy migration did not write version 2 cursor: %q state=%+v err=%v", result.LastCursor, state, err)
	}
}

func TestCheckOutputEscapesUntrustedCommandMetadata(t *testing.T) {
	job := testJob()
	job.Impact.Command = "<script>alert(1)</script>\n`markdown`"
	out := checkOutput(CompletionEvidence{AttemptID: "att", SystemID: "sys", OutcomeClass: domain.OutcomeClassPassed}, job, domain.Attempt{}, "success")
	if out == nil || strings.Contains(out.Text, "<script>") || strings.Contains(out.Text, "\n`markdown`") {
		t.Fatalf("output text does not escape command metadata: %q", out.Text)
	}
	if !strings.Contains(out.Text, "&lt;script&gt;") {
		t.Fatalf("output text missing escaped command metadata: %q", out.Text)
	}
}

func TestCheckOutputIncludesExactExecutionTimeoutEvidence(t *testing.T) {
	job := testJob()
	timeout := int64(600)
	job.Impact.ExecutionTimeoutSec = &timeout
	out := checkOutput(CompletionEvidence{AttemptID: "att", SystemID: "sys", OutcomeClass: domain.OutcomeClassTimedOut}, job, domain.Attempt{}, "timed_out")
	if out == nil || !strings.Contains(out.Text, "- execution_timeout_sec: <code>&#34;600&#34;</code>") {
		t.Fatalf("output text missing exact timeout evidence: %q", out.Text)
	}
}
