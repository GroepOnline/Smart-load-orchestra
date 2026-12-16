package insight

import (
	"strings"
	"testing"
	"time"
)

func TestParseAlertmanager(t *testing.T) {
	t.Parallel()
	payload := `{
		"version": "4",
		"status": "firing",
		"alerts": [
			{
				"status": "firing",
				"labels": {"alertname": "ChefServerHighErrorRate", "severity": "warning", "component": "chef-server", "instance": "10.0.0.5:8080", "job": "chef-server"},
				"annotations": {"summary": "5xx ratio above 5%", "description": "More than 5% of responses are 5xx"},
				"startsAt": "2026-11-29T10:00:00Z",
				"generatorURL": "https://prometheus.example/graph",
				"fingerprint": "abc123"
			},
			{"status": "resolved", "labels": {"alertname": "OldAlert"}}
		]
	}`
	events, err := Parse(SourceAuto, []byte(payload))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("got %d events, want 1", len(events))
	}
	event := events[0]
	if event.Source != SourceAlert || event.Signal != "ChefServerHighErrorRate" {
		t.Fatalf("event = %+v", event)
	}
	if event.Severity != SeverityWarning || event.Component != ComponentControl {
		t.Fatalf("severity/component = %v/%q", event.Severity, event.Component)
	}
	if event.ID != "alert:abc123:2026-11-29T10:00:00Z" {
		t.Fatalf("ID = %q", event.ID)
	}
	if event.Fields["description"] == "" || event.Fields["instance"] != "10.0.0.5:8080" {
		t.Fatalf("fields = %v", event.Fields)
	}
	if event.OccurredAt.IsZero() {
		t.Fatal("startsAt not parsed")
	}
}

func TestParseAlertmanagerRejectsMissingAlerts(t *testing.T) {
	t.Parallel()
	if _, err := Parse(SourceAlert, []byte(`{"status":"firing"}`)); err == nil {
		t.Fatal("payload without alerts accepted")
	}
	if _, err := Parse(SourceAlert, []byte(`{`)); err == nil {
		t.Fatal("malformed JSON accepted")
	}
}

func TestParseWorkflow(t *testing.T) {
	t.Parallel()
	payload := `{
		"action": "completed",
		"repository": {"full_name": "GroepOnline/Smart-load-orchestra"},
		"workflow_run": {
			"id": 100, "name": "M0 verification", "head_branch": "main", "head_sha": "abcdef1234567890",
			"html_url": "https://github.com/o/r/actions/runs/100", "conclusion": "failure",
			"run_attempt": 1, "event": "push", "updated_at": "2026-11-29T11:00:00Z",
			"jobs": [
				{"id": 1, "name": "verify (amd64)", "conclusion": "failure", "html_url": "https://github.com/o/r/job/1", "completed_at": "2026-11-29T11:05:00Z", "steps": [{"name": "verify", "number": 4, "conclusion": "failure"}, {"name": "checkout", "number": 1, "conclusion": "success"}]},
				{"id": 2, "name": "verify (arm64)", "conclusion": "success"}
			]
		}
	}`
	events, err := Parse(SourceWorkflow, []byte(payload))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("got %d events, want one failed job", len(events))
	}
	event := events[0]
	if event.Signal != "M0 verification / verify (amd64)" {
		t.Fatalf("signal = %q", event.Signal)
	}
	if event.ID != "workflow-run:100:job:1" {
		t.Fatalf("ID = %q", event.ID)
	}
	if event.Link != "https://github.com/o/r/job/1" {
		t.Fatalf("link = %q", event.Link)
	}
	if event.Fields["branch"] != "main" || event.Fields["commit"] != "abcdef1" || event.Fields["repository"] != "GroepOnline/Smart-load-orchestra" || event.Fields["failed_steps"] != "verify" {
		t.Fatalf("fields = %v", event.Fields)
	}
	if event.Component != ComponentCI {
		t.Fatalf("component = %q", event.Component)
	}
}

func TestDraftVerificationSentinelDoesNotCreateInsight(t *testing.T) {
	t.Parallel()
	complete := true
	incomplete := false
	draftJob := func(name, conclusion string) workflowJob {
		return workflowJob{ID: 1, Name: name, Conclusion: conclusion}
	}
	aggregate := workflowJob{
		ID:         5,
		Name:       "verify",
		Conclusion: "failure",
		Steps: []workflowStep{
			{Name: "Reject draft pull request", Number: 1, Conclusion: "failure"},
		},
	}
	run := workflowRun{
		ID:              100,
		Name:            "Milestone verification",
		Conclusion:      "failure",
		RunAttempt:      1,
		Event:           "pull_request",
		JobsComplete:    &complete,
		SentinelTrusted: true,
		Jobs: []workflowJob{
			draftJob("verify (amd64)", "skipped"),
			draftJob("verify (arm64)", "skipped"),
			draftJob("verify-cluster", "skipped"),
			draftJob("verify-cluster (arm64)", "skipped"),
			draftJob("upload-coverage (go)", "skipped"),
			aggregate,
		},
	}
	if got := runEvents(run, "GroepOnline/Smart-load-orchestra"); len(got) != 0 {
		t.Fatalf("draft sentinel produced %d events: %+v", len(got), got)
	}

	genuine := run
	genuine.Jobs = append([]workflowJob(nil), run.Jobs...)
	genuine.Jobs[0] = draftJob("verify (amd64)", "failure")
	if got := runEvents(genuine, "GroepOnline/Smart-load-orchestra"); len(got) == 0 {
		t.Fatal("genuine verification lane failure was suppressed")
	}

	wrongStep := run
	wrongStep.Jobs = append([]workflowJob(nil), run.Jobs...)
	wrongStep.Jobs[len(wrongStep.Jobs)-1] = workflowJob{
		ID:         5,
		Name:       "verify",
		Conclusion: "failure",
		Steps:      []workflowStep{{Name: "Require both architectures and both cluster lanes", Number: 2, Conclusion: "failure"}},
	}
	if got := runEvents(wrongStep, "GroepOnline/Smart-load-orchestra"); len(got) == 0 {
		t.Fatal("aggregate failure without the explicit draft sentinel was suppressed")
	}

	mixedFailure := run
	mixedFailure.Jobs = append([]workflowJob(nil), run.Jobs...)
	mixedFailure.Jobs[len(mixedFailure.Jobs)-1] = workflowJob{
		ID:         5,
		Name:       "verify",
		Conclusion: "failure",
		Steps: []workflowStep{
			{Name: "Reject draft pull request", Number: 1, Conclusion: "failure"},
			{Name: "Upload diagnostics", Number: 2, Conclusion: "failure"},
		},
	}
	if got := runEvents(mixedFailure, "GroepOnline/Smart-load-orchestra"); len(got) == 0 {
		t.Fatal("draft sentinel with an additional failed step was suppressed")
	}

	hygiene := workflowRun{
		ID:              101,
		Name:            "Hygiene Gates",
		Conclusion:      "failure",
		RunAttempt:      1,
		Event:           "pull_request",
		JobsComplete:    &complete,
		SentinelTrusted: true,
		Jobs: []workflowJob{{
			ID:         6,
			Name:       "Structural hygiene",
			Conclusion: "failure",
			Steps: []workflowStep{
				{Name: "Reject draft pull request", Number: 1, Conclusion: "failure"},
			},
		}},
	}
	if got := runEvents(hygiene, "GroepOnline/Smart-load-orchestra"); len(got) != 0 {
		t.Fatalf("hygiene draft sentinel produced %d events: %+v", len(got), got)
	}

	incompleteRun := run
	incompleteRun.JobsComplete = &incomplete
	got := runEvents(incompleteRun, "GroepOnline/Smart-load-orchestra")
	if len(got) != 1 || got[0].Signal != "Milestone verification" || got[0].Fields["failed_steps"] != "" {
		t.Fatalf("incomplete sentinel evidence produced %+v, want one run-level fallback", got)
	}

	unknownCompleteness := run
	unknownCompleteness.JobsComplete = nil
	got = runEvents(unknownCompleteness, "GroepOnline/Smart-load-orchestra")
	if len(got) != 1 || got[0].Signal != "Milestone verification" || got[0].Fields["failed_steps"] != "" {
		t.Fatalf("unknown jobs completeness produced %+v, want one run-level fallback", got)
	}

	untrustedRun := run
	untrustedRun.SentinelTrusted = false
	got = runEvents(untrustedRun, "GroepOnline/Smart-load-orchestra")
	if len(got) != 1 || got[0].Signal != "Milestone verification" || got[0].Fields["failed_steps"] != "" {
		t.Fatalf("untrusted sentinel provenance produced %+v, want one run-level fallback", got)
	}

	untrustedMixed := genuine
	untrustedMixed.SentinelTrusted = false
	got = runEvents(untrustedMixed, "GroepOnline/Smart-load-orchestra")
	if len(got) != 1 || got[0].Signal != "Milestone verification / verify (amd64)" {
		t.Fatalf("untrusted sentinel beside a genuine failure produced %+v, want only the actionable job event", got)
	}

	whitespaceStep := run
	whitespaceStep.Jobs = append([]workflowJob(nil), run.Jobs...)
	whitespaceStep.Jobs[len(whitespaceStep.Jobs)-1] = workflowJob{
		ID:         5,
		Name:       "verify",
		Conclusion: "failure",
		Steps:      []workflowStep{{Name: " Reject draft pull request", Number: 1, Conclusion: "failure"}},
	}
	if got := runEvents(whitespaceStep, "GroepOnline/Smart-load-orchestra"); len(got) == 0 {
		t.Fatal("whitespace-mutated sentinel step was suppressed")
	}
}

func TestDraftSentinelCompletenessSurvivesWorkflowPayloadShapes(t *testing.T) {
	t.Parallel()
	job := `{"id":5,"name":"verify","conclusion":"failure","steps":[{"name":"Reject draft pull request","number":1,"conclusion":"failure"}]}`
	run := func(completeness string) string {
		return `{"id":100,"name":"Milestone verification","head_branch":"feature/x","head_sha":"1234567890abcdef","html_url":"https://example.test/run/100","conclusion":"failure","run_attempt":1,"event":"pull_request","sentinel_trusted":true,"updated_at":"2026-12-16T00:00:00Z",` + completeness + `"jobs":[` + job + `]}`
	}
	cases := []struct {
		name         string
		completeness string
		wantEvents   int
	}{
		{name: "complete", completeness: `"jobs_complete":true,`, wantEvents: 0},
		{name: "incomplete", completeness: `"jobs_complete":false,`, wantEvents: 1},
		{name: "missing", completeness: ``, wantEvents: 1},
	}
	for _, tc := range cases {
		t.Run(tc.name+" single", func(t *testing.T) {
			payload := `{"workflow_run":` + run(tc.completeness) + `,"action":"completed"}`
			got, err := Parse(SourceWorkflow, []byte(payload))
			if err != nil {
				t.Fatal(err)
			}
			if len(got) != tc.wantEvents {
				t.Fatalf("single-run payload produced %d events: %+v", len(got), got)
			}
		})
		t.Run(tc.name+" sweep", func(t *testing.T) {
			payload := `{"workflow_runs":[` + run(tc.completeness) + `]}`
			got, err := Parse(SourceWorkflow, []byte(payload))
			if err != nil {
				t.Fatal(err)
			}
			if len(got) != tc.wantEvents {
				t.Fatalf("sweep payload produced %d events: %+v", len(got), got)
			}
		})
	}
}

func TestDraftSentinelRequiresTrustedWorkflowProvenanceInPayloads(t *testing.T) {
	t.Parallel()
	job := `{"id":5,"name":"verify","conclusion":"failure","steps":[{"name":"Reject draft pull request","number":1,"conclusion":"failure"}]}`
	run := func(trusted string) string {
		return `{"id":100,"name":"Milestone verification","head_branch":"feature/x","head_sha":"1234567890abcdef","html_url":"https://example.test/run/100","conclusion":"failure","run_attempt":1,"event":"pull_request","jobs_complete":true,` + trusted + `"jobs":[` + job + `]}`
	}
	for _, tc := range []struct {
		name       string
		trusted    string
		wantEvents int
	}{
		{name: "trusted", trusted: `"sentinel_trusted":true,`, wantEvents: 0},
		{name: "untrusted", trusted: `"sentinel_trusted":false,`, wantEvents: 1},
		{name: "missing", trusted: ``, wantEvents: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := Parse(SourceWorkflow, []byte(`{"workflow_runs":[`+run(tc.trusted)+`]}`))
			if err != nil {
				t.Fatal(err)
			}
			if len(got) != tc.wantEvents {
				t.Fatalf("trusted=%s produced %d events: %+v", tc.trusted, len(got), got)
			}
		})
	}
}

func TestMistypedSentinelEvidenceDoesNotRejectWorkflowPayload(t *testing.T) {
	t.Parallel()
	genuineJob := `{"id":6,"name":"verify (amd64)","conclusion":"failure","steps":[]}`
	payload := `{"workflow_runs":[{"id":100,"name":"Milestone verification","head_branch":"feature/x","head_sha":"1234567890abcdef","html_url":"https://example.test/run/100","conclusion":"failure","run_attempt":1,"event":"pull_request","jobs_complete":"true","sentinel_trusted":"true","jobs":[` + genuineJob + `]}]}`
	got, err := Parse(SourceWorkflow, []byte(payload))
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Signal != "Milestone verification / verify (amd64)" {
		t.Fatalf("mistyped sentinel evidence produced %+v, want the genuine job failure", got)
	}
}

func TestWorkflowFingerprintStableAcrossBranchesAndCommits(t *testing.T) {
	t.Parallel()
	makeRun := func(branch, sha string) workflowRun {
		return workflowRun{
			ID:         100,
			Name:       "M0 verification",
			HeadBranch: branch,
			HeadSHA:    sha,
			Conclusion: "failure",
			RunAttempt: 1,
			Jobs: []workflowJob{{
				ID:         1,
				Name:       "verify (amd64)",
				Conclusion: "failure",
			}},
		}
	}
	first := runEvents(makeRun("main", "abcdef1234567890"), "GroepOnline/Smart-load-orchestra")
	second := runEvents(makeRun("feature/x", "9999991234567890"), "GroepOnline/Smart-load-orchestra")
	if len(first) != 1 || len(second) != 1 {
		t.Fatalf("events = %d/%d, want one each", len(first), len(second))
	}
	if Fingerprint(first[0]) != Fingerprint(second[0]) {
		t.Fatalf("workflow fingerprint changed across branch/commit: %+v vs %+v", first[0], second[0])
	}
	if first[0].Fields["branch"] != "main" || second[0].Fields["branch"] != "feature/x" {
		t.Fatalf("occurrence metadata missing from fields: %v / %v", first[0].Fields, second[0].Fields)
	}
}

func TestParseWorkflowRunWithoutJobs(t *testing.T) {
	t.Parallel()
	payload := `{"workflow_runs":[{"id":5,"name":"Nightly flaky & perf gates","head_branch":"main","head_sha":"1234567","conclusion":"timed_out","run_attempt":2,"event":"schedule","updated_at":"2026-11-29T03:00:00Z"}]}`
	events, err := Parse(SourceWorkflow, []byte(payload))
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 1 {
		t.Fatalf("got %d events", len(events))
	}
	if events[0].Severity != SeverityWarning {
		t.Fatalf("scheduled failure severity = %v, want warning", events[0].Severity)
	}
	if events[0].ID != "workflow-run:5:attempt:2" {
		t.Fatalf("ID = %q", events[0].ID)
	}
}

func TestParseWorkflowSkipsSuccessfulAndNonCompleted(t *testing.T) {
	t.Parallel()
	success := `{"workflow_run":{"id":1,"name":"ok","conclusion":"success"}}`
	if events, err := Parse(SourceWorkflow, []byte(success)); err != nil || len(events) != 0 {
		t.Fatalf("successful run: %v, %v", events, err)
	}
	pending := `{"action":"in_progress","workflow_run":{"id":2,"name":"pending","conclusion":"failure"}}`
	if events, err := Parse(SourceWorkflow, []byte(pending)); err != nil || len(events) != 0 {
		t.Fatalf("in-progress action: %v, %v", events, err)
	}
}

func TestParseWorkflowArrayAndSyntheticRun(t *testing.T) {
	t.Parallel()
	payload := `[{"id":7,"name":"Hygiene Gates","head_branch":"main","head_sha":"deadbeef","conclusion":"failure","run_attempt":1,"updated_at":"2026-11-29T12:00:00Z"}]`
	events, err := Parse(SourceAuto, []byte(payload))
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 1 || events[0].Component != ComponentCI {
		t.Fatalf("events = %+v", events)
	}
	if events[0].ID != "workflow-run:7:attempt:1" {
		t.Fatalf("ID = %q", events[0].ID)
	}
}

func TestParseSentryWebhook(t *testing.T) {
	t.Parallel()
	payload := `{"action":"created","data":{"issue":{"id":"4512","title":"panic: nil map write","culprit":"chef-server.handleJob","level":"fatal","status":"unresolved","permalink":"https://sentry.io/issues/4512/","count":"3","firstSeen":"2026-11-29T09:00:00Z","lastSeen":"2026-11-29T12:00:00Z","metadata":{"value":"assignment to entry in nil map"},"project":{"slug":"chef-server"}}}}`
	events, err := Parse(SourceSentry, []byte(payload))
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 1 {
		t.Fatalf("got %d events", len(events))
	}
	event := events[0]
	if event.Signal != "chef-server.handleJob" || event.Severity != SeverityCritical {
		t.Fatalf("event = %+v", event)
	}
	if !strings.Contains(event.Message, "nil map") {
		t.Fatalf("message = %q", event.Message)
	}
	if event.Count != 3 || event.ID != "sentry:4512" {
		t.Fatalf("count=%d id=%q", event.Count, event.ID)
	}
	if event.Fields["project"] != "chef-server" || event.Fields["status"] != "unresolved" {
		t.Fatalf("fields = %v", event.Fields)
	}
}

func TestParseSentryFiltersClosedIssues(t *testing.T) {
	t.Parallel()
	resolved := `{"action":"resolved","data":{"issue":{"id":"1","title":"x","status":"resolved"}}}`
	if events, err := Parse(SourceSentry, []byte(resolved)); err != nil || len(events) != 0 {
		t.Fatalf("resolved webhook: %v, %v", events, err)
	}
	closed := `{"issues":[{"id":"2","title":"ignored","status":"ignored"},{"id":"3","title":"open","status":"unresolved","level":"error","count":2}]}`
	events, err := Parse(SourceAuto, []byte(closed))
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 1 || events[0].Count != 2 {
		t.Fatalf("events = %+v", events)
	}
}

func TestParseLogs(t *testing.T) {
	t.Parallel()
	payload := strings.Join([]string{
		`{"time":"2026-11-29T12:01:00Z","level":"INFO","msg":"started"}`,
		`{"time":"2026-11-29T12:02:00Z","level":"ERROR","msg":"claim attempt failed: 409 ERR_FENCE_MISMATCH","logger":"node-plane","traceparent":"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01","authorization":"Bearer should-not-leak","attempt":2,"nested":{"a":1}}`,
		`{"ts":1764417800,"level":"error","msg":"unix timestamp","component":"valkey"}`,
		`{"level":"error"}`,
	}, "\n")
	events, err := Parse(SourceLog, []byte(payload))
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 3 {
		t.Fatalf("got %d events, want 3", len(events))
	}
	event := events[0]
	if event.TraceID != "4bf92f3577b34da6a3ce929d0e0e4736" {
		t.Fatalf("trace ID = %q", event.TraceID)
	}
	if event.Fields["authorization"] != "[REDACTED]" {
		t.Fatalf("authorization field not redacted: %v", event.Fields)
	}
	if event.Fields["attempt"] != "2" || event.Fields["nested"] == "" {
		t.Fatalf("fields = %v", event.Fields)
	}
	if event.Component != ComponentNode {
		t.Fatalf("component = %q", event.Component)
	}
	if events[1].Component != ComponentStorage || events[1].OccurredAt.IsZero() {
		t.Fatalf("second event = %+v", events[1])
	}
	if events[2].Message == "" {
		t.Fatal("error without message lost its fallback message")
	}
}

func TestParseScrubsNestedAndFreeformSecrets(t *testing.T) {
	t.Parallel()
	payload := `{"level":"ERROR","msg":"request failed token=freeform-secret","context":{"token":"nested-secret","nested":{"api_key":"deep-secret"}},"safe":"visible"}`
	parsed, err := Parse(SourceLog, []byte(payload))
	if err != nil {
		t.Fatal(err)
	}
	events, err := Build(parsed)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 1 {
		t.Fatalf("events = %d", len(events))
	}
	joined := events[0].Message + " " + events[0].Fields["context"]
	for _, secret := range []string{"freeform-secret", "nested-secret", "deep-secret"} {
		if strings.Contains(joined, secret) {
			t.Fatalf("secret %q leaked in %q", secret, joined)
		}
	}
	if events[0].Fields["safe"] != "visible" {
		t.Fatalf("safe field altered: %v", events[0].Fields)
	}
}

func TestParseLogsRejectsMalformedLine(t *testing.T) {
	t.Parallel()
	if _, err := Parse(SourceLog, []byte(`{"level":"error"}`+"\n"+`not-json`)); err == nil {
		t.Fatal("malformed log line accepted")
	}
}

func TestParseAutoDetectsShapes(t *testing.T) {
	t.Parallel()
	tests := []string{
		`{"alerts":[{"status":"firing","labels":{"alertname":"A","severity":"warning"}}]}`,
		`{"workflow_run":{"id":1,"name":"w","conclusion":"failure"}}`,
		`{"data":{"issue":{"id":"1","title":"s","status":"unresolved"}}}`,
		`{"issues":[{"id":"1","title":"s","status":"unresolved"}]}`,
		`{"level":"error","msg":"log"}`,
		`{"client_payload":{"alerts":[{"labels":{"alertname":"A","severity":"warning"}}]}}`,
	}
	for _, payload := range tests {
		events, err := Parse(SourceAuto, []byte(payload))
		if err != nil {
			t.Errorf("ParseAuto(%s): %v", payload, err)
			continue
		}
		if len(events) == 0 {
			t.Errorf("ParseAuto(%s) returned no events", payload)
		}
	}
}

func TestParseAutoRejectsUnknownAndEmpty(t *testing.T) {
	t.Parallel()
	if _, err := Parse(SourceAuto, nil); err == nil {
		t.Fatal("empty payload accepted")
	}
	if _, err := Parse(SourceAuto, []byte(`{"foo":"bar"}`)); err == nil {
		t.Fatal("unknown payload accepted")
	}
	if _, err := Parse(Source("pager"), []byte(`{}`)); err == nil {
		t.Fatal("unknown explicit source accepted")
	}
	if _, err := Parse(SourceAuto, []byte(`[not-json]`)); err == nil {
		t.Fatal("malformed array accepted")
	}
}

func TestParseTimestampValue(t *testing.T) {
	t.Parallel()
	if got := parseTimestamp("2026-11-29T12:00:00.123Z"); got.Nanosecond() == 0 {
		t.Fatalf("nanoseconds lost: %v", got)
	}
	if got := parseTimestamp("not-a-time"); !got.IsZero() {
		t.Fatalf("invalid time accepted: %v", got)
	}
	want := time.Unix(1764417600, 0).UTC()
	if got := unixTimestamp("1764417600"); !got.Equal(want) {
		t.Fatalf("unix seconds = %v, want %v", got, want)
	}
	if got := unixTimestamp("1764417600000"); !got.Equal(want) {
		t.Fatalf("unix milliseconds = %v, want %v", got, want)
	}
	if got := unixTimestamp("not-a-number"); !got.IsZero() {
		t.Fatalf("invalid unix timestamp accepted: %v", got)
	}
}
