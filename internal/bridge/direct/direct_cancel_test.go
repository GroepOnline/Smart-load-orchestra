package direct

import (
	"encoding/json"
	bridgepolicy "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/policy"
	bridgeworkflow "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/workflow"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

const cancellationTestULID = "01KE5Q8600YP1F1M7WM20HANKA"

func cancellationTestImpact() *domain.JobImpact {
	observed := time.Date(2026, time.December, 12, 14, 0, 0, 0, time.UTC)
	return &domain.JobImpact{
		WorkloadID:       "groep.online/test-verify",
		WorkloadVersion:  "v1",
		Repo:             "org/repo",
		RepositoryID:     1001,
		HeadSHA:          testDirectMergeSHA,
		CurrentHeadSHA:   testDirectMergeSHA,
		FreshnessRef:     "refs/pull/7/merge",
		TreeSHA:          testDirectMergeTreeSHA,
		Command:          "go test ./...",
		LockfileDigest:   testLockDigest,
		Platform:         "linux/amd64",
		PolicyDigest:     testLockDigest,
		ScanFreshnessSec: 0,
		ScannedAt:        observed,
		SourceEvent: &domain.ImpactSourceEvent{
			EventType:          "pull_request",
			Ref:                "feature",
			PullNumber:         7,
			WorkflowPath:       ".github/workflows/ci.yml",
			WorkflowJobID:      "test",
			WorkflowBlobSHA:    directWorkflowBlobSHAForTests(),
			TriggerEvents:      []string{"pull_request"},
			ExecutionSemantics: "CANDIDATE_MERGE_EVENT",
			SelectorState:      "STATIC",
			Selectors:          []domain.ImpactWorkflowSelector{{Labels: []string{"chefgroep-ci-oci"}}},
			Capabilities: &domain.ImpactWorkflowCapabilities{
				WritePermissions:     []string{},
				PermissionResolution: "JOB_EXPLICIT",
				SecretReferences:     []string{},
			},
			FindingCodes:                []string{},
			ClassificationMode:          domain.ImpactWorkflowClassificationMode,
			ClassificationSchemaVersion: domain.ImpactWorkflowClassificationSchemaVersion,
			ClassificationObservedAt:    observed,
		},
		DependencyClosure: []domain.ImpactDependency{},
	}
}

func cancellationTestJob(t *testing.T, idSuffix string, state domain.JobState, pullNumber int) domain.Job {
	t.Helper()
	impact := cancellationTestImpact()
	impact.SourceEvent.PullNumber = pullNumber
	job := domain.Job{
		Envelope: domain.Envelope{
			ID:            "job_01KE5Q8600YP1F1M7WM20HAN" + idSuffix,
			SchemaVersion: domain.SchemaV1,
			Revision:      1,
			CreatedAt:     time.Date(2026, time.December, 12, 13, 0, 0, 0, time.UTC),
			UpdatedAt:     time.Date(2026, time.December, 12, 13, 0, 0, 0, time.UTC),
		},
		TenantID:       "tenant-local",
		PoolID:         "polp_" + cancellationTestULID,
		SourceID:       "src_" + cancellationTestULID,
		ProfileID:      "prf_" + cancellationTestULID,
		Priority:       1,
		TrustTier:      "untrusted_ephemeral_ci",
		HandoffMode:    domain.HandoffJITEphemeral,
		EstimatedUnits: 1,
		IdempotencyKey: "github-direct:test",
		State:          state,
		Impact:         impact,
	}
	if err := job.Validate(); err != nil {
		t.Fatalf("test job invalid: %v", err)
	}
	return job
}

type cancellationControlServer struct {
	t             *testing.T
	jobs          map[string]domain.Job
	puts          []recordedRequest
	posts         []recordedRequest
	orderingPosts []recordedRequest
	listRequests  int
	policyRequest int
}

func newCancellationControlServer(t *testing.T, jobs ...domain.Job) (*httptest.Server, *cancellationControlServer) {
	t.Helper()
	state := &cancellationControlServer{t: t, jobs: map[string]domain.Job{}}
	for _, job := range jobs {
		state.jobs[job.ID] = job
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/v1/control/pull-request-cancellations") {
			body, err := io.ReadAll(r.Body)
			if err != nil {
				t.Errorf("read ordering body: %v", err)
			}
			state.orderingPosts = append(state.orderingPosts, recordedRequest{Method: r.Method, Path: r.URL.Path, Query: r.URL.RawQuery, Header: r.Header.Clone(), Body: body})
			if r.Header.Get("Idempotency-Key") == "" {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":{"code":"ERR_IDEMPOTENCY_REQUIRED"}}`))
				return
			}
			var request struct {
				RepositoryID int64 `json:"repository_id"`
				PullNumber   int   `json:"pull_number"`
			}
			if err := json.Unmarshal(body, &request); err != nil || request.RepositoryID < 1 || request.PullNumber < 1 {
				w.WriteHeader(http.StatusUnprocessableEntity)
				_, _ = w.Write([]byte(`{"error":{"code":"ERR_UNPROCESSABLE"}}`))
				return
			}
			ids := make([]string, 0, len(state.jobs))
			for id := range state.jobs {
				ids = append(ids, id)
			}
			slices.Sort(ids)
			matched := make([]domain.Job, 0)
			for _, id := range ids {
				job := state.jobs[id]
				if job.Impact != nil && job.Impact.SourceEvent != nil && job.Impact.SourceEvent.EventType == "pull_request" && job.Impact.RepositoryID == request.RepositoryID && job.Impact.SourceEvent.PullNumber == request.PullNumber && DirectJobCancellationActive(job.State) {
					matched = append(matched, job)
				}
			}
			jobIDs := make([]string, 0, len(matched))
			for _, job := range matched {
				next := job
				next.State = domain.JobCancelled
				next.Revision++
				next.UpdatedAt = time.Date(2026, time.December, 12, 14, 1, 0, 0, time.UTC)
				state.jobs[job.ID] = next
				jobIDs = append(jobIDs, job.ID)
			}
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"scanned": len(ids), "matched": len(matched), "cancelled": len(matched), "already_inactive": 0, "job_ids": jobIDs,
			})
			return
		}
		if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/v1/control/policy") {
			state.policyRequest++
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"dispatch_mode":"shadow"}`))
			return
		}
		if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/v1/control/jobs") {
			state.listRequests++
			ids := make([]string, 0, len(state.jobs))
			for id := range state.jobs {
				ids = append(ids, id)
			}
			slices.Sort(ids)
			items := make([]domain.Job, 0, len(ids))
			for _, id := range ids {
				items = append(items, state.jobs[id])
			}
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]any{"items": items})
			return
		}
		if strings.Contains(r.URL.Path, "/v1/control/jobs/") {
			id := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
			switch r.Method {
			case http.MethodGet:
				job, ok := state.jobs[id]
				if !ok {
					w.WriteHeader(http.StatusNotFound)
					_, _ = w.Write([]byte(`{"error":{"code":"NOT_FOUND"}}`))
					return
				}
				w.WriteHeader(http.StatusOK)
				_ = json.NewEncoder(w).Encode(job)
				return
			case http.MethodPut:
				body, err := io.ReadAll(r.Body)
				if err != nil {
					t.Errorf("read PUT body: %v", err)
				}
				state.puts = append(state.puts, recordedRequest{Method: r.Method, Path: r.URL.Path, Query: r.URL.RawQuery, Header: r.Header.Clone(), Body: body})
				current, ok := state.jobs[id]
				if !ok || r.Header.Get("If-Match") != `"rev-1"` {
					w.WriteHeader(http.StatusPreconditionFailed)
					_, _ = w.Write([]byte(`{"error":{"code":"PRECONDITION_FAILED"}}`))
					return
				}
				var next domain.Job
				if err := json.Unmarshal(body, &next); err != nil {
					t.Errorf("decode PUT body: %v", err)
				}
				next.Revision = current.Revision + 1
				next.UpdatedAt = time.Date(2026, time.December, 12, 14, 1, 0, 0, time.UTC)
				state.jobs[id] = next
				w.WriteHeader(http.StatusOK)
				_ = json.NewEncoder(w).Encode(next)
				return
			}
		}
		if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/v1/control/jobs") {
			body, err := io.ReadAll(r.Body)
			if err != nil {
				t.Errorf("read POST body: %v", err)
			}
			state.posts = append(state.posts, recordedRequest{Method: r.Method, Path: r.URL.Path, Query: r.URL.RawQuery, Header: r.Header.Clone(), Body: body})
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"id":"job_01KE5Q8600YP1F1M7WM20HANKA"}`))
			return
		}
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":{"code":"NOT_FOUND"}}`))
	}))
	return server, state
}

func cancellationIngressHandler(t *testing.T, controlURL string, resolver bridgepolicy.CommitTreeResolver, classifier bridgeworkflow.WorkflowClassifier) *webhookIngressHandler {
	return &webhookIngressHandler{
		client:             testControlClient(t, 5*time.Second),
		policy:             directPolicy(t),
		secret:             []byte(testWebhookSecret),
		target:             controlURL + "/v1/control/jobs",
		directTrigger:      true,
		treeResolver:       resolver,
		workflowClassifier: classifier,
		routeInventory:     directRouteInventoryForTests(t),
		controlTimeout:     time.Second,
		stderr:             io.Discard,
	}
}

func TestWebhookIngressDirectClosedCancelsActivePullRequestJobs(t *testing.T) {
	matching := cancellationTestJob(t, "KA", domain.JobQueued, 7)
	otherPull := cancellationTestJob(t, "KB", domain.JobQueued, 8)
	terminal := cancellationTestJob(t, "KC", domain.JobSucceeded, 7)
	server, control := newCancellationControlServer(t, matching, otherPull, terminal)
	defer server.Close()
	resolver := &fakeTreeResolver{}
	handler := cancellationIngressHandler(t, server.URL, resolver, directWorkflowClassifierForTests(t))

	req := signedWebhookRequest(t, http.MethodPost, "/github/source", directPullRequestPayload("closed"), "pull_request", "657beafd-38ab-ee4e-742d-b1428c555295")
	status, body := serveIngress(handler, req)
	if status != http.StatusAccepted {
		t.Fatalf("status=%d body=%q", status, body)
	}
	response := decodeIngressResponse(t, body)
	if response.Result != "skipped" || response.AdmissionReason != "lifecycle_cancelled" || len(response.Results) != 1 {
		t.Fatalf("response=%+v", response)
	}
	cancellation := response.Results[0].Cancellation
	if cancellation == nil || cancellation.Scanned != 3 || cancellation.Matched != 1 || cancellation.Cancelled != 1 || len(cancellation.JobIDs) != 1 {
		t.Fatalf("cancellation=%+v", cancellation)
	}
	if len(control.puts) != 0 || len(control.orderingPosts) != 1 {
		t.Fatalf("puts=%+v orderingPosts=%+v", control.puts, control.orderingPosts)
	}
	updated := control.jobs[matching.ID]
	if updated.State != domain.JobCancelled || updated.Revision != 2 {
		t.Fatalf("updated=%+v", updated)
	}
	if control.jobs[otherPull.ID].State != domain.JobQueued {
		t.Fatal("other pull request job was cancelled")
	}
	if len(resolver.refCalls) != 0 || len(resolver.calls) != 0 || len(control.posts) != 0 {
		t.Fatalf("cancellation reached resolution/admission: refs=%v commits=%v posts=%d", resolver.refCalls, resolver.calls, len(control.posts))
	}
}

func directPullRequestEditedPayload(withBaseChange bool) string {
	payload := directPullRequestPayload("edited")
	if !withBaseChange {
		return strings.Replace(payload, `"number":7,"repository"`, `"number":7,"changes":{"title":{"from":"old title"}},"repository"`, 1)
	}
	return strings.Replace(payload, `"number":7,"repository"`, `"number":7,"changes":{"base":{"ref":{"from":"dev"},"sha":{"from":"9999999999999999999999999999999999999999"}}},"repository"`, 1)
}

func lifecycleWorkflowBlobForTests() []byte {
	return []byte(`name: CI
on:
  pull_request:
    types: [opened, synchronize, reopened, ready_for_review, edited]
  push:
jobs:
  test:
    runs-on: chefgroep-ci-oci
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
      - run: go test ./...
  lint:
    runs-on: chefgroep-ci-oci
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
      - run: go test ./...
`)
}

func lifecycleWorkflowClassifierForTests() *fakeWorkflowClassifier {
	report := directWorkflowClassificationReportForTests()
	report.Workflows[0].BlobSHA = gitBlobSHA1(lifecycleWorkflowBlobForTests())
	return &fakeWorkflowClassifier{report: report}
}

func TestWebhookIngressDirectReadyForReviewUsesExactWorkflowTypes(t *testing.T) {
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{"id":"job_01KE5Q8600YP1F1M7WM20HANKA"}`}
	control := newDispatchServer(t, rec)
	defer control.Close()
	resolver := &fakeTreeResolver{fileContent: lifecycleWorkflowBlobForTests()}
	handler := cancellationIngressHandler(t, control.URL, resolver, lifecycleWorkflowClassifierForTests())

	req := signedWebhookRequest(t, http.MethodPost, "/github/source", directPullRequestPayload("ready_for_review"), "pull_request", "9f2382ef-af40-58e0-43cd-cf95226b6a87")
	status, body := serveIngress(handler, req)
	if status != http.StatusOK {
		t.Fatalf("status=%d body=%q", status, body)
	}
	response := decodeIngressResponse(t, body)
	if response.Result != "admitted" || len(response.Results) != 1 || response.Results[0].AdmissionReason != "admission_posted" {
		t.Fatalf("response=%+v", response)
	}
	if len(rec.requests) != 1 {
		t.Fatalf("posts=%d", len(rec.requests))
	}
	key := "github-direct:org/repo:1001:pull_request:pull/7:" + testDirectMergeSHA + ":.github/workflows/ci.yml:test"
	if got := rec.requests[0].Header.Get("Idempotency-Key"); got != key {
		t.Fatalf("idempotency=%q want %q", got, key)
	}
}

func TestWebhookIngressDirectDefaultTypesRejectReadyForReview(t *testing.T) {
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{"id":"job_01KE5Q8600YP1F1M7WM20HANKA"}`}
	control := newDispatchServer(t, rec)
	defer control.Close()
	resolver := &fakeTreeResolver{}
	handler := cancellationIngressHandler(t, control.URL, resolver, directWorkflowClassifierForTests(t))

	req := signedWebhookRequest(t, http.MethodPost, "/github/source", directPullRequestPayload("ready_for_review"), "pull_request", "c94dd2ff-080a-6eb4-4872-359131e71f0f")
	status, body := serveIngress(handler, req)
	if status != http.StatusAccepted {
		t.Fatalf("status=%d body=%q", status, body)
	}
	response := decodeIngressResponse(t, body)
	if response.Result != "skipped" || len(response.Results) != 1 || response.Results[0].AdmissionReason != "workflow_filter_binding_invalid" {
		t.Fatalf("response=%+v", response)
	}
	if len(rec.requests) != 0 {
		t.Fatal("default pull_request types admitted ready_for_review")
	}
}

func TestWebhookIngressDirectEditedBaseRetargetCancelsBeforeExactReadmission(t *testing.T) {
	matching := cancellationTestJob(t, "KA", domain.JobQueued, 7)
	server, control := newCancellationControlServer(t, matching)
	defer server.Close()
	resolver := &fakeTreeResolver{fileContent: lifecycleWorkflowBlobForTests()}
	handler := cancellationIngressHandler(t, server.URL, resolver, lifecycleWorkflowClassifierForTests())

	req := signedWebhookRequest(t, http.MethodPost, "/github/source", directPullRequestEditedPayload(true), "pull_request", "ff6a8cbc-a396-60f9-ef36-8ac29d6bf868")
	status, body := serveIngress(handler, req)
	if status != http.StatusOK {
		t.Fatalf("status=%d body=%q", status, body)
	}
	response := decodeIngressResponse(t, body)
	if response.Result != "admitted" || len(response.Results) != 1 || response.Results[0].AdmissionReason != "admission_posted" {
		t.Fatalf("response=%+v", response)
	}
	cancellation := response.Results[0].Cancellation
	if cancellation == nil || cancellation.Cancelled != 1 {
		t.Fatalf("cancellation=%+v", cancellation)
	}
	if len(control.puts) != 0 || len(control.orderingPosts) != 1 || len(control.posts) != 1 {
		t.Fatalf("puts=%d orderingPosts=%d posts=%d", len(control.puts), len(control.orderingPosts), len(control.posts))
	}
}

func TestWebhookIngressDirectEditedTitleOnlyIsIgnored(t *testing.T) {
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{}`}
	control := newDispatchServer(t, rec)
	defer control.Close()
	resolver := &fakeTreeResolver{}
	handler := cancellationIngressHandler(t, control.URL, resolver, directWorkflowClassifierForTests(t))

	req := signedWebhookRequest(t, http.MethodPost, "/github/source", directPullRequestEditedPayload(false), "pull_request", "478c7242-03bd-c8ce-7e15-6ac6da36c33e")
	status, body := serveIngress(handler, req)
	if status != http.StatusAccepted {
		t.Fatalf("status=%d body=%q", status, body)
	}
	response := decodeIngressResponse(t, body)
	if response.AdmissionReason != "lifecycle_not_triggered" {
		t.Fatalf("response=%+v", response)
	}
	if len(rec.requests) != 0 || rec.policyRequests != 0 || len(resolver.refCalls) != 0 {
		t.Fatalf("title-only edit reached control/resolver: posts=%d policies=%d refs=%v", len(rec.requests), rec.policyRequests, resolver.refCalls)
	}
}

func TestWebhookIngressDirectConvertedToDraftCancelsWithoutResolution(t *testing.T) {
	matching := cancellationTestJob(t, "KA", domain.JobRunning, 7)
	server, control := newCancellationControlServer(t, matching)
	defer server.Close()
	resolver := &fakeTreeResolver{}
	handler := cancellationIngressHandler(t, server.URL, resolver, directWorkflowClassifierForTests(t))

	req := signedWebhookRequest(t, http.MethodPost, "/github/source", directPullRequestPayload("converted_to_draft"), "pull_request", "21c5bf32-7024-8283-f490-d15534381376")
	status, body := serveIngress(handler, req)
	if status != http.StatusAccepted {
		t.Fatalf("status=%d body=%q", status, body)
	}
	response := decodeIngressResponse(t, body)
	if response.AdmissionReason != "lifecycle_cancelled" || len(control.puts) != 0 || len(control.orderingPosts) != 1 {
		t.Fatalf("response=%+v puts=%d orderingPosts=%d", response, len(control.puts), len(control.orderingPosts))
	}
	if len(resolver.refCalls) != 0 || len(control.posts) != 0 {
		t.Fatalf("draft cancellation reached resolution/admission: refs=%v posts=%d", resolver.refCalls, len(control.posts))
	}
}

func TestWebhookIngressDirectEditedBaseRetargetProvenanceFailsClosed(t *testing.T) {
	base := directPullRequestEditedPayload(true)
	for name, payload := range map[string]string{
		"missing_previous_sha": strings.Replace(base, `"sha":{"from":"9999999999999999999999999999999999999999"}`, `"sha":{}`, 1),
		"zero_previous_sha":    strings.Replace(base, "9999999999999999999999999999999999999999", "0000000000000000000000000000000000000000", 1),
	} {
		t.Run(name, func(t *testing.T) {
			rec := &dispatchRecorder{status: http.StatusCreated, body: `{}`}
			control := newDispatchServer(t, rec)
			defer control.Close()
			handler := cancellationIngressHandler(t, control.URL, &fakeTreeResolver{}, directWorkflowClassifierForTests(t))
			req := signedWebhookRequest(t, http.MethodPost, "/github/source", payload, "pull_request", "delivery-"+name)
			status, body := serveIngress(handler, req)
			if status != http.StatusBadRequest {
				t.Fatalf("status=%d body=%q", status, body)
			}
			if len(rec.requests) != 0 || rec.policyRequests != 0 {
				t.Fatal("malformed base-retarget reached control plane")
			}
		})
	}
}

func TestWebhookIngressDirectCancellationFailureIsFailClosed(t *testing.T) {
	rec := &dispatchRecorder{status: http.StatusInternalServerError, body: `{}`}
	control := newDispatchServer(t, rec)
	defer control.Close()
	resolver := &fakeTreeResolver{}
	handler := cancellationIngressHandler(t, control.URL, resolver, directWorkflowClassifierForTests(t))

	req := signedWebhookRequest(t, http.MethodPost, "/github/source", directPullRequestPayload("closed"), "pull_request", "c4910a1e-f1bf-75d5-3f00-4e928b01624b")
	status, body := serveIngress(handler, req)
	if status != http.StatusBadGateway {
		t.Fatalf("status=%d body=%q", status, body)
	}
	response := decodeIngressResponse(t, body)
	if response.Result != "error" || response.AdmissionReason != "lifecycle_cancellation_unverified" {
		t.Fatalf("response=%+v", response)
	}
	if len(resolver.refCalls) != 0 {
		t.Fatal("unverified cancellation reached source resolution")
	}
}

func TestCancelDirectPullRequestJobsCancelsSameRepositoryIDAfterRename(t *testing.T) {
	job := cancellationTestJob(t, "KA", domain.JobQueued, 7)
	job.Impact.Repo = "org/renamed-repo"
	server, control := newCancellationControlServer(t, job)
	defer server.Close()
	event, err := decodeDirectTriggerEvent("pull_request", []byte(directPullRequestPayload("closed")), "5df65643-46da-2fae-0abe-ff28257e2150")
	if err != nil {
		t.Fatal(err)
	}
	report, err := cancelDirectPullRequestJobs(t.Context(), "test", server.URL+"/v1/control/jobs", event, testControlClient(t, time.Second), io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if report.Matched != 1 || report.Cancelled != 1 || len(control.puts) != 0 || len(control.orderingPosts) != 1 {
		t.Fatalf("report=%+v puts=%+v orderingPosts=%+v", report, control.puts, control.orderingPosts)
	}
}

func TestCancelDirectPullRequestJobsDoesNotCancelContradictoryRepositoryID(t *testing.T) {
	job := cancellationTestJob(t, "KA", domain.JobQueued, 7)
	job.Impact.RepositoryID = 2002
	server, control := newCancellationControlServer(t, job)
	defer server.Close()
	event, err := decodeDirectTriggerEvent("pull_request", []byte(directPullRequestPayload("closed")), "5df65643-46da-2fae-0abe-ff28257e2150")
	if err != nil {
		t.Fatal(err)
	}
	report, err := cancelDirectPullRequestJobs(t.Context(), "test", server.URL+"/v1/control/jobs", event, testControlClient(t, time.Second), io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if report.Scanned != 1 || report.Matched != 0 || report.Cancelled != 0 || len(control.puts) != 0 || len(control.orderingPosts) != 1 {
		t.Fatalf("report=%+v puts=%+v orderingPosts=%+v", report, control.puts, control.orderingPosts)
	}
}

func TestValidateDirectCancellationReportRejectsOverflowingUntrustedCounts(t *testing.T) {
	validID := "job_01ARZ3NDEKTSV4RRFFQ69G5FE1"
	if err := validateDirectCancellationReport(DirectCancellationReport{Scanned: 2, Matched: 1, Cancelled: 1, JobIDs: []string{validID}}); err != nil {
		t.Fatalf("valid report rejected: %v", err)
	}
	for name, report := range map[string]DirectCancellationReport{
		"negative_matched":  {Scanned: 1, Matched: -1},
		"negative_inactive": {Scanned: 1, Matched: 1, AlreadyInactive: -1},
		"additive_overflow": {Scanned: int(^uint(0) >> 1), Matched: -int(^uint(0)>>1) - 1, Cancelled: 1, AlreadyInactive: int(^uint(0) >> 1), JobIDs: []string{validID}},
	} {
		t.Run(name, func(t *testing.T) {
			if err := validateDirectCancellationReport(report); err == nil {
				t.Fatal("invalid cancellation report accepted")
			}
		})
	}
}

func TestCancelDirectPullRequestJobsPreservesAlreadyInactiveEvidence(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPost && r.URL.Path == "/v1/control/pull-request-cancellations" {
			_ = json.NewEncoder(w).Encode(map[string]any{"scanned": 1, "matched": 1, "cancelled": 0, "already_inactive": 1})
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()
	event, err := decodeDirectTriggerEvent("pull_request", []byte(directPullRequestPayload("closed")), "5df65643-46da-2fae-0abe-ff28257e2150")
	if err != nil {
		t.Fatal(err)
	}
	report, err := cancelDirectPullRequestJobs(t.Context(), "test", server.URL+"/v1/control/jobs", event, testControlClient(t, time.Second), io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if report.Scanned != 1 || report.Matched != 1 || report.Cancelled != 0 || report.AlreadyInactive != 1 {
		t.Fatalf("report=%+v", report)
	}
}

func TestWebhookIngressDirectClosedWithoutActiveJobsReportsNoActiveJobs(t *testing.T) {
	terminal := cancellationTestJob(t, "KA", domain.JobSucceeded, 7)
	otherPull := cancellationTestJob(t, "KB", domain.JobQueued, 8)
	server, control := newCancellationControlServer(t, terminal, otherPull)
	defer server.Close()
	handler := cancellationIngressHandler(t, server.URL, &fakeTreeResolver{}, directWorkflowClassifierForTests(t))

	req := signedWebhookRequest(t, http.MethodPost, "/github/source", directPullRequestPayload("closed"), "pull_request", "384aceb5-a08c-5e49-28ac-cf49973611ea")
	status, body := serveIngress(handler, req)
	if status != http.StatusAccepted {
		t.Fatalf("status=%d body=%q", status, body)
	}
	response := decodeIngressResponse(t, body)
	if response.AdmissionReason != "lifecycle_no_active_jobs" {
		t.Fatalf("response=%+v", response)
	}
	cancellation := response.Results[0].Cancellation
	if cancellation == nil || cancellation.Scanned != 2 || cancellation.Matched != 0 || cancellation.Cancelled != 0 {
		t.Fatalf("cancellation=%+v", cancellation)
	}
	if len(control.puts) != 0 || len(control.posts) != 0 || len(control.orderingPosts) != 1 {
		t.Fatalf("unexpected mutations puts=%d orderingPosts=%d posts=%d", len(control.puts), len(control.orderingPosts), len(control.posts))
	}
}

func TestWebhookIngressDirectLifecycleStateConflictsFailClosed(t *testing.T) {
	cases := map[string]string{
		"ready_still_draft":      strings.Replace(directPullRequestPayload("ready_for_review"), `"draft":false`, `"draft":true`, 1),
		"converted_not_draft":    strings.Replace(directPullRequestPayload("converted_to_draft"), `"draft":true`, `"draft":false`, 1),
		"closed_with_open_state": strings.Replace(directPullRequestPayload("closed"), `"state":"closed"`, `"state":"open"`, 1),
	}
	for name, payload := range cases {
		t.Run(name, func(t *testing.T) {
			rec := &dispatchRecorder{status: http.StatusCreated, body: `{}`}
			control := newDispatchServer(t, rec)
			defer control.Close()
			handler := cancellationIngressHandler(t, control.URL, &fakeTreeResolver{}, directWorkflowClassifierForTests(t))
			req := signedWebhookRequest(t, http.MethodPost, "/github/source", payload, "pull_request", "delivery-"+name)
			status, body := serveIngress(handler, req)
			if status != http.StatusBadRequest {
				t.Fatalf("status=%d body=%q", status, body)
			}
			if rec.policyRequests != 0 || len(rec.requests) != 0 {
				t.Fatal("conflicting lifecycle provenance reached control plane")
			}
		})
	}
}

func TestCancelDirectPullRequestJobsUsesControlPlaneOrderingEndpoint(t *testing.T) {
	orderingCalls := 0
	listCalls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/v1/control/pull-request-cancellations") {
			orderingCalls++
			body, err := io.ReadAll(r.Body)
			if err != nil {
				t.Errorf("read ordering body: %v", err)
			}
			var request struct {
				RepositoryID int64 `json:"repository_id"`
				PullNumber   int   `json:"pull_number"`
			}
			if err := json.Unmarshal(body, &request); err != nil {
				t.Errorf("decode ordering body: %v", err)
			}
			if request.RepositoryID != 1001 || request.PullNumber != 7 {
				t.Errorf("ordering request=%+v", request)
			}
			if got := r.Header.Get("Idempotency-Key"); got != "5df65643-46da-2fae-0abe-ff28257e2150" {
				t.Errorf("ordering idempotency key=%q", got)
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"scanned":2,"matched":1,"cancelled":1,"already_inactive":0,"job_ids":["job_01KE5Q8600YP1F1M7WM20HANKA"]}`))
			return
		}
		if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/v1/control/jobs") {
			listCalls++
		}
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":{"code":"NOT_FOUND"}}`))
	}))
	defer server.Close()

	report, err := cancelDirectPullRequestJobs(t.Context(), "test", server.URL+"/v1/control/jobs", bridgepolicy.DirectTriggerEvent{Event: "pull_request", RepositoryID: 1001, PullNumber: 7, DeliveryID: "5df65643-46da-2fae-0abe-ff28257e2150"}, testControlClient(t, time.Second), io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if orderingCalls != 1 || listCalls != 0 {
		t.Fatalf("orderingCalls=%d listCalls=%d; cancellation must use the control-plane ordering primitive instead of scan/put", orderingCalls, listCalls)
	}
	if report.Scanned != 2 || report.Matched != 1 || report.Cancelled != 1 || len(report.JobIDs) != 1 {
		t.Fatalf("report=%+v", report)
	}
}
