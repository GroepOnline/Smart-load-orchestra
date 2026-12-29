package discovery

import (
	"bytes"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	bridgecontrol "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/control"
	bridgedirect "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/direct"
	bridgepolicy "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/policy"
	bridgeworkflow "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/workflow"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
)

const (
	cohortAuditCheckoutSHA    = "3d3c42e5aac5ba805825da76410c181273ba90b1"
	cohortAuditSetupPythonSHA = "a26ff69c30c7c9a8e1648b8a3f9281a2189e45ce"
	testDirectBeforeSHA       = "4444444444444444444444444444444444444444"
	testDirectHeadSHA         = "1111111111111111111111111111111111111111"
	testDirectTreeSHA         = "2222222222222222222222222222222222222222"
	testDirectBaseSHA         = "3333333333333333333333333333333333333333"
	testDirectMergeSHA        = "5555555555555555555555555555555555555555"
	testDirectMergeTreeSHA    = "6666666666666666666666666666666666666666"
	testLockDigest            = "sha256:3333333333333333333333333333333333333333333333333333333333333333"
)

func gitBlobSHA1(content []byte) string {
	header := fmt.Sprintf("blob %d\x00", len(content))
	sum := sha1.Sum(append([]byte(header), content...))
	return hex.EncodeToString(sum[:])
}

func directWorkflowBlobForTests() []byte {
	return []byte(`name: CI
on: [push, pull_request]
concurrency:
  group: ${{ github.workflow }}-${{ github.event.pull_request.number || github.ref }}
  cancel-in-progress: ${{ github.event_name == 'pull_request' }}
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

func directWorkflowBlobSHAForTests() string {
	return gitBlobSHA1(directWorkflowBlobForTests())
}

func writeFile(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func testControlClient(t *testing.T, timeout time.Duration) *httpclient.Client {
	t.Helper()
	client, err := bridgecontrol.NewControlClient(timeout)
	if err != nil {
		t.Fatal(err)
	}
	return client
}

type dispatchRecorder struct {
	requests       []recordedRequest
	policyRequests int
	status         int
	body           string
	controlMode    string
}

type recordedRequest struct {
	Method string
	Path   string
	Query  string
	Header http.Header
	Body   []byte
}

func newDispatchServer(t *testing.T, rec *dispatchRecorder) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/v1/control/policy") {
			rec.policyRequests++
			mode := rec.controlMode
			if mode == "" {
				mode = "shadow"
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"dispatch_mode":"` + mode + `"}`))
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read request body: %v", err)
		}
		rec.requests = append(rec.requests, recordedRequest{
			Method: r.Method,
			Path:   r.URL.Path,
			Query:  r.URL.RawQuery,
			Header: r.Header.Clone(),
			Body:   body,
		})
		w.WriteHeader(rec.status)
		_, _ = w.Write([]byte(rec.body))
	}))
}

func directWorkflowClassificationReportForTests(events ...string) *bridgeworkflow.WorkflowClassificationReport {
	triggerEvent := "pull_request"
	if len(events) != 0 {
		triggerEvent = events[0]
	}
	return &bridgeworkflow.WorkflowClassificationReport{
		SchemaVersion:    bridgeworkflow.CIRunnersClassificationSchemaVersion,
		Mode:             bridgeworkflow.CIRunnersClassificationMode,
		ObservedAt:       "2026-12-10T22:00:00Z",
		Repository:       "org/repo",
		HeadSHA:          testDirectHeadSHA,
		TreeSHA:          testDirectTreeSHA,
		Status:           "OBSERVED",
		AdmissionReady:   false,
		FreshnessCheck:   "REQUIRED_BEFORE_EXECUTION",
		RequiredControls: append([]string{}, bridgeworkflow.RequiredClassificationControls...),
		Workflows: []bridgeworkflow.WorkflowClassificationWorkflow{{
			Workflow:           ".github/workflows/ci.yml",
			TriggerEvents:      []string{triggerEvent},
			ExecutionSemantics: bridgeworkflow.ClassificationExecutionSemantics([]string{triggerEvent}),
			EventSemantics:     map[string]string{triggerEvent: bridgeworkflow.ClassificationEventSemantics(triggerEvent)},
			BlobSHA:            directWorkflowBlobSHAForTests(),
		}},
		Jobs: []bridgeworkflow.WorkflowClassificationJob{
			{
				Workflow:                 ".github/workflows/ci.yml",
				Job:                      "test",
				Shape:                    "JOB",
				SelectorState:            "STATIC",
				Selectors:                []bridgeworkflow.WorkflowClassificationSelector{{Labels: []string{"chefgroep-ci-oci"}}},
				TargetUntrustedEphemeral: true,
				Capabilities: &bridgeworkflow.WorkflowClassificationCapabilities{
					WritePermissions:     []string{},
					PermissionResolution: "JOB_EXPLICIT",
					SecretReferences:     []string{},
				},
				FindingCodes: []string{},
			},
			{
				Workflow:                 ".github/workflows/ci.yml",
				Job:                      "lint",
				Shape:                    "JOB",
				SelectorState:            "STATIC",
				Selectors:                []bridgeworkflow.WorkflowClassificationSelector{{Labels: []string{"chefgroep-ci-oci"}}},
				TargetUntrustedEphemeral: true,
				Capabilities: &bridgeworkflow.WorkflowClassificationCapabilities{
					WritePermissions:     []string{},
					PermissionResolution: "JOB_EXPLICIT",
					SecretReferences:     []string{},
				},
				FindingCodes: []string{},
			},
		},
	}
}

func directRouteInventoryForTests(t *testing.T) *bridgepolicy.DirectRouteInventory {
	t.Helper()
	inventory := &bridgepolicy.DirectRouteInventory{
		SchemaVersion: bridgepolicy.CIRunnersRoutingSchemaVersion,
		ObservedAt:    "2026-12-10",
		Routes: []bridgepolicy.DirectRouteEntry{{
			ID:           "generic-private-ci",
			Status:       bridgepolicy.RouteStatusActiveProven,
			PlaneID:      "oci-ci-arc",
			TrustClass:   "untrusted_ephemeral_ci",
			Repositories: []string{"org/repo"},
			RunnerGroup:  "chefgroep-ci-ephemeral",
			Labels:       []string{"chefgroep-ci-oci"},
		}},
	}
	if err := inventory.Validate(); err != nil {
		t.Fatal(err)
	}
	return inventory
}

func directPolicyPath(t *testing.T) string {
	t.Helper()
	raw := fmt.Sprintf(`{"schema_version":"1.3","dispatch_mode":"shadow","canary_percent":100,"selectors":[{
		"name":"ci",
		"repos":["org/repo"],
		"labels":["ci"],
		"label_mode":"all",
		"workflows":["CI"],
		"jobs":["test-build"],
		"admission":{
			"tenant_id":"chefgroep",
			"pool_id":"polp_01KE5Q86002G7PT7N53C4F5A0S",
			"source_id":"src_01KE5Q8600YP1F1M7WM20HANKA",
			"profile_id":"prf_01KE5Q8600YP1F1M7WM20HANKA",
			"priority":10,
			"trust_tier":"untrusted_ephemeral_ci",
			"handoff_mode":"jit_ephemeral",
			"estimated_units":900,
			"budget_id":"bud_01KE5Q8600YP1F1M7WM20HANKA"
		},
		"direct_trigger":{
			"events":["push","pull_request"],
			"workflow_path":".github/workflows/ci.yml",
			"job_id":"test",
			"evidence_scope":%q,
			"workload_id":"groep.online/test-verify",
			"workload_version":"v1",
			"command":"go test ./...",
			"platform":"linux/amd64",
			"lockfile_digest":%q,
			"scan_freshness_sec":0,
			"dependency_closure":[]
		}
	}]}`, bridgepolicy.DirectEvidenceScopeArtifactCacheFreeLocal, testLockDigest)
	return writeFile(t, "direct-policy.json", raw)
}

func directPolicy(t *testing.T) *bridgepolicy.CanaryPolicy {
	t.Helper()
	pol, err := bridgepolicy.LoadCanaryPolicy(directPolicyPath(t))
	if err != nil {
		t.Fatal(err)
	}
	return pol
}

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

func directRepositoryJSON() string {
	return `{"full_name":"org/repo","id":1001,"private":true,"visibility":"private"}`
}

func directPushPayload() string {
	return fmt.Sprintf(`{"ref":"refs/heads/main","before":%q,"after":%q,"forced":false,"deleted":false,"repository":%s,"head_commit":{"id":%q,"tree_id":%q}}`, testDirectBeforeSHA, testDirectHeadSHA, directRepositoryJSON(), testDirectHeadSHA, testDirectTreeSHA)
}

func directSourceQueuePayloadData(payload, eventType, deliveryID string) string {
	inner := strings.TrimSuffix(strings.TrimPrefix(payload, "{"), "}")
	return fmt.Sprintf(`{"x_github_event":%q,"delivery_id":%q,%s}`, eventType, deliveryID, inner)
}

func directSourceQueueEnvelopeJSON(data string) string {
	digest := "sha256:" + strings.Repeat("a", 64)
	return fmt.Sprintf(`{
		"schema_version":"ci03-direct-source-queue/v1",
		"event_id":"71f30b63-e1bd-d33c-e6b2-622d289b9f6d",
		"idempotency_key":"github:71f30b63-e1bd-d33c-e6b2-622d289b9f6d",
		"source":"github",
		"timestamp":"2026-12-10T20:00:00Z",
		"edge_verification":{"hmac_sha256":"validated","raw_sha256":%q},
		"raw_archive":{"bucket":"evidence","key":"github/71f30b63-e1bd-d33c-e6b2-622d289b9f6d.json","sha256":%q},
		"data":%s
	}`, digest, digest, data)
}

func cleanWorkflowSelectorsForTests() []bridgeworkflow.WorkflowClassificationSelector {
	return []bridgeworkflow.WorkflowClassificationSelector{{Labels: []string{"chefgroep-ci-oci"}}}
}

func cleanWorkflowCapabilitiesForTests() *bridgeworkflow.WorkflowClassificationCapabilities {
	return &bridgeworkflow.WorkflowClassificationCapabilities{
		WritePermissions:     []string{},
		PermissionResolution: "JOB_EXPLICIT",
		SecretReferences:     []string{},
	}
}

func validRouteInventoryFixture() string {
	return `{
		"schema_version":1,
		"observed_at":"2026-12-10",
		"routes":[{
			"id":"generic-private-ci",
			"status":"active_proven",
			"plane_id":"oci-ci-arc",
			"trust_class":"untrusted_ephemeral_ci",
			"repositories":["GroepOnline/example"],
			"runner_group":"chefgroep-ci-ephemeral",
			"labels":["chefgroep-ci-oci"]
		}]
	}`
}

func writeRouteInventoryFixture(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "workflow-routing.json")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

type cancellationControlServer struct {
	t             *testing.T
	jobs          map[string]domain.Job
	listRequests  int
	policyRequest int
	orderingPosts []recordedRequest
	puts          []recordedRequest
	posts         []recordedRequest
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
				if job.Impact != nil && job.Impact.SourceEvent != nil && job.Impact.SourceEvent.EventType == "pull_request" && job.Impact.RepositoryID == request.RepositoryID && job.Impact.SourceEvent.PullNumber == request.PullNumber && bridgedirect.DirectJobCancellationActive(job.State) {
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

func invoke(t *testing.T, args []string, stdin io.Reader) (int, string, string) {
	t.Helper()
	if len(args) == 0 {
		t.Fatal("empty args")
	}
	var stdout, stderr bytes.Buffer
	switch args[0] {
	case "dispatch-discovery":
		return CmdDispatchDiscovery(args[1:], stdin, &stdout, &stderr), stdout.String(), stderr.String()
	case "dispatch-source-queue":
		return CmdDispatchSourceQueue(args[1:], stdin, &stdout, &stderr), stdout.String(), stderr.String()
	case "poll-discovery":
		return CmdPollDiscovery(args[1:], &stdout, &stderr), stdout.String(), stderr.String()
	case "audit-discovery-cohort":
		return CmdAuditDiscoveryCohort(args[1:], stdin, &stdout, &stderr), stdout.String(), stderr.String()
	default:
		t.Fatalf("unexpected discovery command %q", args[0])
		return 1, "", ""
	}
}
