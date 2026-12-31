package direct

import (
	"context"
	"encoding/json"
	"errors"
	bridgecontrol "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/control"
	bridgepolicy "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/policy"
	bridgeworkflow "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/workflow"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	githubbridge "github.com/GroepOnline/Smart-load-orchestra/internal/github"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestWebhookIngressDirectPullRequestPostsCanonicalImpactJob(t *testing.T) {
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{"id":"job_01KE5Q8600YP1F1M7WM20HANKA"}`}
	control := newDispatchServer(t, rec)
	defer control.Close()
	resolver := &fakeTreeResolver{tree: testDirectTreeSHA}
	handler := &webhookIngressHandler{
		client:             testControlClient(t, 5*time.Second),
		policy:             directPolicy(t),
		secret:             []byte(testWebhookSecret),
		target:             control.URL + "/v1/control/jobs",
		directTrigger:      true,
		treeResolver:       resolver,
		workflowClassifier: directWorkflowClassifierForTests(t),
		routeInventory:     directRouteInventoryForTests(t),
		controlTimeout:     time.Second,
		stderr:             io.Discard,
	}
	payload := directPullRequestPayload("synchronize")

	for _, deliveryID := range []string{"42736220-7a79-c825-26fd-a723a759d57d", "65f52a48-2286-a4e8-ca32-702dc6438914"} {
		req := signedWebhookRequest(t, http.MethodPost, "/github/source", payload, "pull_request", deliveryID)
		status, body := serveIngress(handler, req)
		if status != http.StatusOK {
			t.Fatalf("status=%d body=%q", status, body)
		}
		response := decodeIngressResponse(t, body)
		if response.Result != "admitted" || len(response.Results) != 1 || response.Results[0].AdmissionReason != "admission_posted" {
			t.Fatalf("response=%+v", response)
		}
	}
	if len(resolver.calls) != 2 || resolver.calls[0] != "org/repo:"+testDirectMergeSHA {
		t.Fatalf("resolver calls=%v", resolver.calls)
	}
	if len(resolver.refCalls) != 2 || resolver.refCalls[0] != "org/repo:refs/pull/7/merge" || resolver.refCalls[1] != "org/repo:refs/pull/7/merge" {
		t.Fatalf("merge ref calls=%v", resolver.refCalls)
	}
	if len(resolver.fileCalls) != 2 || resolver.fileCalls[0] != "org/repo:.github/workflows/ci.yml:"+testDirectMergeSHA || resolver.fileCalls[1] != "org/repo:.github/workflows/ci.yml:"+testDirectMergeSHA {
		t.Fatalf("workflow file calls=%v", resolver.fileCalls)
	}
	if len(rec.requests) != 2 {
		t.Fatalf("control posts=%d, want 2 idempotent retries", len(rec.requests))
	}
	key := "github-direct:org/repo:1001:pull_request:pull/7:" + testDirectMergeSHA + ":.github/workflows/ci.yml:test"
	if rec.policyRequests != 2 {
		t.Fatalf("policy preflights=%d, want one per redelivery", rec.policyRequests)
	}
	for i, req := range rec.requests {
		if got := req.Header.Get("Idempotency-Key"); got != key {
			t.Fatalf("request[%d] idempotency key=%q want %q", i, got, key)
		}
		if !strings.Contains(req.Query, "expected_dispatch_mode=shadow") {
			t.Fatalf("request[%d] query=%q missing expected dispatch mode evidence", i, req.Query)
		}
	}
	var body bridgecontrol.ControlJobBody
	if err := json.Unmarshal(rec.requests[0].Body, &body); err != nil {
		t.Fatal(err)
	}
	if body.Impact == nil {
		t.Fatal("direct admission did not submit canonical impact evidence")
	}
	impact := body.Impact
	if impact.Repo != "org/repo" || impact.RepositoryID != 1001 || impact.HeadSHA != testDirectMergeSHA || impact.TreeSHA != testDirectMergeTreeSHA {
		t.Fatalf("impact provenance=%+v", impact)
	}
	if impact.CurrentHeadSHA != "" {
		t.Fatalf("direct admission falsely asserted current branch freshness: %+v", impact)
	}
	if impact.FreshnessRef != "refs/pull/7/merge" {
		t.Fatalf("impact freshness ref=%+v", impact)
	}
	if impact.Command != bridgeworkflow.PortableWorkflowShellSequence([]bridgeworkflow.PortableWorkflowRunScript{{Script: "go test ./..."}}) || impact.Platform != "linux/amd64" || impact.LockfileDigest != testLockDigest {
		t.Fatalf("impact workload=%+v", impact)
	}
	if !impact.UnknownChanges || impact.DependencyClosure == nil || len(impact.DependencyClosure) != 0 {
		t.Fatalf("impact conservative closure=%+v", impact)
	}
	if impact.SourceEvent == nil {
		t.Fatal("direct admission omitted canonical source-event workflow manifest")
	}
	manifest := impact.SourceEvent
	if manifest.EventType != "pull_request" || manifest.Ref != "feature" || manifest.PullNumber != 7 {
		t.Fatalf("source manifest event=%+v", manifest)
	}
	if manifest.WorkflowPath != ".github/workflows/ci.yml" || manifest.WorkflowJobID != "test" || manifest.WorkflowBlobSHA != directWorkflowBlobSHAForTests() {
		t.Fatalf("source manifest workflow=%+v", manifest)
	}
	if manifest.ExecutionSemantics != "CANDIDATE_MERGE_EVENT" || manifest.SelectorState != "STATIC" || !manifest.TargetUntrustedEphemeral || len(manifest.FindingCodes) != 0 {
		t.Fatalf("source manifest classification=%+v", manifest)
	}
	if len(manifest.Selectors) != 1 || manifest.Selectors[0].Group != nil || len(manifest.Selectors[0].Labels) != 1 || manifest.Selectors[0].Labels[0] != "chefgroep-ci-oci" {
		t.Fatalf("source manifest selectors=%+v", manifest.Selectors)
	}
	if manifest.Concurrency == nil || manifest.Concurrency.Group != "CI-7" || !manifest.Concurrency.CancelInProgress {
		t.Fatalf("source manifest concurrency=%+v", manifest.Concurrency)
	}
	if manifest.Capabilities == nil || len(manifest.Capabilities.WritePermissions) != 0 || len(manifest.Capabilities.SecretReferences) != 0 || manifest.Capabilities.Environment || manifest.Capabilities.ActionsArtifactDependency || manifest.Capabilities.ProvenanceAttestation {
		t.Fatalf("source manifest capabilities=%+v", manifest.Capabilities)
	}
	if manifest.ClassificationMode != domain.ImpactWorkflowClassificationMode || manifest.ClassificationSchemaVersion != 1 || manifest.ClassificationObservedAt.IsZero() {
		t.Fatalf("source manifest classification provenance=%+v", manifest)
	}
	now := time.Now().UTC()
	canonical := domain.Job{
		ID: "job_01KE5Q8600YP1F1M7WM20HANKA", SchemaVersion: domain.SchemaV1, Revision: 1,
		CreatedAt: now, UpdatedAt: now,
		TenantID: body.TenantID, PoolID: body.PoolID, SourceID: body.SourceID, ProfileID: body.ProfileID,
		Priority: body.Priority, TrustTier: body.TrustTier, HandoffMode: domain.HandoffMode(body.HandoffMode),
		EstimatedUnits: body.EstimatedUnits, IdempotencyKey: body.IdempotencyKey, State: domain.JobQueued,
		Impact: impact,
	}
	if err := canonical.Validate(); err != nil {
		t.Fatalf("direct admission impact is not canonically valid: %v", err)
	}
}

func TestDecodeDirectTriggerEventMergeGroupIdentity(t *testing.T) {
	event, err := decodeDirectTriggerEvent("merge_group", []byte(directMergeGroupPayload("checks_requested")), "85af035e-114c-cec2-8c57-185db7366f97")
	if err != nil {
		t.Fatal(err)
	}
	if event.Event != "merge_group" || event.Action != "checks_requested" || event.HeadSHA != testDirectMergeSHA || event.TreeSHA != testDirectMergeTreeSHA || event.BaseSHA != testDirectBaseSHA || event.Ref != testDirectMergeGroupRef || event.FreshnessRef != testDirectMergeGroupRef || event.BaseRef != "main" || event.PullNumber != 0 {
		t.Fatalf("event=%+v", event)
	}
	destroyed, err := decodeDirectTriggerEvent("merge_group", []byte(directMergeGroupPayload("destroyed")), "50544999-1889-6ca4-f488-481ff01999a4")
	if err != nil || destroyed.Action != "destroyed" {
		t.Fatalf("destroyed event=%+v err=%v", destroyed, err)
	}
}

func TestDecodeDirectTriggerEventMergeGroupFailClosed(t *testing.T) {
	valid := directMergeGroupPayload("checks_requested")
	cases := map[string]string{
		"unknown action":       directMergeGroupPayload("queued"),
		"missing group":        strings.Replace(valid, `"merge_group":{`, `"merge_group_old":{`, 1),
		"bad head sha":         strings.Replace(valid, testDirectMergeSHA, strings.Repeat("0", 40), 1),
		"head commit mismatch": strings.Replace(valid, `"head_commit":{"id":"`+testDirectMergeSHA+`"`, `"head_commit":{"id":"`+testDirectHeadSHA+`"`, 1),
		"bad base sha":         strings.Replace(valid, `"base_sha":"`+testDirectBaseSHA+`"`, `"base_sha":"`+strings.Repeat("0", 40)+`"`, 1),
		"branch base ref":      strings.Replace(valid, `"base_ref":"refs/heads/main"`, `"base_ref":"main"`, 1),
		"wrong encoded base":   strings.Replace(valid, testDirectMergeGroupRef, "refs/heads/gh-readonly-queue/release/pr-7-3333333333333333333333333333333333333333", 1),
		"ordinary branch ref":  strings.Replace(valid, testDirectMergeGroupRef, "refs/heads/main", 1),
		"uppercase suffix":     strings.Replace(valid, testDirectMergeGroupRef, "refs/heads/gh-readonly-queue/main/pr-7-ABCDEF1", 1),
	}
	for name, payload := range cases {
		if _, err := decodeDirectTriggerEvent("merge_group", []byte(payload), "85af035e-114c-cec2-8c57-185db7366f97"); err == nil {
			t.Fatalf("%s accepted", name)
		}
	}
}

func TestResolveMergeGroupTreeFailClosedBoundaries(t *testing.T) {
	baseEvent := func() bridgepolicy.DirectTriggerEvent {
		return bridgepolicy.DirectTriggerEvent{Repo: "org/repo", Event: "merge_group", Ref: testDirectMergeGroupRef, FreshnessRef: testDirectMergeGroupRef, BaseSHA: testDirectBaseSHA, HeadSHA: testDirectMergeSHA, TreeSHA: testDirectMergeTreeSHA}
	}
	tests := []struct {
		name        string
		resolver    *fakeTreeResolver
		wantMissing bool
		wantStale   bool
		wantValid   bool
	}{
		{name: "valid", resolver: &fakeTreeResolver{head: testDirectMergeSHA}, wantValid: true},
		{name: "missing queue ref", resolver: &fakeTreeResolver{headErr: errors.New("not found")}, wantMissing: true},
		{name: "moved queue ref", resolver: &fakeTreeResolver{head: strings.Repeat("9", 40)}, wantStale: true},
		{name: "wrong first parent", resolver: &fakeTreeResolver{head: testDirectMergeSHA, mergeParents: []string{testDirectHeadSHA, testDirectBaseSHA}}, wantStale: true},
		{name: "root commit", resolver: &fakeTreeResolver{head: testDirectMergeSHA, mergeParents: []string{}}, wantStale: true},
		{name: "additional queue parents are not interpreted", resolver: &fakeTreeResolver{head: testDirectMergeSHA, mergeParents: []string{testDirectBaseSHA, testDirectHeadSHA, strings.Repeat("8", 40)}}, wantValid: true},
		{name: "tree mismatch", resolver: &fakeTreeResolver{head: testDirectMergeSHA, mergeTree: strings.Repeat("9", 40)}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			event := baseEvent()
			err := resolveMergeGroupTree(context.Background(), &event, tt.resolver)
			if tt.wantValid {
				if err != nil {
					t.Fatalf("valid merge group rejected: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatal("invalid merge group evidence unexpectedly accepted")
			}
			if errors.Is(err, errMergeGroupRefMissing) != tt.wantMissing || errors.Is(err, errStaleSourceHead) != tt.wantStale {
				t.Fatalf("err=%v missing=%v stale=%v", err, errors.Is(err, errMergeGroupRefMissing), errors.Is(err, errStaleSourceHead))
			}
		})
	}
}

func TestWebhookIngressDirectMergeGroupPostsCanonicalImpactJob(t *testing.T) {
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{"id":"job_01KE5Q8600YP1F1M7WM20HANKA"}`}
	control := newDispatchServer(t, rec)
	defer control.Close()
	workflow := directMergeGroupWorkflowBlobForTests()
	resolver := &fakeTreeResolver{head: testDirectMergeSHA, fileContent: workflow, fileSHA: gitBlobSHA1(workflow)}
	handler := &webhookIngressHandler{
		client:             testControlClient(t, 5*time.Second),
		policy:             directMergeGroupPolicy(t),
		secret:             []byte(testWebhookSecret),
		target:             control.URL + "/v1/control/jobs",
		directTrigger:      true,
		treeResolver:       resolver,
		workflowClassifier: directMergeGroupClassifierForTests(),
		routeInventory:     directRouteInventoryForTests(t),
		controlTimeout:     time.Second,
		stderr:             io.Discard,
	}
	req := signedWebhookRequest(t, http.MethodPost, "/github/source", directMergeGroupPayload("checks_requested"), "merge_group", "6d55f1f8-e1e2-a668-569b-ca5e58caa971")
	status, body := serveIngress(handler, req)
	if status != http.StatusOK {
		t.Fatalf("status=%d body=%q", status, body)
	}
	response := decodeIngressResponse(t, body)
	if response.Result != "admitted" || len(response.Results) != 1 || response.Results[0].AdmissionReason != "admission_posted" {
		t.Fatalf("response=%+v body=%s", response, body)
	}
	if len(rec.requests) != 1 {
		t.Fatalf("control posts=%d, want 1", len(rec.requests))
	}
	var posted bridgecontrol.ControlJobBody
	if err := json.Unmarshal(rec.requests[0].Body, &posted); err != nil {
		t.Fatal(err)
	}
	if posted.Impact == nil || posted.Impact.HeadSHA != testDirectMergeSHA || posted.Impact.TreeSHA != testDirectMergeTreeSHA || posted.Impact.FreshnessRef != testDirectMergeGroupRef {
		t.Fatalf("impact=%+v", posted.Impact)
	}
	manifest := posted.Impact.SourceEvent
	if manifest == nil || manifest.EventType != "merge_group" || manifest.Ref != testDirectMergeGroupRef || manifest.PullNumber != 0 || manifest.ExecutionSemantics != "EXACT_SOURCE_EVENT" {
		t.Fatalf("manifest=%+v", manifest)
	}
	wantGroup := "CI-" + testDirectMergeGroupRef
	if manifest.Concurrency == nil || manifest.Concurrency.Group != wantGroup || manifest.Concurrency.CancelInProgress {
		t.Fatalf("concurrency=%+v want group %q", manifest.Concurrency, wantGroup)
	}
	if err := domain.ValidateJobImpact(posted.Impact); err != nil {
		t.Fatalf("merge_group impact is not canonically valid: %v", err)
	}
	if len(resolver.refCalls) != 1 || resolver.refCalls[0] != "org/repo:"+testDirectMergeGroupRef {
		t.Fatalf("queue ref calls=%v", resolver.refCalls)
	}
}

func TestWebhookIngressDirectMergeGroupProvenanceFailures(t *testing.T) {
	for name, resolver := range map[string]*fakeTreeResolver{
		"missing queue ref":  {headErr: errors.New("not found")},
		"moved queue ref":    {head: strings.Repeat("9", 40)},
		"wrong first parent": {head: testDirectMergeSHA, mergeParents: []string{testDirectHeadSHA, testDirectBaseSHA}},
		"tree mismatch":      {head: testDirectMergeSHA, mergeTree: strings.Repeat("9", 40)},
	} {
		t.Run(name, func(t *testing.T) {
			rec := &dispatchRecorder{status: http.StatusCreated, body: `{}`}
			control := newDispatchServer(t, rec)
			defer control.Close()
			handler := &webhookIngressHandler{
				client:             testControlClient(t, 5*time.Second),
				policy:             directMergeGroupPolicy(t),
				secret:             []byte(testWebhookSecret),
				target:             control.URL + "/v1/control/jobs",
				directTrigger:      true,
				treeResolver:       resolver,
				workflowClassifier: directMergeGroupClassifierForTests(),
				routeInventory:     directRouteInventoryForTests(t),
				controlTimeout:     time.Second,
				stderr:             io.Discard,
			}
			req := signedWebhookRequest(t, http.MethodPost, "/github/source", directMergeGroupPayload("checks_requested"), "merge_group", "9287ef73-7f0f-0505-486e-761870851f20")
			status, body := serveIngress(handler, req)
			if status != http.StatusBadGateway {
				t.Fatalf("status=%d body=%q", status, body)
			}
			if len(rec.requests) != 0 {
				t.Fatal("invalid merge_group provenance reached control plane")
			}
		})
	}
}

func TestWebhookIngressDirectMergeGroupDestroyedSkipsBeforeResolution(t *testing.T) {
	resolver := &fakeTreeResolver{}
	handler := &webhookIngressHandler{
		client:             testControlClient(t, 5*time.Second),
		policy:             directMergeGroupPolicy(t),
		secret:             []byte(testWebhookSecret),
		target:             "http://127.0.0.1:1/v1/control/jobs",
		directTrigger:      true,
		treeResolver:       resolver,
		workflowClassifier: directMergeGroupClassifierForTests(),
		routeInventory:     directRouteInventoryForTests(t),
		controlTimeout:     time.Second,
		stderr:             io.Discard,
	}
	req := signedWebhookRequest(t, http.MethodPost, "/github/source", directMergeGroupPayload("destroyed"), "merge_group", "50544999-1889-6ca4-f488-481ff01999a4")
	status, body := serveIngress(handler, req)
	if status != http.StatusAccepted {
		t.Fatalf("status=%d body=%q", status, body)
	}
	response := decodeIngressResponse(t, body)
	if response.Result != "skipped" || response.AdmissionReason != "lifecycle_not_triggered" {
		t.Fatalf("response=%+v", response)
	}
	if len(resolver.refCalls) != 0 || len(resolver.calls) != 0 {
		t.Fatalf("destroyed merge_group reached resolver: refs=%v commits=%v", resolver.refCalls, resolver.calls)
	}
}

func TestDirectRepositoryScopeDecisionAllowsInternalVisibility(t *testing.T) {
	event := bridgepolicy.DirectTriggerEvent{RepositoryVisibility: "internal", RepositoryPrivate: false}
	if reason, hard := directRepositoryScopeDecision(event); reason != "" || hard {
		t.Fatalf("internal repository blocked reason=%q hard=%v", reason, hard)
	}
}

func TestWebhookIngressDirectRejectsPublicRepositoryScope(t *testing.T) {
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{"id":"job_01KE5Q8600YP1F1M7WM20HANKA"}`}
	control := newDispatchServer(t, rec)
	defer control.Close()
	resolver := &fakeTreeResolver{tree: testDirectTreeSHA}
	handler := &webhookIngressHandler{
		client:             testControlClient(t, 5*time.Second),
		policy:             directPolicy(t),
		secret:             []byte(testWebhookSecret),
		target:             control.URL + "/v1/control/jobs",
		directTrigger:      true,
		treeResolver:       resolver,
		workflowClassifier: directWorkflowClassifierForTests(t),
		routeInventory:     directRouteInventoryForTests(t),
		controlTimeout:     time.Second,
		stderr:             io.Discard,
	}
	payload := strings.ReplaceAll(directPullRequestPayload("opened"), `"private":true,"visibility":"private"`, `"private":false,"visibility":"public"`)
	req := signedWebhookRequest(t, http.MethodPost, "/github/source", payload, "pull_request", "0152184f-6bc9-fbe0-f156-dd51451d2d14")
	status, body := serveIngress(handler, req)
	if status != http.StatusAccepted {
		t.Fatalf("status=%d body=%q", status, body)
	}
	response := decodeIngressResponse(t, body)
	if response.Result != "skipped" || response.AdmissionReason != "repository_visibility_blocked" {
		t.Fatalf("response=%+v", response)
	}
	if len(resolver.refCalls) != 0 || len(resolver.calls) != 0 || len(rec.requests) != 0 {
		t.Fatalf("public repository reached resolver/control: ref=%v tree=%v posts=%d", resolver.refCalls, resolver.calls, len(rec.requests))
	}
}

func TestWebhookIngressDirectFansOutExplicitWorkflowIntents(t *testing.T) {
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{"id":"job_01KE5Q8600YP1F1M7WM20HANKA"}`}
	control := newDispatchServer(t, rec)
	defer control.Close()
	resolver := &fakeTreeResolver{tree: testDirectTreeSHA}
	handler := &webhookIngressHandler{
		client:             testControlClient(t, 5*time.Second),
		policy:             directTwoSelectorPolicy(t),
		secret:             []byte(testWebhookSecret),
		target:             control.URL + "/v1/control/jobs",
		directTrigger:      true,
		treeResolver:       resolver,
		workflowClassifier: directWorkflowClassifierForTests(t),
		routeInventory:     directRouteInventoryForTests(t),
		controlTimeout:     time.Second,
		stderr:             io.Discard,
	}
	req := signedWebhookRequest(t, http.MethodPost, "/github/source", directPullRequestPayload("opened"), "pull_request", "cf67f9ad-a012-6308-3c14-3dd5bb70e6e7")
	status, body := serveIngress(handler, req)
	if status != http.StatusOK {
		t.Fatalf("status=%d body=%q", status, body)
	}
	response := decodeIngressResponse(t, body)
	if len(response.Results) != 2 || response.Result != "admitted" {
		t.Fatalf("response=%+v", response)
	}
	if len(rec.requests) != 2 {
		t.Fatalf("control posts=%d, want 2", len(rec.requests))
	}
	keys := map[string]bool{}
	for _, request := range rec.requests {
		keys[request.Header.Get("Idempotency-Key")] = true
	}
	if !keys["github-direct:org/repo:1001:pull_request:pull/7:"+testDirectMergeSHA+":.github/workflows/ci.yml:test"] || !keys["github-direct:org/repo:1001:pull_request:pull/7:"+testDirectMergeSHA+":.github/workflows/ci.yml:lint"] {
		t.Fatalf("fanout idempotency keys=%v", keys)
	}
	if len(resolver.calls) != 1 {
		t.Fatalf("tree resolution calls=%v, want one shared exact resolution", resolver.calls)
	}
	if rec.policyRequests != 1 {
		t.Fatalf("policy preflights=%d, want one shared preflight", rec.policyRequests)
	}
}

func TestWebhookIngressDirectControlPolicyMismatchBlocksPostAndTreeResolution(t *testing.T) {
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{"id":"job_01KE5Q8600YP1F1M7WM20HANKA"}`, controlMode: "live"}
	control := newDispatchServer(t, rec)
	defer control.Close()
	resolver := &fakeTreeResolver{tree: testDirectTreeSHA}
	handler := &webhookIngressHandler{
		client:         testControlClient(t, 5*time.Second),
		policy:         directPolicy(t),
		secret:         []byte(testWebhookSecret),
		target:         control.URL + "/v1/control/jobs",
		directTrigger:  true,
		treeResolver:   resolver,
		routeInventory: directRouteInventoryForTests(t),
		controlTimeout: time.Second,
		stderr:         io.Discard,
	}
	req := signedWebhookRequest(t, http.MethodPost, "/github/source", directPullRequestPayload("opened"), "pull_request", "08850ed8-657a-83c9-fe15-b58be6c921a9")
	status, body := serveIngress(handler, req)
	if status != http.StatusInternalServerError {
		t.Fatalf("status=%d body=%q, want deployment mismatch as 500", status, body)
	}
	response := decodeIngressResponse(t, body)
	if len(response.Results) != 1 || response.Results[0].AdmissionReason != "control_policy_dispatch_mismatch" || response.Results[0].ControlDispatchMode != "live" {
		t.Fatalf("response=%+v", response)
	}
	if len(rec.requests) != 0 || rec.policyRequests != 1 || len(resolver.calls) != 0 {
		t.Fatalf("posts=%d policyReads=%d treeResolutions=%d, want no POST/tree resolution and one preflight", len(rec.requests), rec.policyRequests, len(resolver.calls))
	}
}

func TestWebhookIngressDirectPushVerifiesPayloadTreeByAuthenticatedReadback(t *testing.T) {
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{"id":"job_01KE5Q8600YP1F1M7WM20HANKA"}`}
	control := newDispatchServer(t, rec)
	defer control.Close()
	resolver := &fakeTreeResolver{tree: testDirectTreeSHA}
	handler := &webhookIngressHandler{
		client:             testControlClient(t, 5*time.Second),
		policy:             directPolicy(t),
		secret:             []byte(testWebhookSecret),
		target:             control.URL + "/v1/control/jobs",
		directTrigger:      true,
		treeResolver:       resolver,
		workflowClassifier: &fakeWorkflowClassifier{report: directWorkflowClassificationReportForTests("push")},
		routeInventory:     directRouteInventoryForTests(t),
		controlTimeout:     time.Second,
		stderr:             io.Discard,
	}
	req := signedWebhookRequest(t, http.MethodPost, "/github/source", directPushPayload(), "push", "71f30b63-e1bd-d33c-e6b2-622d289b9f6d")
	status, body := serveIngress(handler, req)
	if status != http.StatusOK {
		t.Fatalf("status=%d body=%q", status, body)
	}
	if len(resolver.calls) != 1 || resolver.calls[0] != "org/repo:"+testDirectHeadSHA {
		t.Fatalf("push tree readback calls=%v", resolver.calls)
	}
	if len(rec.requests) != 1 {
		t.Fatalf("control posts=%d, want 1", len(rec.requests))
	}
}

func TestWebhookIngressDirectRejectsStaleSourceHeadBeforeAdmission(t *testing.T) {
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{}`}
	control := newDispatchServer(t, rec)
	defer control.Close()
	resolver := &fakeTreeResolver{tree: testDirectTreeSHA, head: strings.Repeat("9", 40)}
	handler := &webhookIngressHandler{
		client:             testControlClient(t, 5*time.Second),
		policy:             directPolicy(t),
		secret:             []byte(testWebhookSecret),
		target:             control.URL + "/v1/control/jobs",
		directTrigger:      true,
		treeResolver:       resolver,
		workflowClassifier: directWorkflowClassifierForTests(t),
		routeInventory:     directRouteInventoryForTests(t),
		controlTimeout:     time.Second,
		stderr:             io.Discard,
	}
	req := signedWebhookRequest(t, http.MethodPost, "/github/source", directPushPayload(), "push", "fb8cebfe-b034-c165-1cf7-ab77bcd089fe")
	status, body := serveIngress(handler, req)
	if status != http.StatusBadGateway {
		t.Fatalf("status=%d body=%q", status, body)
	}
	response := decodeIngressResponse(t, body)
	if len(response.Results) != 1 || response.Results[0].AdmissionReason != "stale_source_head" {
		t.Fatalf("response=%+v", response)
	}
	if len(resolver.refCalls) != 1 || resolver.refCalls[0] != "org/repo:refs/heads/main" {
		t.Fatalf("head readback calls=%v", resolver.refCalls)
	}
	if len(resolver.calls) != 0 || len(rec.requests) != 0 {
		t.Fatalf("stale head reached tree/control resolution: tree=%v posts=%d", resolver.calls, len(rec.requests))
	}
}

func TestWebhookIngressDirectPushRejectsTreeReadbackMismatch(t *testing.T) {
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{}`}
	control := newDispatchServer(t, rec)
	defer control.Close()
	resolver := &fakeTreeResolver{tree: strings.Repeat("9", 40)}
	handler := &webhookIngressHandler{
		client:             testControlClient(t, 5*time.Second),
		policy:             directPolicy(t),
		secret:             []byte(testWebhookSecret),
		target:             control.URL + "/v1/control/jobs",
		directTrigger:      true,
		treeResolver:       resolver,
		workflowClassifier: directWorkflowClassifierForTests(t),
		routeInventory:     directRouteInventoryForTests(t),
		controlTimeout:     time.Second,
		stderr:             io.Discard,
	}
	req := signedWebhookRequest(t, http.MethodPost, "/github/source", directPushPayload(), "push", "a77ac432-0e32-d821-0a31-4a5d1c544cef")
	status, body := serveIngress(handler, req)
	if status != http.StatusBadGateway {
		t.Fatalf("status=%d body=%q", status, body)
	}
	if len(rec.requests) != 0 {
		t.Fatal("tree readback mismatch reached control plane")
	}
}

func TestWebhookIngressDirectUnmatchedEventDoesNotResolveTree(t *testing.T) {
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{}`}
	control := newDispatchServer(t, rec)
	defer control.Close()
	handler := &webhookIngressHandler{
		client:         testControlClient(t, 5*time.Second),
		policy:         directPolicy(t),
		secret:         []byte(testWebhookSecret),
		target:         control.URL + "/v1/control/jobs",
		directTrigger:  true,
		routeInventory: directRouteInventoryForTests(t),
		controlTimeout: time.Second,
		stderr:         io.Discard,
	}
	payload := strings.ReplaceAll(directPushPayload(), "org/repo", "org/other")
	req := signedWebhookRequest(t, http.MethodPost, "/github/source", payload, "push", "292f20a9-0027-178a-ff07-4dc9306913ad")
	status, body := serveIngress(handler, req)
	if status != http.StatusAccepted {
		t.Fatalf("status=%d body=%q", status, body)
	}
	if response := decodeIngressResponse(t, body); response.AdmissionReason != "no_selector_match" {
		t.Fatalf("response=%+v", response)
	}
	if len(rec.requests) != 0 || rec.policyRequests != 0 {
		t.Fatal("unmatched direct event reached control plane")
	}
}

func TestWebhookIngressDirectFailClosedWithoutTreeResolver(t *testing.T) {
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{}`}
	control := newDispatchServer(t, rec)
	defer control.Close()
	handler := &webhookIngressHandler{
		client:         testControlClient(t, 5*time.Second),
		policy:         directPolicy(t),
		secret:         []byte(testWebhookSecret),
		target:         control.URL + "/v1/control/jobs",
		directTrigger:  true,
		routeInventory: directRouteInventoryForTests(t),
		controlTimeout: time.Second,
		stderr:         io.Discard,
	}
	req := signedWebhookRequest(t, http.MethodPost, "/github/source", directPullRequestPayload("opened"), "pull_request", "b76e654c-46b3-34a7-6fa8-d01744d2e9fc")
	status, body := serveIngress(handler, req)
	if status != http.StatusInternalServerError {
		t.Fatalf("status=%d body=%q", status, body)
	}
	response := decodeIngressResponse(t, body)
	if len(response.Results) != 1 || response.Results[0].AdmissionReason != "tree_resolver_missing" {
		t.Fatalf("response=%+v", response)
	}
	if len(rec.requests) != 0 {
		t.Fatal("missing tree resolver reached control plane")
	}
}

func TestWebhookIngressDirectUnsupportedAndDisabledEventsDoNotPost(t *testing.T) {
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{}`}
	control := newDispatchServer(t, rec)
	defer control.Close()
	handler := &webhookIngressHandler{
		client:         testControlClient(t, 5*time.Second),
		policy:         directPolicy(t),
		secret:         []byte(testWebhookSecret),
		target:         control.URL + "/v1/control/jobs",
		directTrigger:  true,
		treeResolver:   &fakeTreeResolver{tree: testDirectTreeSHA},
		routeInventory: directRouteInventoryForTests(t),
		controlTimeout: time.Second,
		stderr:         io.Discard,
	}
	req := signedWebhookRequest(t, http.MethodPost, "/github/source", directPullRequestPayload("labeled"), "pull_request", "74225d6c-bf2c-faaa-e36d-dcb8bafa70c0")
	status, body := serveIngress(handler, req)
	if status != http.StatusAccepted {
		t.Fatalf("status=%d body=%q", status, body)
	}
	if response := decodeIngressResponse(t, body); response.AdmissionReason != "lifecycle_not_triggered" {
		t.Fatalf("response=%+v", response)
	}

	handler.directTrigger = false
	req = signedWebhookRequest(t, http.MethodPost, "/github/source", directPushPayload(), "push", "e4a0871e-0f0d-9087-4693-3a0ff587189f")
	status, body = serveIngress(handler, req)
	if status != http.StatusAccepted {
		t.Fatalf("disabled status=%d body=%q", status, body)
	}
	if response := decodeIngressResponse(t, body); response.AdmissionReason != "event_ignored" {
		t.Fatalf("disabled response=%+v", response)
	}
	if len(rec.requests) != 0 {
		t.Fatal("unsupported/disabled direct event reached control plane")
	}
}

func TestServeWebhookOptionsDirectRequirements(t *testing.T) {
	control := newDispatchServer(t, &dispatchRecorder{status: http.StatusOK})
	defer control.Close()
	args := serveWebhookOptionArgs(control.URL)
	args = append(args, "--direct-trigger", "--github-api-url", "https://api.github.com", "--github-token-file", "github-token", "--route-inventory", "workflow-routing.json", "--classifier-command", "/opt/ci-runners/classify-wrapper")
	opts, code := parseServeWebhookOptions(args, io.Discard)
	if code != -1 || !opts.directTrigger || opts.githubAPIURL != "https://api.github.com" || opts.routeInventory != "workflow-routing.json" || opts.classifierCommand != "/opt/ci-runners/classify-wrapper" {
		t.Fatalf("opts=%+v code=%d", opts, code)
	}
	for _, missing := range []string{"--github-api-url", "--github-token-file", "--route-inventory", "--classifier-command"} {
		bad := dropServeWebhookArgs(args, missing)
		if _, code := parseServeWebhookOptions(bad, io.Discard); code == -1 {
			t.Fatalf("%s accepted as missing", missing)
		}
	}
	insecure := replaceServeWebhookArg(args, "--github-api-url", "http://api.github.example")
	if _, code := parseServeWebhookOptions(insecure, io.Discard); code == -1 {
		t.Fatal("non-loopback plaintext GitHub API URL accepted for token use")
	}
	loopback := replaceServeWebhookArg(args, "--github-api-url", "http://127.0.0.1:9443")
	if _, code := parseServeWebhookOptions(loopback, io.Discard); code != -1 {
		t.Fatal("loopback test GitHub API URL rejected")
	}
}

func TestGitHubCommitTreeResolverContract(t *testing.T) {
	var gotPath, gotAuth, gotUA string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotAuth = r.Header.Get("Authorization")
		gotUA = r.Header.Get("User-Agent")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"commit":{"tree":{"sha":"` + testDirectTreeSHA + `"}}}`))
	}))
	defer server.Close()
	resolver, err := githubbridge.NewChecksClient(server.URL, "token", "test", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	tree, err := resolver.GetCommitTree(context.Background(), "org", "repo", testDirectHeadSHA)
	if err != nil || tree != testDirectTreeSHA {
		t.Fatalf("tree=%q err=%v", tree, err)
	}
	if gotPath != "/repos/org/repo/commits/"+testDirectHeadSHA || gotAuth != "Bearer token" || !strings.HasPrefix(gotUA, "chefgroep-exec-bridge/") {
		t.Fatalf("path=%q auth=%q ua=%q", gotPath, gotAuth, gotUA)
	}
}
