package direct

import (
	"encoding/json"
	"errors"
	"fmt"
	bridgecontrol "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/control"
	bridgepolicy "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/policy"
	bridgeworkflow "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/workflow"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func queueDigest(ch string) string {
	return "sha256:" + strings.Repeat(ch, 64)
}

func directSourceQueuePayloadData(payload, eventType, deliveryID string) string {
	inner := strings.TrimSuffix(strings.TrimPrefix(payload, "{"), "}")
	return fmt.Sprintf(`{"x_github_event":%q,"delivery_id":%q,%s}`, eventType, deliveryID, inner)
}

func directSourceQueueEnvelopeJSON(data string) string {
	return fmt.Sprintf(`{
		"schema_version":%q,
		"event_id":"71f30b63-e1bd-d33c-e6b2-622d289b9f6d",
		"idempotency_key":"github:71f30b63-e1bd-d33c-e6b2-622d289b9f6d",
		"source":"github",
		"timestamp":"2026-12-10T20:00:00Z",
		"edge_verification":{"hmac_sha256":"validated","raw_sha256":%q},
		"raw_archive":{"bucket":"evidence","key":"github/71f30b63-e1bd-d33c-e6b2-622d289b9f6d.json","sha256":%q},
		"data":%s
	}`, directSourceQueueSchemaVersion, queueDigest("a"), queueDigest("a"), data)
}

func TestDecodeDirectSourceQueueEventRequiresExactProvenanceContract(t *testing.T) {
	data := directSourceQueuePayloadData(directPushPayload(), "push", "71f30b63-e1bd-d33c-e6b2-622d289b9f6d")
	event, err := decodeDirectSourceQueueEvent([]byte(directSourceQueueEnvelopeJSON(data)))
	if err != nil {
		t.Fatal(err)
	}
	if event.Event != "push" || event.Repo != "org/repo" || event.HeadSHA != testDirectHeadSHA || event.TreeSHA != testDirectTreeSHA || event.DeliveryID != "71f30b63-e1bd-d33c-e6b2-622d289b9f6d" {
		t.Fatalf("event=%+v", event)
	}

	valid := directSourceQueueEnvelopeJSON(data)
	cases := map[string]string{
		"schema drift":         strings.Replace(valid, directSourceQueueSchemaVersion, "other/v0", 1),
		"source drift":         strings.Replace(valid, `"source":"github"`, `"source":"linear"`, 1),
		"idempotency drift":    strings.Replace(valid, "github:71f30b63-e1bd-d33c-e6b2-622d289b9f6d", "github:other", 1),
		"non-UTC timestamp":    strings.Replace(valid, "2026-12-10T20:00:00Z", "2026-12-10T21:00:00+01:00", 1),
		"missing archive":      strings.Replace(valid, `"bucket":"evidence"`, `"bucket":""`, 1),
		"bad raw digest":       strings.Replace(valid, `"raw_sha256":"`+queueDigest("a")+`"`, `"raw_sha256":"sha256:nothex"`, 1),
		"bad archive digest":   strings.Replace(valid, `"raw_archive":{"bucket":"evidence","key":"github/71f30b63-e1bd-d33c-e6b2-622d289b9f6d.json","sha256":"`+queueDigest("a")+`"}`, `"raw_archive":{"bucket":"evidence","key":"github/71f30b63-e1bd-d33c-e6b2-622d289b9f6d.json","sha256":"sha256:nothex"}`, 1),
		"delivery mismatch":    strings.Replace(valid, `"delivery_id":"71f30b63-e1bd-d33c-e6b2-622d289b9f6d"`, `"delivery_id":"other"`, 1),
		"unknown envelope key": strings.Replace(valid, `"data":`, `"unexpected":true,"data":`, 1),
		"trailing document":    valid + `{}`,
	}
	for name, raw := range cases {
		if _, err := decodeDirectSourceQueueEvent([]byte(raw)); err == nil {
			t.Fatalf("%s accepted", name)
		}
	}

	missingTreeData := directSourceQueuePayloadData(strings.Replace(directPushPayload(), `"head_commit":{"id":"`+testDirectHeadSHA+`","tree_id":"`+testDirectTreeSHA+`"}`, `"head_commit":null`, 1), "push", "71f30b63-e1bd-d33c-e6b2-622d289b9f6d")
	if _, err := decodeDirectSourceQueueEvent([]byte(directSourceQueueEnvelopeJSON(missingTreeData))); err == nil {
		t.Fatal("queue envelope without exact push tree provenance accepted")
	}
}

func TestDecodeDirectSourceQueueEventPullRequestKeepsResolverBoundary(t *testing.T) {
	data := directSourceQueuePayloadData(directPullRequestPayload("synchronize"), "pull_request", "71f30b63-e1bd-d33c-e6b2-622d289b9f6d")
	event, err := decodeDirectSourceQueueEvent([]byte(directSourceQueueEnvelopeJSON(data)))
	if err != nil {
		t.Fatal(err)
	}
	if event.Event != "pull_request" || event.Action != "synchronize" || event.HeadSHA != testDirectHeadSHA || event.TreeSHA != "" {
		t.Fatalf("event=%+v", event)
	}
}

func testCloudflareDeliveryID() string {
	return "01234567-89ab-4def-8123-456789abcdef"
}

func cloudflareQueueEventJSON(eventType, githubEvent, correlationID, payload string) string {
	delivery := testCloudflareDeliveryID()
	return fmt.Sprintf(`{
		"event_id":"evt-gh-%s",
		"event_type":%q,
		"occurred_at":"2026-12-10T23:59:00Z",
		"source":"github-webhook",
		"source_id":"org/repo",
		"idempotency_key":"github:%s",
		"correlation_id":%q,
		"payload":%s,
		"tags":{"schema":"github-ingress-v1","github_event":%q}
	}`, delivery, eventType, delivery, correlationID, payload, githubEvent)
}

func cloudflarePushPayloadJSON() string {
	return fmt.Sprintf(`{
		"repository":"org/repo",
		"repository_id":1001,
		"repository_visibility":"private",
		"repository_private":true,
		"ref":"refs/heads/main",
		"after_sha":%q,
		"before_sha":%q,
		"forced":false,
		"url":"https://github.com/org/repo/commit/%s"
	}`, testDirectHeadSHA, testDirectBeforeSHA, testDirectHeadSHA)
}

func cloudflarePullRequestPayloadJSON() string {
	return fmt.Sprintf(`{
		"repository":"org/repo",
		"repository_id":1001,
		"repository_visibility":"private",
		"repository_private":true,
		"number":7,
		"action":"synchronize",
		"head_sha":%q,
		"base_sha":%q,
		"head_ref":"feature",
		"base_ref":"main",
		"head_repo_id":1001,
		"base_repo_id":1001,
		"head_repo_same_as_base":true,
		"draft":false,
		"merged":false,
		"merge_sha":null,
		"url":"https://github.com/org/repo/pull/7"
	}`, testDirectHeadSHA, testDirectBeforeSHA)
}

func TestDecodeCloudflareQueueEventPushAndPullRequest(t *testing.T) {
	pushRaw := cloudflareQueueEventJSON("github.push", "push", testDirectHeadSHA, cloudflarePushPayloadJSON())
	push, err := decodeDirectSourceQueueEvent([]byte(pushRaw))
	if err != nil {
		t.Fatal(err)
	}
	if push.Event != "push" || push.Repo != "org/repo" || push.Ref != "refs/heads/main" || push.FreshnessRef != "refs/heads/main" || push.Before != testDirectBeforeSHA || push.HeadSHA != testDirectHeadSHA || push.TreeSHA != "" || push.DeliveryID != testCloudflareDeliveryID() || push.RepositoryID != 1001 || push.RepositoryVisibility != "private" || !push.RepositoryPrivate {
		t.Fatalf("push=%+v", push)
	}

	pullRaw := cloudflareQueueEventJSON("github.pull_request", "pull_request", "org/repo#7", cloudflarePullRequestPayloadJSON())
	pull, err := decodeDirectSourceQueueEvent([]byte(pullRaw))
	if err != nil {
		t.Fatal(err)
	}
	if pull.Event != "pull_request" || pull.Action != "synchronize" || pull.PullNumber != 7 || pull.Ref != "feature" || pull.FreshnessRef != "refs/heads/feature" || pull.HeadSHA != testDirectHeadSHA || pull.BaseSHA != testDirectBeforeSHA || pull.TreeSHA != "" || pull.RepositoryID != 1001 || pull.RepositoryVisibility != "private" || !pull.RepositoryPrivate {
		t.Fatalf("pull=%+v", pull)
	}
}

func TestDecodeCloudflareQueueEventMarksEditedAsValidatedBaseRetarget(t *testing.T) {
	payload := strings.Replace(cloudflarePullRequestPayloadJSON(), `"action":"synchronize"`, `"action":"edited"`, 1)
	raw := cloudflareQueueEventJSON("github.pull_request", "pull_request", "org/repo#7", payload)
	event, err := decodeDirectSourceQueueEvent([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	if event.Action != "edited" || !event.BaseRetarget || directPullRequestLifecycleKind(event) != "admission" {
		t.Fatalf("edited event=%+v lifecycle=%q", event, directPullRequestLifecycleKind(event))
	}
}

func TestDecodeCloudflareQueueEventAcceptsClosedMergedPullRequestEvidence(t *testing.T) {
	payload := strings.Replace(cloudflarePullRequestPayloadJSON(), `"action":"synchronize"`, `"action":"closed"`, 1)
	payload = strings.Replace(payload, `"merged":false`, `"merged":true`, 1)
	event, err := decodeDirectSourceQueueEvent([]byte(cloudflareQueueEventJSON("github.pull_request", "pull_request", "org/repo#7", payload)))
	if err != nil {
		t.Fatal(err)
	}
	if event.Action != "closed" || !event.Merged || directPullRequestLifecycleKind(event) != "cancellation" {
		t.Fatalf("closed merged event=%+v lifecycle=%q", event, directPullRequestLifecycleKind(event))
	}
}

func TestDecodeCloudflareQueueEventRejectsContractDrift(t *testing.T) {
	validPush := cloudflareQueueEventJSON("github.push", "push", testDirectHeadSHA, cloudflarePushPayloadJSON())
	validPull := cloudflareQueueEventJSON("github.pull_request", "pull_request", "org/repo#7", cloudflarePullRequestPayloadJSON())
	cases := map[string]string{
		"schema drift":                 strings.Replace(validPush, `"schema":"github-ingress-v1"`, `"schema":"other"`, 1),
		"source mismatch":              strings.Replace(validPush, `"source_id":"org/repo"`, `"source_id":"other/repo"`, 1),
		"correlation mismatch":         strings.Replace(validPush, `"correlation_id":"`+testDirectHeadSHA+`"`, `"correlation_id":"other"`, 1),
		"uppercase delivery":           strings.Replace(validPush, "evt-gh-01234567-89ab-4def-8123-456789abcdef", "evt-gh-01234567-89AB-4def-8123-456789abcdef", 1),
		"idempotency mismatch":         strings.Replace(validPush, `"idempotency_key":"github:01234567-89ab-4def-8123-456789abcdef"`, `"idempotency_key":"github:other"`, 1),
		"unknown payload key":          strings.Replace(validPush, `"forced":false,`, `"forced":false,"extra":true,`, 1),
		"push before missing":          strings.Replace(validPush, `"before_sha":"`+testDirectBeforeSHA+`"`, `"before_sha":null`, 1),
		"push tag ref":                 strings.Replace(validPush, `"ref":"refs/heads/main"`, `"ref":"refs/tags/v1"`, 1),
		"push url mismatch":            strings.Replace(validPush, `"url":"https://github.com/org/repo/commit/`+testDirectHeadSHA+`"`, `"url":"https://example.test/commit"`, 1),
		"fork head blocked":            strings.Replace(validPull, `"head_repo_same_as_base":true`, `"head_repo_same_as_base":false`, 1),
		"repo id inconsistency":        strings.Replace(validPull, `"base_repo_id":1001`, `"base_repo_id":2002`, 1),
		"missing head repo id":         strings.Replace(validPull, `"head_repo_id":1001,`, ``, 1),
		"missing base sha":             strings.Replace(validPull, `"base_sha":"`+testDirectBeforeSHA+`",`, ``, 1),
		"zero base sha":                strings.Replace(validPull, `"base_sha":"`+testDirectBeforeSHA+`"`, `"base_sha":"`+strings.Repeat("0", 40)+`"`, 1),
		"missing repository id":        strings.Replace(validPull, `"repository_id":1001,`, ``, 1),
		"visibility invalid":           strings.Replace(validPull, `"repository_visibility":"private"`, `"repository_visibility":"organization"`, 1),
		"private flag missing":         strings.Replace(validPull, `"repository_private":true,`, ``, 1),
		"visibility privacy mismatch":  strings.Replace(validPull, `"repository_visibility":"private"`, `"repository_visibility":"public"`, 1),
		"private visibility mismatch":  strings.Replace(validPull, `"repository_private":true`, `"repository_private":false`, 1),
		"missing pull draft":           strings.Replace(validPull, `"draft":false,`, ``, 1),
		"missing push forced":          strings.Replace(validPush, `"forced":false,`, ``, 1),
		"missing pull merged":          strings.Replace(validPull, `"merged":false,`, ``, 1),
		"synchronize merged":           strings.Replace(validPull, `"merged":false`, `"merged":true`, 1),
		"edited merged":                strings.Replace(strings.Replace(validPull, `"action":"synchronize"`, `"action":"edited"`, 1), `"merged":false`, `"merged":true`, 1),
		"ready for review still draft": strings.Replace(strings.Replace(validPull, `"action":"synchronize"`, `"action":"ready_for_review"`, 1), `"draft":false`, `"draft":true`, 1),
		"converted to draft not draft": strings.Replace(strings.Replace(strings.Replace(validPull, `"action":"synchronize"`, `"action":"converted_to_draft"`, 1), `"draft":false`, `"draft":true`, 1), `"draft":true`, `"draft":false`, 1),
		"repository whitespace":        strings.Replace(validPull, `"repository":"org/repo"`, `"repository":"org /repo"`, 1),
		"repository unicode":           strings.Replace(validPull, `"repository":"org/repo"`, `"repository":"org/répo"`, 1),
		"head id not repository":       strings.Replace(validPull, `"head_repo_id":1001`, `"head_repo_id":2002`, 1),
		"full head ref rejected":       strings.Replace(validPull, `"head_ref":"feature"`, `"head_ref":"refs/heads/feature"`, 1),
		"unknown top-level key":        strings.Replace(validPush, `"payload":`, `"unexpected":true,"payload":`, 1),
	}
	for name, raw := range cases {
		if _, err := decodeDirectSourceQueueEvent([]byte(raw)); err == nil {
			t.Fatalf("%s accepted", name)
		}
	}
}

func TestDecodeCloudflareQueueEventRejectsPullRequestTargetAsCandidate(t *testing.T) {
	payload := cloudflarePullRequestPayloadJSON()
	raw := cloudflareQueueEventJSON("github.pull_request_target", "pull_request_target", "org/repo#7", payload)
	if _, err := decodeDirectSourceQueueEvent([]byte(raw)); err == nil {
		t.Fatal("pull_request_target accepted as direct candidate execution")
	}
	masquerade := cloudflareQueueEventJSON("github.pull_request", "pull_request_target", "org/repo#7", payload)
	if _, err := decodeDirectSourceQueueEvent([]byte(masquerade)); err == nil {
		t.Fatal("pull_request_target tag masquerading as pull_request accepted")
	}
}

func TestWebhookIngressDirectAcceptsCleanHostedMigrationCandidate(t *testing.T) {
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{"id":"job_01KE5Q8600YP1F1M7WM20HANKA"}`}
	control := newDispatchServer(t, rec)
	defer control.Close()
	classification := directWorkflowClassificationReportForTests()
	classification.Jobs[0].TargetUntrustedEphemeral = false
	classification.Jobs[0].FindingCodes = []string{"GITHUB_HOSTED"}
	handler := &webhookIngressHandler{
		client:             testControlClient(t, 5*time.Second),
		policy:             directPolicy(t),
		secret:             []byte(testWebhookSecret),
		target:             control.URL + "/v1/control/jobs",
		directTrigger:      true,
		treeResolver:       &fakeTreeResolver{tree: testDirectTreeSHA},
		workflowClassifier: &fakeWorkflowClassifier{report: classification},
		routeInventory:     directRouteInventoryForTests(t),
		controlTimeout:     time.Second,
		stderr:             io.Discard,
	}
	req := signedWebhookRequest(t, http.MethodPost, "/github/source", directPullRequestPayload("synchronize"), "pull_request", "da8419db-5052-1472-9e88-51f53d60e3dd")
	status, body := serveIngress(handler, req)
	if status != http.StatusOK {
		t.Fatalf("status=%d body=%q", status, body)
	}
	if len(rec.requests) != 1 {
		t.Fatalf("control posts=%d, want 1", len(rec.requests))
	}
	var posted bridgecontrol.ControlJobBody
	if err := json.Unmarshal(rec.requests[0].Body, &posted); err != nil {
		t.Fatal(err)
	}
	manifest := posted.Impact.SourceEvent
	if manifest == nil || manifest.TargetUntrustedEphemeral || len(manifest.FindingCodes) != 1 || manifest.FindingCodes[0] != "GITHUB_HOSTED" {
		t.Fatalf("hosted source manifest=%+v", manifest)
	}
	if manifest.Capabilities == nil || len(manifest.Capabilities.WritePermissions) != 0 || len(manifest.Capabilities.SecretReferences) != 0 {
		t.Fatalf("hosted capability manifest=%+v", manifest.Capabilities)
	}
}

func TestWebhookIngressDirectWorkflowCommandBindingFailClosed(t *testing.T) {
	valid := directWorkflowBlobForTests()
	duplicate := []byte("name: CI\non: [pull_request]\njobs:\n  test:\n    steps:\n      - run: go test ./...\n      - run: go test ./...\n")
	unsupported := []byte("name: CI\non: [pull_request]\njobs:\n  test:\n    steps:\n      - run: go test ./...\n        continue-on-error: true\n")
	missing := []byte("name: CI\non: [pull_request]\njobs:\n  test:\n    steps:\n      - run: go test ./pkg/...\n")
	for name, tc := range map[string]struct {
		content           []byte
		sha               string
		classificationSHA string
	}{
		"command missing":          {content: missing},
		"duplicate command":        {content: duplicate},
		"unsupported step shape":   {content: unsupported},
		"classifier blob mismatch": {content: valid, classificationSHA: strings.Repeat("d", 40)},
	} {
		t.Run(name, func(t *testing.T) {
			rec := &dispatchRecorder{status: http.StatusCreated, body: `{"id":"job_01KE5Q8600YP1F1M7WM20HANKA"}`}
			control := newDispatchServer(t, rec)
			defer control.Close()
			resolver := &fakeTreeResolver{tree: testDirectTreeSHA, fileContent: tc.content, fileSHA: tc.sha}
			report := directWorkflowClassificationReportForTests("pull_request")
			report.Workflows[0].BlobSHA = gitBlobSHA1(tc.content)
			if tc.classificationSHA != "" {
				report.Workflows[0].BlobSHA = tc.classificationSHA
			}
			classifier := &fakeWorkflowClassifier{report: report}
			handler := &webhookIngressHandler{
				client:             testControlClient(t, 5*time.Second),
				policy:             directPolicy(t),
				secret:             []byte(testWebhookSecret),
				target:             control.URL + "/v1/control/jobs",
				directTrigger:      true,
				treeResolver:       resolver,
				workflowClassifier: classifier,
				routeInventory:     directRouteInventoryForTests(t),
				controlTimeout:     time.Second,
				stderr:             io.Discard,
			}
			req := signedWebhookRequest(t, http.MethodPost, "/github/source", directPullRequestPayload("synchronize"), "pull_request", "16b464ea-24bc-5bfb-bca7-bc80ccbb4efd")
			status, body := serveIngress(handler, req)
			if status != http.StatusAccepted {
				t.Fatalf("status=%d body=%q", status, body)
			}
			response := decodeIngressResponse(t, body)
			if response.Result != "skipped" || response.AdmissionReason != "workflow_command_binding_invalid" || len(response.Results) != 1 || response.Results[0].AdmissionReason != "workflow_command_binding_invalid" {
				t.Fatalf("response=%+v body=%s", response, body)
			}
			if len(rec.requests) != 0 {
				t.Fatalf("control-plane admission occurred despite invalid workflow command binding: %d", len(rec.requests))
			}
		})
	}
}

func TestWebhookIngressDirectWorkflowCommandBindingBlobHashMismatchIsUnverified(t *testing.T) {
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{"id":"job_01KE5Q8600YP1F1M7WM20HANKA"}`}
	control := newDispatchServer(t, rec)
	defer control.Close()
	resolver := &fakeTreeResolver{tree: testDirectTreeSHA, fileSHA: strings.Repeat("d", 40)}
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
	req := signedWebhookRequest(t, http.MethodPost, "/github/source", directPullRequestPayload("synchronize"), "pull_request", "47ef96fc-8cfb-3a36-4f6e-7b641f278f96")
	status, body := serveIngress(handler, req)
	if status != http.StatusBadGateway {
		t.Fatalf("status=%d body=%q", status, body)
	}
	response := decodeIngressResponse(t, body)
	if response.Result != "error" || response.AdmissionReason != "workflow_command_binding_unverified" {
		t.Fatalf("response=%+v body=%s", response, body)
	}
	if len(rec.requests) != 0 {
		t.Fatalf("control-plane admission occurred despite inconsistent workflow blob evidence: %d", len(rec.requests))
	}
}

func TestWebhookIngressDirectWorkflowCommandBindingResolverErrorIsUnverified(t *testing.T) {
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{"id":"job_01KE5Q8600YP1F1M7WM20HANKA"}`}
	control := newDispatchServer(t, rec)
	defer control.Close()
	resolver := &fakeTreeResolver{tree: testDirectTreeSHA, fileErr: errors.New("contents api unavailable")}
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
	req := signedWebhookRequest(t, http.MethodPost, "/github/source", directPullRequestPayload("synchronize"), "pull_request", "5d9137fe-3709-bc31-d327-bd08ea0caa8c")
	status, body := serveIngress(handler, req)
	if status != http.StatusBadGateway {
		t.Fatalf("status=%d body=%q", status, body)
	}
	response := decodeIngressResponse(t, body)
	if response.Result != "error" || response.AdmissionReason != "workflow_command_binding_unverified" {
		t.Fatalf("response=%+v body=%s", response, body)
	}
	if len(rec.requests) != 0 {
		t.Fatalf("control-plane admission occurred despite unverified workflow command binding: %d", len(rec.requests))
	}
}

func TestDirectJobImpactCarriesExactCheckoutFetchDepth(t *testing.T) {
	selector := directPolicy(t).Selectors[0]
	trigger := selector.DirectTrigger
	classification := directWorkflowClassificationReportForTests("push")
	event := bridgepolicy.DirectTriggerEvent{Event: "push", Repo: "org/repo", Ref: "refs/heads/main", HeadSHA: testDirectHeadSHA, TreeSHA: testDirectTreeSHA, FreshnessRef: "refs/heads/main"}
	binding := &bridgeworkflow.PortableWorkflowExecutionBinding{Command: trigger.Command, CheckoutFetchDepth: 0}
	impact := directJobImpact(event, trigger, selector.Admission, classification, &classification.Jobs[0], &classification.Workflows[0], binding)
	if impact.CheckoutFetchDepth == nil || *impact.CheckoutFetchDepth != 0 {
		t.Fatalf("impact checkout fetch depth=%v, want full-history depth 0", impact.CheckoutFetchDepth)
	}
	*binding = bridgeworkflow.PortableWorkflowExecutionBinding{Command: trigger.Command, CheckoutFetchDepth: 2}
	if *impact.CheckoutFetchDepth != 0 {
		t.Fatalf("impact aliases workflow checkout fetch-depth input: %d", *impact.CheckoutFetchDepth)
	}
	if err := domain.ValidateJobImpact(impact); err != nil {
		t.Fatalf("impact with exact checkout fetch depth rejected: %v", err)
	}
}

func TestDirectJobImpactCarriesExactExecutionTimeout(t *testing.T) {
	selector := directPolicy(t).Selectors[0]
	trigger := selector.DirectTrigger
	classification := directWorkflowClassificationReportForTests("push")
	event := bridgepolicy.DirectTriggerEvent{Event: "push", Repo: "org/repo", Ref: "refs/heads/main", HeadSHA: testDirectHeadSHA, TreeSHA: testDirectTreeSHA, FreshnessRef: "refs/heads/main"}
	timeout := int64(600)
	binding := &bridgeworkflow.PortableWorkflowExecutionBinding{Command: trigger.Command, ExecutionTimeoutSec: &timeout}
	impact := directJobImpact(event, trigger, selector.Admission, classification, &classification.Jobs[0], &classification.Workflows[0], binding)
	if impact.ExecutionTimeoutSec == nil || *impact.ExecutionTimeoutSec != 600 {
		t.Fatalf("impact execution timeout=%v, want 600", impact.ExecutionTimeoutSec)
	}
	*binding.ExecutionTimeoutSec = 1
	if *impact.ExecutionTimeoutSec != 600 {
		t.Fatalf("impact aliases workflow timeout input: %d", *impact.ExecutionTimeoutSec)
	}
	if err := domain.ValidateJobImpact(impact); err != nil {
		t.Fatalf("impact with exact timeout rejected: %v", err)
	}
}

func TestDirectJobImpactCarriesExactSecondaryCheckouts(t *testing.T) {
	selector := directPolicy(t).Selectors[0]
	trigger := selector.DirectTrigger
	classification := directWorkflowClassificationReportForTests("push")
	event := bridgepolicy.DirectTriggerEvent{Event: "push", Repo: "org/repo", Ref: "refs/heads/main", HeadSHA: testDirectHeadSHA, TreeSHA: testDirectTreeSHA, FreshnessRef: "refs/heads/main"}
	binding := &bridgeworkflow.PortableWorkflowExecutionBinding{Command: trigger.Command, CheckoutFetchDepth: 1, SecondaryCheckouts: []domain.ImpactSecondaryCheckout{{
		Repository:   "GroepOnline/design-system",
		RepositoryID: 1322419725,
		HeadSHA:      "7a489b05d4d6de8e22e934dfa6368a86446dcf03",
		TreeSHA:      "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee",
		Path:         ".design-system-validator",
		FetchDepth:   1,
	}}}
	impact := directJobImpact(event, trigger, selector.Admission, classification, &classification.Jobs[0], &classification.Workflows[0], binding)
	if len(impact.SecondaryCheckouts) != 1 || impact.SecondaryCheckouts[0].RepositoryID != 1322419725 {
		t.Fatalf("impact secondary checkouts=%+v", impact.SecondaryCheckouts)
	}
	binding.SecondaryCheckouts[0].RepositoryID = 1
	if impact.SecondaryCheckouts[0].RepositoryID != 1322419725 {
		t.Fatal("impact aliases workflow secondary checkout evidence")
	}
	if err := domain.ValidateJobImpact(impact); err != nil {
		t.Fatalf("impact with exact secondary checkout rejected: %v", err)
	}
}
