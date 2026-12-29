package direct

import (
	"io"
	"net/http"
	"testing"
	"time"

	bridgepolicy "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/policy"
)

func directIngressWithInventory(t *testing.T, inventory *bridgepolicy.DirectRouteInventory) (*webhookIngressHandler, *fakeTreeResolver, *dispatchRecorder) {
	t.Helper()
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{}`}
	control := newDispatchServer(t, rec)
	t.Cleanup(control.Close)
	resolver := &fakeTreeResolver{tree: testDirectTreeSHA}
	handler := &webhookIngressHandler{
		client:             testControlClient(t, 5*time.Second),
		policy:             directPolicy(t),
		secret:             []byte(testWebhookSecret),
		target:             control.URL + "/v1/control/jobs",
		directTrigger:      true,
		treeResolver:       resolver,
		workflowClassifier: directWorkflowClassifierForTests(t),
		routeInventory:     inventory,
		controlTimeout:     time.Second,
		stderr:             io.Discard,
	}
	return handler, resolver, rec
}

func TestWebhookIngressDirectRouteInventoryBlocksBeforeTreeOrControl(t *testing.T) {
	inventory := directRouteInventoryForTests(t)
	inventory.Routes[0].Repositories = []string{"org/other"}
	handler, resolver, rec := directIngressWithInventory(t, inventory)
	req := signedWebhookRequest(t, http.MethodPost, "/github/source", directPullRequestPayload("opened"), "pull_request", "2902631f-71dc-1f16-a2ba-926eb0acbea4")
	status, body := serveIngress(handler, req)
	if status != http.StatusAccepted {
		t.Fatalf("status=%d body=%q", status, body)
	}
	response := decodeIngressResponse(t, body)
	if len(response.Results) != 1 || response.Results[0].AdmissionReason != "route_not_in_inventory" {
		t.Fatalf("response=%+v", response)
	}
	if len(resolver.calls) != 0 || len(rec.requests) != 0 {
		t.Fatalf("blocked route reached resolver/control: calls=%v posts=%d", resolver.calls, len(rec.requests))
	}
}

func TestWebhookIngressDirectRouteTrustMismatchBlocksAdmission(t *testing.T) {
	inventory := directRouteInventoryForTests(t)
	inventory.Routes[0].TrustClass = "trusted_persistent_cd"
	handler, resolver, rec := directIngressWithInventory(t, inventory)
	req := signedWebhookRequest(t, http.MethodPost, "/github/source", directPullRequestPayload("opened"), "pull_request", "c7e0e87b-5877-0be8-97bb-4f21862e989e")
	status, body := serveIngress(handler, req)
	if status != http.StatusAccepted {
		t.Fatalf("status=%d body=%q", status, body)
	}
	response := decodeIngressResponse(t, body)
	if len(response.Results) != 1 || response.Results[0].AdmissionReason != "route_trust_mismatch" || response.Results[0].RouteID != "generic-private-ci" {
		t.Fatalf("response=%+v", response)
	}
	if len(resolver.calls) != 1 {
		t.Fatalf("resolver calls=%v, want exact readback before selector classification", resolver.calls)
	}
	if len(rec.requests) != 0 {
		t.Fatal("trust mismatch reached control plane")
	}
}

func TestWebhookIngressDirectCapabilityFindingBlocksBeforeControl(t *testing.T) {
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{"id":"job_01KE5Q8600YP1F1M7WM20HANKA"}`}
	control := newDispatchServer(t, rec)
	defer control.Close()
	resolver := &fakeTreeResolver{tree: testDirectTreeSHA}
	classification := directWorkflowClassificationReportForTests()
	classification.Jobs[0].FindingCodes = []string{"UNTRUSTED_SECRET_REVIEW"}
	handler := &webhookIngressHandler{
		client:             testControlClient(t, 5*time.Second),
		policy:             directPolicy(t),
		secret:             []byte(testWebhookSecret),
		target:             control.URL + "/v1/control/jobs",
		directTrigger:      true,
		treeResolver:       resolver,
		workflowClassifier: &fakeWorkflowClassifier{report: classification},
		routeInventory:     directRouteInventoryForTests(t),
		controlTimeout:     time.Second,
		stderr:             io.Discard,
	}
	req := signedWebhookRequest(t, http.MethodPost, "/github/source", directPullRequestPayload("opened"), "pull_request", "18917629-c5a0-3295-4bb4-6f2eca2d5cc5")
	status, body := serveIngress(handler, req)
	if status != http.StatusAccepted {
		t.Fatalf("status=%d body=%q", status, body)
	}
	response := decodeIngressResponse(t, body)
	if len(response.Results) != 1 || response.Results[0].AdmissionReason != "workflow_capability_blocked" {
		t.Fatalf("response=%+v", response)
	}
	if len(rec.requests) != 0 {
		t.Fatal("capability-blocked direct admission reached control plane")
	}
}

func TestWebhookIngressDirectUnknownPermissionScopeBlocksBeforeControl(t *testing.T) {
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{"id":"job_01KE5Q8600YP1F1M7WM20HANKA"}`}
	control := newDispatchServer(t, rec)
	defer control.Close()
	resolver := &fakeTreeResolver{tree: testDirectTreeSHA}
	classification := directWorkflowClassificationReportForTests()
	classification.Jobs[0].Capabilities.PermissionResolution = "UNKNOWN_REPOSITORY_DEFAULT"
	classification.Jobs[0].Capabilities.PermissionScopeUnknown = true
	handler := &webhookIngressHandler{
		client:             testControlClient(t, 5*time.Second),
		policy:             directPolicy(t),
		secret:             []byte(testWebhookSecret),
		target:             control.URL + "/v1/control/jobs",
		directTrigger:      true,
		treeResolver:       resolver,
		workflowClassifier: &fakeWorkflowClassifier{report: classification},
		routeInventory:     directRouteInventoryForTests(t),
		controlTimeout:     time.Second,
		stderr:             io.Discard,
	}
	req := signedWebhookRequest(t, http.MethodPost, "/github/source", directPullRequestPayload("opened"), "pull_request", "40250bbc-46d2-49cb-68c1-86ee233fc6f5")
	status, body := serveIngress(handler, req)
	if status != http.StatusAccepted {
		t.Fatalf("status=%d body=%q", status, body)
	}
	response := decodeIngressResponse(t, body)
	if len(response.Results) != 1 || response.Results[0].AdmissionReason != "workflow_capability_blocked" {
		t.Fatalf("response=%+v", response)
	}
	if len(rec.requests) != 0 {
		t.Fatal("unknown-permission direct admission reached control plane")
	}
}
