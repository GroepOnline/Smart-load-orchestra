package main

import (
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func writeRouteInventoryFixture(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "workflow-routing.json")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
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

func TestLoadDirectRouteInventoryMirrorsCIRunnersContract(t *testing.T) {
	inventory, err := loadDirectRouteInventory(writeRouteInventoryFixture(t, validRouteInventoryFixture()))
	if err != nil {
		t.Fatal(err)
	}
	route, reason := inventory.directRouteForRepo("groeponline/EXAMPLE")
	if reason != "" || route.ID != "generic-private-ci" || route.TrustClass != "untrusted_ephemeral_ci" {
		t.Fatalf("route=%+v reason=%q", route, reason)
	}
}

func TestLoadDirectRouteInventoryFailClosedValidation(t *testing.T) {
	valid := validRouteInventoryFixture()
	cases := map[string]string{
		"schema drift":       strings.Replace(valid, `"schema_version":1`, `"schema_version":2`, 1),
		"observed drift":     strings.Replace(valid, `"observed_at":"2026-12-10"`, `"observed_at":"2026-12-10T00:00:00Z"`, 1),
		"empty repositories": strings.Replace(valid, `"repositories":["GroepOnline/example"]`, `"repositories":[]`, 1),
		"duplicate repo":     strings.Replace(valid, `"repositories":["GroepOnline/example"]`, `"repositories":["GroepOnline/example","groeponline/example"]`, 1),
		"trailing data":      valid + `{}`,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := loadDirectRouteInventory(writeRouteInventoryFixture(t, body)); err == nil {
				t.Fatalf("%s accepted", name)
			}
		})
	}
}

func TestDirectRouteForRepoBlockedDecisions(t *testing.T) {
	inventory, err := loadDirectRouteInventory(writeRouteInventoryFixture(t, validRouteInventoryFixture()))
	if err != nil {
		t.Fatal(err)
	}
	if _, reason := inventory.directRouteForRepo("GroepOnline/missing"); reason != "route_not_in_inventory" {
		t.Fatalf("missing reason=%q", reason)
	}
	inventory.Routes[0].Status = "configured_unproven"
	if _, reason := inventory.directRouteForRepo("GroepOnline/example"); reason != "route_not_active_proven" {
		t.Fatalf("inactive reason=%q", reason)
	}
	inventory.Routes[0].Status = routeStatusActiveProven
	inventory.Routes = append(inventory.Routes, inventory.Routes[0])
	inventory.Routes[1].ID = "fallback"
	if _, reason := inventory.directRouteForRepo("GroepOnline/example"); reason != "route_ambiguous" {
		t.Fatalf("ambiguous reason=%q", reason)
	}
}

func directIngressWithInventory(t *testing.T, inventory *directRouteInventory) (*webhookIngressHandler, *fakeTreeResolver, *dispatchRecorder) {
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
	if status != http.StatusBadGateway {
		t.Fatalf("status=%d body=%q", status, body)
	}
	response := decodeIngressResponse(t, body)
	if response.Result != "error" || response.AdmissionReason != "route_trust_mismatch" {
		t.Fatalf("response=%+v", response)
	}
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
