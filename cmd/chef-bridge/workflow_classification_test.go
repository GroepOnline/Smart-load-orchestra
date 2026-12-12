package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func testDirectClassificationEvent() directTriggerEvent {
	return directTriggerEvent{
		Event:        "push",
		Repo:         "org/repo",
		Ref:          "refs/heads/main",
		HeadSHA:      testDirectHeadSHA,
		TreeSHA:      testDirectTreeSHA,
		FreshnessRef: "refs/heads/main",
	}
}

func TestValidateWorkflowClassificationReportExactProvenance(t *testing.T) {
	report := directWorkflowClassificationReportForTests()
	if err := validateWorkflowClassificationReport(report, testDirectClassificationEvent()); err != nil {
		t.Fatal(err)
	}
	cases := map[string]func(*workflowClassificationReport){
		"schema drift":     func(r *workflowClassificationReport) { r.SchemaVersion = 2 },
		"mode drift":       func(r *workflowClassificationReport) { r.Mode = "READ_ONLY" },
		"repo mismatch":    func(r *workflowClassificationReport) { r.Repository = "org/other" },
		"head mismatch":    func(r *workflowClassificationReport) { r.HeadSHA = strings.Repeat("9", 40) },
		"tree mismatch":    func(r *workflowClassificationReport) { r.TreeSHA = strings.Repeat("8", 40) },
		"admission claim":  func(r *workflowClassificationReport) { r.AdmissionReady = true },
		"missing controls": func(r *workflowClassificationReport) { r.RequiredControls = r.RequiredControls[:2] },
		"duplicate jobs":   func(r *workflowClassificationReport) { r.Jobs = append(r.Jobs, r.Jobs[0]) },
		"missing capabilities": func(r *workflowClassificationReport) {
			r.Jobs[0].Capabilities = nil
		},
		"inconsistent artifact capability": func(r *workflowClassificationReport) {
			r.Jobs[0].Capabilities.ActionsArtifactStepCount = 1
		},
		"invalid permission resolution": func(r *workflowClassificationReport) {
			r.Jobs[0].Capabilities.PermissionResolution = "READ_ONLY"
		},
		"inconsistent unknown permission evidence": func(r *workflowClassificationReport) {
			r.Jobs[0].Capabilities.PermissionResolution = "UNKNOWN_REPOSITORY_DEFAULT"
			r.Jobs[0].Capabilities.PermissionScopeUnknown = false
		},
		"missing selectors": func(r *workflowClassificationReport) {
			r.Jobs[0].Selectors = nil
		},
		"multiple static selectors": func(r *workflowClassificationReport) {
			r.Jobs[0].Selectors = append(r.Jobs[0].Selectors, r.Jobs[0].Selectors[0])
		},
		"empty static selector labels": func(r *workflowClassificationReport) {
			r.Jobs[0].Selectors[0].Labels = []string{}
		},
		"invalid selector group": func(r *workflowClassificationReport) {
			group := "bad group"
			r.Jobs[0].Selectors[0].Group = &group
		},
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			copy := *directWorkflowClassificationReportForTests()
			copy.Jobs = append([]workflowClassificationJob{}, report.Jobs...)
			copy.Workflows = append([]workflowClassificationWorkflow{}, report.Workflows...)
			copy.RequiredControls = append([]string{}, report.RequiredControls...)
			mutate(&copy)
			if err := validateWorkflowClassificationReport(&copy, testDirectClassificationEvent()); err == nil {
				t.Fatalf("%s accepted", name)
			}
		})
	}
}

func TestParseWorkflowClassificationReportRequiresSelectorGroupKey(t *testing.T) {
	report, err := json.Marshal(directWorkflowClassificationReportForTests())
	if err != nil {
		t.Fatal(err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(report, &decoded); err != nil {
		t.Fatal(err)
	}
	jobs := decoded["jobs"].([]any)
	job := jobs[0].(map[string]any)
	selectors := job["selectors"].([]any)
	delete(selectors[0].(map[string]any), "group")
	withoutGroup, err := json.Marshal(decoded)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := parseWorkflowClassificationReport(withoutGroup); err == nil {
		t.Fatal("selector without explicit group key accepted")
	}
}

func TestDirectJobClassificationDecisionFailClosedMatrix(t *testing.T) {
	trigger := directPolicy(t).Selectors[0].DirectTrigger
	base := directWorkflowClassificationReportForTests()
	if job, _, reason := directJobClassificationDecision(base, trigger, "pull_request"); reason != "" || job == nil {
		t.Fatalf("valid classification blocked: job=%+v reason=%q", job, reason)
	}
	cases := map[string]func(*workflowClassificationReport){
		"missing job":        func(r *workflowClassificationReport) { r.Jobs[0].Job = "other" },
		"reusable":           func(r *workflowClassificationReport) { r.Jobs[0].Shape = "REUSABLE_WORKFLOW" },
		"dynamic selector":   func(r *workflowClassificationReport) { r.Jobs[0].SelectorState = "DYNAMIC_OR_UNRESOLVED" },
		"coverage missing":   func(r *workflowClassificationReport) { r.Jobs[0].Capabilities = nil },
		"capability finding": func(r *workflowClassificationReport) { r.Jobs[0].FindingCodes = []string{"UNTRUSTED_SECRET_REVIEW"} },
		"secret capability": func(r *workflowClassificationReport) {
			r.Jobs[0].Capabilities.SecretReferences = []string{"DEPLOY_TOKEN"}
		},
		"write capability": func(r *workflowClassificationReport) {
			r.Jobs[0].Capabilities.WritePermissions = []string{"id-token"}
		},
		"unknown repository default permission scope": func(r *workflowClassificationReport) {
			r.Jobs[0].Capabilities.PermissionResolution = "UNKNOWN_REPOSITORY_DEFAULT"
			r.Jobs[0].Capabilities.PermissionScopeUnknown = true
		},
		"invalid explicit permission scope": func(r *workflowClassificationReport) {
			r.Jobs[0].Capabilities.PermissionResolution = "INVALID_EXPLICIT_PERMISSIONS"
			r.Jobs[0].Capabilities.PermissionScopeUnknown = true
		},
		"artifact capability": func(r *workflowClassificationReport) {
			r.Jobs[0].Capabilities.ActionsArtifactDependency = true
			r.Jobs[0].Capabilities.ActionsArtifactStepCount = 1
		},
		"artifact finding": func(r *workflowClassificationReport) {
			r.Jobs[0].FindingCodes = []string{"ACTIONS_ARTIFACT_DEPENDENCY"}
		},
	}
	want := map[string]string{
		"missing job":        "workflow_classification_job_missing",
		"reusable":           "workflow_classification_shape_blocked",
		"dynamic selector":   "workflow_classification_selector_unknown",
		"coverage missing":   "workflow_capability_coverage_missing",
		"capability finding": "workflow_capability_blocked",
		"secret capability":  "workflow_capability_blocked",
		"write capability":   "workflow_capability_blocked",
		"unknown repository default permission scope": "workflow_capability_blocked",
		"invalid explicit permission scope":           "workflow_capability_blocked",
		"artifact capability":                         "workflow_capability_blocked",
		"artifact finding":                            "workflow_capability_blocked",
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			report := directWorkflowClassificationReportForTests()
			mutate(report)
			if _, _, reason := directJobClassificationDecision(report, trigger, "pull_request"); reason != want[name] {
				t.Fatalf("reason=%q want %q", reason, want[name])
			}
		})
	}
}

func TestDirectJobClassificationDecisionAcceptsCleanHostedMigrationCandidate(t *testing.T) {
	trigger := directPolicy(t).Selectors[0].DirectTrigger
	report := directWorkflowClassificationReportForTests()
	report.Jobs[0].TargetUntrustedEphemeral = false
	report.Jobs[0].FindingCodes = []string{"GITHUB_HOSTED"}
	if job, _, reason := directJobClassificationDecision(report, trigger, "pull_request"); reason != "" || job == nil {
		t.Fatalf("clean hosted migration candidate blocked: job=%+v reason=%q", job, reason)
	}
	report = directWorkflowClassificationReportForTests()
	report.Jobs[0].TargetUntrustedEphemeral = false
	report.Jobs[0].FindingCodes = []string{"GITHUB_HOSTED", "EXTERNAL_VENDOR"}
	if _, _, reason := directJobClassificationDecision(report, trigger, "pull_request"); reason != "workflow_capability_blocked" {
		t.Fatalf("unknown additional finding reason=%q", reason)
	}
}

func TestDirectJobClassificationDecisionAcceptsOriginalLanePinningFinding(t *testing.T) {
	trigger := directPolicy(t).Selectors[0].DirectTrigger
	report := directWorkflowClassificationReportForTests()
	report.Jobs[0].FindingCodes = []string{"MISSING_SCALE_SET_GROUP"}
	if job, _, reason := directJobClassificationDecision(report, trigger, "pull_request"); reason != "" || job == nil {
		t.Fatalf("clean original-lane pinning finding blocked: job=%+v reason=%q", job, reason)
	}
}

func TestDirectJobClassificationDecisionUsesConcretePushSemantics(t *testing.T) {
	trigger := directPolicy(t).Selectors[0].DirectTrigger
	report := directWorkflowClassificationReportForTests("push")
	if job, _, reason := directJobClassificationDecision(report, trigger, "push"); reason != "" || job == nil {
		t.Fatalf("valid push classification blocked: job=%+v reason=%q", job, reason)
	}
	if _, _, reason := directJobClassificationDecision(report, trigger, "pull_request"); reason != "workflow_trigger_event_missing" {
		t.Fatalf("pull_request against push-only workflow reason=%q", reason)
	}
}

func TestValidateWorkflowClassificationReportRejectsSemanticDrift(t *testing.T) {
	report := directWorkflowClassificationReportForTests()
	report.Workflows[0].EventSemantics["pull_request"] = "TRUSTED_BASE_EVENT"
	if err := validateWorkflowClassificationReport(report, testDirectClassificationEvent()); err == nil {
		t.Fatal("inconsistent event semantics accepted")
	}
	report = directWorkflowClassificationReportForTests()
	report.Workflows[0].TriggerEvents = nil
	if err := validateWorkflowClassificationReport(report, testDirectClassificationEvent()); err == nil {
		t.Fatal("workflow without explicit trigger events accepted")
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

func TestCommandWorkflowClassifierExecutesBoundedContractCommand(t *testing.T) {
	dir := t.TempDir()
	output := filepath.Join(dir, "classification.json")
	report := directWorkflowClassificationReportForTests()
	data, err := jsonMarshalForTest(report)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(output, data, 0o600); err != nil {
		t.Fatal(err)
	}
	script := filepath.Join(dir, "classifier")
	scriptBody := fmt.Sprintf("#!/bin/sh\ntest \"$1\" = --repository || exit 9\ntest \"$2\" = org/repo || exit 9\ntest \"$3\" = --head-sha || exit 9\ntest \"$4\" = %s || exit 9\ntest \"$5\" = --tree-sha || exit 9\ntest \"$6\" = %s || exit 9\ntest \"$GH_TOKEN\" = classifier-token || exit 8\ntest \"${CHEF_AUTH_TOKEN+x}\" != x || exit 7\ncat %s\n", testDirectHeadSHA, testDirectTreeSHA, output)
	if err := os.WriteFile(script, []byte(scriptBody), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CHEF_AUTH_TOKEN", "control-write")
	classifier, err := newCommandWorkflowClassifier(script, "classifier-token")
	if err != nil {
		t.Fatal(err)
	}
	got, err := classifier.ClassifyWorkflow(context.Background(), "org/repo", testDirectHeadSHA, testDirectTreeSHA)
	if err != nil {
		t.Fatal(err)
	}
	if got.HeadSHA != testDirectHeadSHA || got.TreeSHA != testDirectTreeSHA {
		t.Fatalf("report=%+v", got)
	}
}

func jsonMarshalForTest(value any) ([]byte, error) {
	return json.Marshal(value)
}

func TestClassifiedWorkflowEventDecisionEvaluatesConcreteSourceEventSemantics(t *testing.T) {
	workflow := &workflowClassificationWorkflow{
		Workflow:           ".github/workflows/deployment-verifier-ci.yml",
		BlobSHA:            "cccccccccccccccccccccccccccccccccccccccc",
		TriggerEvents:      []string{"workflow_dispatch", "pull_request", "push"},
		EventSemantics:     map[string]string{"workflow_dispatch": "OPERATOR_DISPATCH_EVENT", "pull_request": "CANDIDATE_MERGE_EVENT", "push": "EXACT_SOURCE_EVENT"},
		ExecutionSemantics: "MIXED_EVENT_SEMANTICS",
	}
	if decision := classifiedWorkflowEventDecision(workflow, "pull_request"); decision != "" {
		t.Fatalf("pull_request blocked by orthogonal workflow_dispatch semantics: %s", decision)
	}
	if decision := classifiedWorkflowEventDecision(workflow, "push"); decision != "" {
		t.Fatalf("push blocked by orthogonal workflow_dispatch semantics: %s", decision)
	}
	workflow.EventSemantics["pull_request"] = "TRUSTED_BASE_EVENT"
	if decision := classifiedWorkflowEventDecision(workflow, "pull_request"); decision != "workflow_event_semantics_blocked" {
		t.Fatalf("trusted-base pull_request decision=%q", decision)
	}
}
