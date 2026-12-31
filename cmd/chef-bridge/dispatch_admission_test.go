package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	bridgecontrol "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/control"
	bridgepolicy "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/policy"
)

func admissionSelectors(handoff string) string {
	return fmt.Sprintf(`[{"name":"ci","repos":["org/repo"],"labels":["ci"],"label_mode":"all","admission":{"tenant_id":"chefgroep","pool_id":"polp_01KE5Q86002G7PT7N53C4F5A0S","source_id":"src_01KE5Q8600YP1F1M7WM20HANKA","profile_id":"prf_01KE5Q8600YP1F1M7WM20HANKA","priority":10,"trust_tier":"untrusted_ephemeral_ci","handoff_mode":%q,"estimated_units":900,"budget_id":"bud_01KE5Q8600YP1F1M7WM20HANKA"}}]`, handoff)
}

func admissionPolicyPath(t *testing.T, mode, handoff string) string {
	t.Helper()
	return writeFile(t, "canary-admission.json", policyWithVersion("1.2", mode, 100, admissionSelectors(handoff)))
}

func workflowJobAdmissionPayload(action, status, extra string) string {
	if status == "" {
		status = action
	}
	return fmt.Sprintf(`{"action":%q,"repository":{"full_name":"org/repo"}%s,"workflow_job":{"id":456,"run_id":123,"run_attempt":2,"status":%q,"workflow_name":"CI","name":"test-build","labels":["ci"],"head_sha":"%s"}}`,
		action, extra, status, testHeadSHA)
}

func TestWorkflowJobConflictingIdentityFailsClosed(t *testing.T) {
	payload := workflowJobAdmissionPayload("queued", "", `,"run_id":999`)
	var j bridgepolicy.WebhookJob
	if err := json.Unmarshal([]byte(payload), &j); err == nil || !strings.Contains(err.Error(), "conflicting workflow_job run_id") {
		t.Fatalf("err=%v, want conflicting run_id rejection", err)
	}
}

func TestDispatchAdmissionSelectedShadowPostsCanonicalJob(t *testing.T) {
	policy := admissionPolicyPath(t, "shadow", "jit_ephemeral")
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{"id":"job_01KE5Q8600YP1F1M7WM20HANKA"}`}
	server := newDispatchServer(t, rec)
	defer server.Close()
	payload := writeFile(t, "payload.json", workflowJobAdmissionPayload("queued", "", ""))

	code, out, errb := invoke(t, []string{
		"dispatch-admission", "--policy", policy, "--endpoint", server.URL + "/v1/control/jobs?existing=1",
		"--payload", payload,
	}, nil)
	if code != 0 {
		t.Fatalf("code=%d stdout=%q stderr=%q", code, out, errb)
	}
	if len(rec.requests) != 1 {
		t.Fatalf("requests=%d, want 1", len(rec.requests))
	}
	req := rec.requests[0]
	if req.Method != http.MethodPost || req.Path != "/v1/control/jobs" {
		t.Fatalf("request %s %s", req.Method, req.Path)
	}
	if strings.Contains(req.Query, "dry_run") || !strings.Contains(req.Query, "existing=1") || !strings.Contains(req.Query, "expected_dispatch_mode=shadow") {
		t.Fatalf("query=%q", req.Query)
	}
	wantKey := "github-workflow-job:org/repo:123:456:2"
	if got := req.Header.Get("Idempotency-Key"); got != wantKey {
		t.Fatalf("Idempotency-Key=%q want %q", got, wantKey)
	}
	var body bridgecontrol.ControlJobBody
	if err := json.Unmarshal(req.Body, &body); err != nil {
		t.Fatalf("canonical job body not JSON: %v", err)
	}
	if body.TenantID != "chefgroep" || body.PoolID != "polp_01KE5Q86002G7PT7N53C4F5A0S" || body.SourceID != "src_01KE5Q8600YP1F1M7WM20HANKA" || body.ProfileID != "prf_01KE5Q8600YP1F1M7WM20HANKA" {
		t.Fatalf("body ids=%+v", body)
	}
	if body.HandoffMode != "jit_ephemeral" || body.EstimatedUnits != 900 || body.Priority != 10 || body.TrustTier != "untrusted_ephemeral_ci" || body.BudgetID == nil || *body.BudgetID != "bud_01KE5Q8600YP1F1M7WM20HANKA" {
		t.Fatalf("body=%+v", body)
	}
	if body.IdempotencyKey != wantKey {
		t.Fatalf("body idempotency=%q want %q", body.IdempotencyKey, wantKey)
	}
	var envelope map[string]any
	if err := json.Unmarshal(req.Body, &envelope); err != nil {
		t.Fatal(err)
	}
	for _, serverOwned := range []string{"id", "schema_version", "revision", "created_at", "updated_at", "state"} {
		if _, present := envelope[serverOwned]; present {
			t.Fatalf("bridge must not own envelope field %s: %v", serverOwned, envelope)
		}
	}
	var report bridgecontrol.AdmissionReport
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatalf("report not JSON: %v", err)
	}
	if !report.Posted || report.HTTPStatus != http.StatusCreated || report.JobID != "job_01KE5Q8600YP1F1M7WM20HANKA" || report.IdempotencyKey != wantKey {
		t.Fatalf("report=%+v", report)
	}
}

func TestDispatchAdmissionInvalidSuccessResponseFailsClosed(t *testing.T) {
	policy := admissionPolicyPath(t, "shadow", "jit_ephemeral")
	payload := writeFile(t, "payload.json", workflowJobAdmissionPayload("queued", "", ""))
	for _, body := range []string{`{}`, `{"id":"not-a-job-id"}`} {
		t.Run(body, func(t *testing.T) {
			rec := &dispatchRecorder{status: http.StatusCreated, body: body}
			server := newDispatchServer(t, rec)
			defer server.Close()
			code, out, _ := invoke(t, []string{"dispatch-admission", "--policy", policy, "--endpoint", server.URL, "--payload", payload}, nil)
			if code != 1 {
				t.Fatalf("code=%d want 1 out=%q", code, out)
			}
			if len(rec.requests) != 1 {
				t.Fatalf("requests=%d, want 1", len(rec.requests))
			}
			var report bridgecontrol.AdmissionReport
			if err := json.Unmarshal([]byte(out), &report); err != nil {
				t.Fatal(err)
			}
			if !report.Posted || report.JobID != "" || report.AdmissionReason != "admission_response_invalid" {
				t.Fatalf("report=%+v", report)
			}
		})
	}
}

func TestDispatchAdmissionTruncatedSuccessIsUnverified(t *testing.T) {
	policy := admissionPolicyPath(t, "shadow", "jit_ephemeral")
	payload := writeFile(t, "payload.json", workflowJobAdmissionPayload("queued", "", ""))
	prefix := `{"id":"job_01KE5Q8600YP1F1M7WM20HANKA"}`
	rec := &dispatchRecorder{status: http.StatusCreated, body: prefix + strings.Repeat(" ", bridgecontrol.MaxResponseBodyBytes)}
	server := newDispatchServer(t, rec)
	defer server.Close()
	code, out, _ := invoke(t, []string{"dispatch-admission", "--policy", policy, "--endpoint", server.URL, "--payload", payload}, nil)
	if code != 1 {
		t.Fatalf("code=%d want 1 out=%q", code, out)
	}
	var report bridgecontrol.AdmissionReport
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatal(err)
	}
	if !report.ResponseTruncated || report.JobID != "" || report.AdmissionReason != "admission_post_unverified" {
		t.Fatalf("report=%+v", report)
	}
}

func TestDispatchAdmissionServerRejectionIsFailClosed(t *testing.T) {
	var sawPOST atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/v1/control/policy") {
			_, _ = w.Write([]byte(`{"dispatch_mode":"shadow"}`))
			return
		}
		sawPOST.Store(true)
		http.Error(w, `{"code":"ERR_UNPROCESSABLE"}`, http.StatusUnprocessableEntity)
	}))
	defer server.Close()

	policy := admissionPolicyPath(t, string(bridgepolicy.ModeShadow), "jit_ephemeral")
	var stdout, stderr bytes.Buffer
	code := run([]string{"dispatch-admission", "--policy", policy, "--endpoint", server.URL, "--payload", "-"}, strings.NewReader(workflowJobAdmissionPayload("queued", "", "")), &stdout, &stderr)
	if code == 0 {
		t.Fatalf("code=0 stderr=%s", stderr.String())
	}
	if !sawPOST.Load() {
		t.Fatal("expected canonical admission POST")
	}
	var report bridgecontrol.AdmissionReport
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
		t.Fatalf("report json: %v (%q)", err, stdout.String())
	}
	if !report.Posted || report.HTTPStatus != http.StatusUnprocessableEntity || report.AdmissionReason != "admission_rejected" {
		t.Fatalf("report=%+v", report)
	}
}

func TestDispatchAdmissionTransportFailureDoesNotClaimPost(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/v1/control/policy") {
			_, _ = w.Write([]byte(`{"dispatch_mode":"shadow"}`))
			return
		}
		hijacker, ok := w.(http.Hijacker)
		if !ok {
			t.Errorf("test response writer cannot hijack connection")
			return
		}
		conn, _, err := hijacker.Hijack()
		if err != nil {
			t.Errorf("hijack admission POST connection: %v", err)
			return
		}
		_ = conn.Close()
	}))
	defer server.Close()

	policy := admissionPolicyPath(t, "shadow", "jit_ephemeral")
	payload := writeFile(t, "payload.json", workflowJobAdmissionPayload("queued", "", ""))
	code, out, _ := invoke(t, []string{"dispatch-admission", "--policy", policy, "--endpoint", server.URL, "--payload", payload}, nil)
	if code == 0 {
		t.Fatalf("code=0 stdout=%q", out)
	}
	var report bridgecontrol.AdmissionReport
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatalf("report json: %v (%q)", err, out)
	}
	if report.Posted || report.AdmissionReason != "admission_post_unverified" {
		t.Fatalf("report=%+v", report)
	}
}

func TestDispatchAdmissionBaseEndpointUsesCanonicalJobsPath(t *testing.T) {
	policy := admissionPolicyPath(t, "shadow", "jit_ephemeral")
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{"id":"job_01KE5Q8600YP1F1M7WM20HANKA"}`}
	server := newDispatchServer(t, rec)
	defer server.Close()
	payload := writeFile(t, "payload.json", workflowJobAdmissionPayload("queued", "", ""))

	code, out, errb := invoke(t, []string{"dispatch-admission", "--policy", policy, "--endpoint", server.URL, "--payload", payload}, nil)
	if code != 0 {
		t.Fatalf("code=%d stdout=%q stderr=%q", code, out, errb)
	}
	if len(rec.requests) != 1 || rec.requests[0].Path != "/v1/control/jobs" {
		t.Fatalf("requests=%+v", rec.requests)
	}
}

func TestDispatchAdmissionRejectsDryRunEndpoint(t *testing.T) {
	policy := admissionPolicyPath(t, "shadow", "jit_ephemeral")
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{}`}
	server := newDispatchServer(t, rec)
	defer server.Close()
	payload := writeFile(t, "payload.json", workflowJobAdmissionPayload("queued", "", ""))

	code, _, errb := invoke(t, []string{"dispatch-admission", "--policy", policy, "--endpoint", server.URL + "/v1/control/jobs?dry_run=true", "--payload", payload}, nil)
	if code == 0 {
		t.Fatal("expected dry_run endpoint rejection")
	}
	if len(rec.requests) != 0 {
		t.Fatal("dry_run endpoint must not receive admission POST")
	}
	if !strings.Contains(errb, "dry_run") {
		t.Fatalf("stderr=%q, want dry_run rejection", errb)
	}
}

func TestDispatchAdmissionSkipsNonQueuedLifecycle(t *testing.T) {
	policy := admissionPolicyPath(t, "shadow", "jit_ephemeral")
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{}`}
	server := newDispatchServer(t, rec)
	defer server.Close()
	payload := writeFile(t, "payload.json", workflowJobAdmissionPayload("completed", "", ""))

	code, out, _ := invoke(t, []string{"dispatch-admission", "--policy", policy, "--endpoint", server.URL, "--payload", payload}, nil)
	if code != 0 {
		t.Fatalf("code=%d out=%q", code, out)
	}
	if len(rec.requests) != 0 {
		t.Fatal("non-queued lifecycle must not post admission")
	}
	var report bridgecontrol.AdmissionReport
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatal(err)
	}
	if report.Posted || report.AdmissionReason != "lifecycle_not_queued" {
		t.Fatalf("report=%+v", report)
	}
}

func TestDispatchAdmissionFailClosedInput(t *testing.T) {
	for _, tt := range []struct {
		name    string
		payload string
		want    string
	}{
		{"missing action", strings.Replace(workflowJobAdmissionPayload("queued", "", ""), `"action":"queued",`, ``, 1), "lifecycle_missing"},
		{"unsupported action", workflowJobAdmissionPayload("custom", "", ""), "lifecycle_invalid"},
		{"action status conflict", workflowJobAdmissionPayload("queued", "in_progress", ""), "lifecycle_conflict"},
		{"missing queued status", strings.Replace(workflowJobAdmissionPayload("queued", "", ""), `"status":"queued",`, ``, 1), "lifecycle_missing"},
		{"missing run identity", strings.Replace(workflowJobAdmissionPayload("queued", "", `,"delivery_id":"redelivery-1"`), `"run_id":123,`, `"run_id":0,`, 1), "run_identity_missing"},
		{"missing head sha", strings.Replace(workflowJobAdmissionPayload("queued", "", ""), `"head_sha":"`+testHeadSHA+`"`, `"head_sha":""`, 1), "run_identity_missing"},
		{"uppercase head sha", strings.Replace(workflowJobAdmissionPayload("queued", "", ""), testHeadSHA, strings.ToUpper(testHeadSHA), 1), "run_identity_missing"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			policy := admissionPolicyPath(t, "shadow", "jit_ephemeral")
			rec := &dispatchRecorder{status: http.StatusCreated, body: `{}`}
			server := newDispatchServer(t, rec)
			defer server.Close()
			payload := writeFile(t, "payload.json", tt.payload)
			code, out, _ := invoke(t, []string{"dispatch-admission", "--policy", policy, "--endpoint", server.URL, "--payload", payload}, nil)
			if code == 0 {
				t.Fatalf("expected failure, stdout=%q", out)
			}
			if len(rec.requests) != 0 {
				t.Fatal("invalid input must not post admission")
			}
			var report bridgecontrol.AdmissionReport
			if err := json.Unmarshal([]byte(out), &report); err != nil {
				t.Fatal(err)
			}
			if report.Posted || report.AdmissionReason != tt.want {
				t.Fatalf("report=%+v want reason %q", report, tt.want)
			}
		})
	}
}

func TestDispatchAdmissionMappingAndShadowSafety(t *testing.T) {
	payloadJSON := workflowJobAdmissionPayload("queued", "", "")
	for _, tt := range []struct {
		name     string
		policy   string
		wantCode int
		reason   string
	}{
		{"mapping missing", canaryPolicyPath(t, "shadow", 100), 1, "admission_mapping_missing"},
		{"non ephemeral shadow", admissionPolicyPath(t, "shadow", "external-ci"), 1, "shadow_handoff_blocked"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			rec := &dispatchRecorder{status: http.StatusCreated, body: `{}`}
			server := newDispatchServer(t, rec)
			defer server.Close()
			payload := writeFile(t, "payload.json", payloadJSON)
			code, out, _ := invoke(t, []string{"dispatch-admission", "--policy", tt.policy, "--endpoint", server.URL, "--payload", payload}, nil)
			if code != tt.wantCode {
				t.Fatalf("code=%d want %d out=%q", code, tt.wantCode, out)
			}
			if len(rec.requests) != 0 {
				t.Fatal("unsafe/unmapped admission must not post")
			}
			var report bridgecontrol.AdmissionReport
			if err := json.Unmarshal([]byte(out), &report); err != nil {
				t.Fatal(err)
			}
			if report.AdmissionReason != tt.reason {
				t.Fatalf("reason=%q want %q report=%+v", report.AdmissionReason, tt.reason, report)
			}
		})
	}
}

func TestDispatchAdmissionControlPolicyMismatchBlocksPost(t *testing.T) {
	policy := admissionPolicyPath(t, "shadow", "jit_ephemeral")
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{"id":"job_01KE5Q8600YP1F1M7WM20HANKA"}`, controlMode: "live"}
	server := newDispatchServer(t, rec)
	defer server.Close()
	payload := writeFile(t, "payload.json", workflowJobAdmissionPayload("queued", "", ""))

	code, out, _ := invoke(t, []string{"dispatch-admission", "--policy", policy, "--endpoint", server.URL, "--payload", payload}, nil)
	if code == 0 {
		t.Fatalf("code=0 stdout=%q", out)
	}
	if len(rec.requests) != 0 {
		t.Fatalf("mismatched control policy received %d admission POSTs", len(rec.requests))
	}
	if rec.policyRequests != 1 {
		t.Fatalf("policy requests=%d, want exact preflight read", rec.policyRequests)
	}
	var report bridgecontrol.AdmissionReport
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatal(err)
	}
	if report.Posted || report.AdmissionReason != "control_policy_dispatch_mismatch" || report.ControlDispatchMode != "live" {
		t.Fatalf("report=%+v", report)
	}
}

func TestDispatchAdmissionCustomProxyWithoutCanonicalPathFailsClosed(t *testing.T) {
	policy := admissionPolicyPath(t, "shadow", "jit_ephemeral")
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{}`}
	server := newDispatchServer(t, rec)
	defer server.Close()
	payload := writeFile(t, "payload.json", workflowJobAdmissionPayload("queued", "", ""))

	code, out, _ := invoke(t, []string{"dispatch-admission", "--policy", policy, "--endpoint", server.URL + "/proxy/jobs", "--payload", payload}, nil)
	if code == 0 {
		t.Fatalf("code=0 stdout=%q", out)
	}
	if len(rec.requests) != 0 || rec.policyRequests != 0 {
		t.Fatalf("unverifiable proxy received traffic: posts=%+v policyReads=%d", rec.requests, rec.policyRequests)
	}
	var report bridgecontrol.AdmissionReport
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatal(err)
	}
	if report.AdmissionReason != "control_policy_endpoint_unverified" {
		t.Fatalf("report=%+v", report)
	}
}

func TestAdmissionEndpointRejectsConflictingExpectedDispatchMode(t *testing.T) {
	if _, err := bridgecontrol.AdmissionEndpointWithExpectedDispatchMode("http://control.example/v1/control/jobs?expected_dispatch_mode=live", bridgepolicy.ModeShadow); err == nil || !strings.Contains(err.Error(), "conflicts") {
		t.Fatalf("err=%v, want conflicting expected_dispatch_mode rejection", err)
	}
	got, err := bridgecontrol.AdmissionEndpointWithExpectedDispatchMode("http://control.example/v1/control/jobs?existing=1", bridgepolicy.ModeShadow)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(got, "expected_dispatch_mode=shadow") || !strings.Contains(got, "existing=1") {
		t.Fatalf("endpoint=%q", got)
	}
}

func TestPostControlJSONDoesNotFollowRedirectWithToken(t *testing.T) {
	token := "redirect-secret-token"
	t.Setenv(bridgecontrol.EnvAuthToken, token)
	var redirectedHits atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		redirectedHits.Add(1)
		if got := r.Header.Get("Authorization"); got != "" {
			t.Errorf("redirect target received Authorization header")
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
	}))
	defer server.Close()

	resp, err := bridgecontrol.PostControlJSON(context.Background(), "test-redirect", server.URL, map[string]string{"probe": "true"}, "idem-redirect", mustControlClient(t, time.Second), io.Discard)
	if err != nil {
		t.Fatalf("redirect response should surface as response, not transport error: %v", err)
	}
	if resp.Status != http.StatusTemporaryRedirect {
		t.Fatalf("status=%d, want unfollowed 307", resp.Status)
	}
	if redirectedHits.Load() != 0 {
		t.Fatalf("redirect target received %d requests", redirectedHits.Load())
	}
}

func TestAdmissionPolicyValidation(t *testing.T) {
	valid := admissionSelectors("jit_ephemeral")
	for _, tt := range []struct {
		name      string
		version   string
		selectors string
		want      string
	}{
		{"valid v2", "1.2", valid, ""},
		{"admission requires v2", "1.1", valid, "requires schema_version"},
		{"bad pool", "1.2", strings.Replace(valid, "polp_01KE5Q86002G7PT7N53C4F5A0S", "pool-ci-ephemeral-x64", 1), "pool_id"},
		{"missing tenant", "1.2", strings.Replace(valid, `"tenant_id":"chefgroep"`, `"tenant_id":""`, 1), "tenant_id"},
		{"bad handoff", "1.2", strings.Replace(valid, `"handoff_mode":"jit_ephemeral"`, `"handoff_mode":"bogus"`, 1), "handoff_mode"},
		{"zero units", "1.2", strings.Replace(valid, `"estimated_units":900`, `"estimated_units":0`, 1), "estimated_units"},
		{"cd needs impact", "1.2", admissionSelectors("cd"), "canonical impact evidence"},
		{"bad budget", "1.2", strings.Replace(valid, "bud_01KE5Q8600YP1F1M7WM20HANKA", "budget-ci", 1), "budget_id"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			path := writeFile(t, "policy.json", policyWithVersion(tt.version, "shadow", 100, tt.selectors))
			_, err := bridgepolicy.LoadCanaryPolicy(path)
			if tt.want == "" {
				if err != nil {
					t.Fatalf("valid policy rejected: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("err=%v want substring %q", err, tt.want)
			}
		})
	}
}

func TestWorkflowJobStableIdentityNormalization(t *testing.T) {
	var j bridgepolicy.WebhookJob
	payload := workflowJobAdmissionPayload("queued", "", `,"delivery_id":"redelivery-1"`)
	if err := json.Unmarshal([]byte(payload), &j); err != nil {
		t.Fatal(err)
	}
	if j.Action != "queued" || j.Status != "queued" || j.RunID != 123 || j.RunAttempt != 2 || j.WorkflowJobID != 456 {
		t.Fatalf("normalized identity=%+v", j)
	}
	j.DeliveryID = "first-delivery"
	first := bridgepolicy.RolloutIdentity(j)
	j.DeliveryID = "redelivered"
	if bridgepolicy.RolloutIdentity(j) != first {
		t.Fatalf("redelivery changed rollout identity: %q vs %q", first, bridgepolicy.RolloutIdentity(j))
	}
	if got := bridgecontrol.AdmissionIdempotencyKey(j); got != "github-workflow-job:org/repo:123:456:2" {
		t.Fatalf("idempotency key=%q", got)
	}
}

func TestDispatchRollbackToShadowWithinFailoverBudget(t *testing.T) {
	policyPath := filepath.Join(t.TempDir(), "canary.json")
	if err := os.WriteFile(policyPath, []byte(policyWith("live", 100, defaultSelectors())), 0o600); err != nil {
		t.Fatal(err)
	}
	rec := &dispatchRecorder{status: http.StatusOK, body: `{}`}
	server := newDispatchServer(t, rec)
	defer server.Close()
	args := []string{
		"dispatch-dryrun", "--policy", policyPath, "--endpoint", server.URL,
		"--repo", testRepo, "--labels", "ci", "--delivery-id", "rollback-delivery",
		"--head-sha", testHeadSHA, "--current-head-sha", testHeadSHA,
	}
	if code, out, _ := invoke(t, args, nil); code != 0 {
		t.Fatalf("initial live dry-run code=%d out=%q", code, out)
	}
	if len(rec.requests) != 1 {
		t.Fatalf("initial live dry-run requests=%d, want 1", len(rec.requests))
	}

	started := time.Now()
	if err := os.WriteFile(policyPath, []byte(policyWith("shadow", 100, defaultSelectors())), 0o600); err != nil {
		t.Fatal(err)
	}
	code, out, _ := invoke(t, args, nil)
	if code != 0 {
		t.Fatalf("shadow rollback dry-run code=%d out=%q", code, out)
	}
	rollbackDuration := time.Since(started)
	if rollbackDuration >= 15*time.Second {
		t.Fatalf("rollback took %s, outside the 15s failover budget", rollbackDuration)
	}
	if len(rec.requests) != 1 {
		t.Fatalf("rollback sent %d additional requests", len(rec.requests)-1)
	}
	var report bridgecontrol.DispatchReport
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatalf("rollback report not JSON: %v", err)
	}
	if report.Dispatched || report.DispatchReason != "shadow_mode" {
		t.Fatalf("rollback report = %+v", report)
	}
}
