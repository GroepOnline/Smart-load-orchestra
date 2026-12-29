package direct

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	bridgecontrol "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/control"
	bridgepolicy "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/policy"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	githubbridge "github.com/GroepOnline/Smart-load-orchestra/internal/github"
)

const testWebhookSecret = "ingress-test-secret"

func signedWebhookRequest(t *testing.T, method, target, payload, event, deliveryID string) *http.Request {
	t.Helper()
	req := httptest.NewRequest(method, target, strings.NewReader(payload))
	mac := hmac.New(sha256.New, []byte(testWebhookSecret))
	_, _ = mac.Write([]byte(payload))
	req.Header.Set(githubbridge.HeaderSignature256, "sha256="+hex.EncodeToString(mac.Sum(nil)))
	if event != "" {
		req.Header.Set(githubbridge.HeaderEvent, event)
	}
	if deliveryID != "" {
		req.Header.Set(githubbridge.HeaderDeliveryID, deliveryID)
	}
	return req
}

func testIngressPolicy(t *testing.T) *bridgepolicy.CanaryPolicy {
	t.Helper()
	policy, err := bridgepolicy.LoadCanaryPolicy(admissionPolicyPath(t, "shadow", "jit_ephemeral"))
	if err != nil {
		t.Fatal(err)
	}
	return policy
}

func serveIngress(h http.Handler, req *http.Request) (int, string) {
	recorder := httptest.NewRecorder()
	h.ServeHTTP(recorder, req)
	return recorder.Code, recorder.Body.String()
}

func decodeIngressResponse(t *testing.T, body string) webhookIngressResponse {
	t.Helper()
	var response webhookIngressResponse
	if err := json.Unmarshal([]byte(body), &response); err != nil {
		t.Fatalf("ingress response is not JSON: %v\n%s", err, body)
	}
	return response
}

func TestWebhookIngressQueuedAdmissionPostsCanonicalJob(t *testing.T) {
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{"id":"job_01KE5Q8600YP1F1M7WM20HANKA"}`}
	control := newDispatchServer(t, rec)
	defer control.Close()
	handler := &webhookIngressHandler{
		client:         testControlClient(t, 5*time.Second),
		policy:         testIngressPolicy(t),
		secret:         []byte(testWebhookSecret),
		target:         control.URL + "/v1/control/jobs",
		controlTimeout: time.Second,
		stderr:         io.Discard,
	}
	payload := workflowJobAdmissionPayload("queued", "", "")

	for _, deliveryID := range []string{"66121145-5c21-ad1b-b57e-fb5d82bed1c7", "4bb72b93-5191-b810-93db-af3f6847bcdb"} {
		req := signedWebhookRequest(t, http.MethodPost, "/github/workflow_job", payload, githubbridge.EventWorkflowJob, deliveryID)
		status, body := serveIngress(handler, req)
		if status != http.StatusOK {
			t.Fatalf("status=%d body=%q", status, body)
		}
		response := decodeIngressResponse(t, body)
		wantKey := "github-workflow-job:org/repo:123:456:2"
		if response.Result != "admitted" || response.JobID != "job_01KE5Q8600YP1F1M7WM20HANKA" || response.IdempotencyKey != wantKey || response.AdmissionReason != "admission_posted" {
			t.Fatalf("response=%+v", response)
		}
		if strings.Contains(body, "response_body") {
			t.Fatalf("ingress leaked upstream body field: %s", body)
		}
	}
	if len(rec.requests) != 2 {
		t.Fatalf("upstream requests=%d, want 2 idempotent retries", len(rec.requests))
	}
	firstKey := rec.requests[0].Header.Get("Idempotency-Key")
	for i, req := range rec.requests {
		if req.Path != "/v1/control/jobs" || req.Method != http.MethodPost {
			t.Fatalf("request[%d]=%s %s", i, req.Method, req.Path)
		}
		if got := req.Header.Get("Idempotency-Key"); got != firstKey {
			t.Fatalf("redelivery key[%d]=%q want stable %q", i, got, firstKey)
		}
	}
	var body bridgecontrol.ControlJobBody
	if err := json.Unmarshal(rec.requests[0].Body, &body); err != nil {
		t.Fatal(err)
	}
	if body.HandoffMode != "jit_ephemeral" || body.EstimatedUnits != 900 || body.IdempotencyKey != firstKey {
		t.Fatalf("canonical body=%+v", body)
	}
}

func TestWebhookIngressControlPolicyMismatchBlocksPost(t *testing.T) {
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{"id":"job_01KE5Q8600YP1F1M7WM20HANKA"}`, controlMode: "live"}
	control := newDispatchServer(t, rec)
	defer control.Close()
	handler := &webhookIngressHandler{
		client:         testControlClient(t, 5*time.Second),
		policy:         testIngressPolicy(t),
		secret:         []byte(testWebhookSecret),
		target:         control.URL + "/v1/control/jobs",
		controlTimeout: time.Second,
		stderr:         io.Discard,
	}
	payload := workflowJobAdmissionPayload("queued", "", "")
	req := signedWebhookRequest(t, http.MethodPost, "/github/workflow_job", payload, githubbridge.EventWorkflowJob, "bfe867b9-6018-8abd-83f2-29bba140ece7")
	status, body := serveIngress(handler, req)
	if status != http.StatusInternalServerError {
		t.Fatalf("status=%d body=%q, want deployment mismatch as 500", status, body)
	}
	response := decodeIngressResponse(t, body)
	if response.AdmissionReason != "control_policy_dispatch_mismatch" {
		t.Fatalf("response=%+v", response)
	}
	if len(rec.requests) != 0 || rec.policyRequests != 1 {
		t.Fatalf("posts=%d policyReads=%d, want no POST and one preflight", len(rec.requests), rec.policyRequests)
	}
}

func TestWebhookIngressPropagatesRequestContextToAdmissionPost(t *testing.T) {
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{"id":"job_01KE5Q8600YP1F1M7WM20HANKA"}`}
	control := newDispatchServer(t, rec)
	defer control.Close()
	handler := &webhookIngressHandler{
		client:         testControlClient(t, 5*time.Second),
		policy:         testIngressPolicy(t),
		secret:         []byte(testWebhookSecret),
		target:         control.URL + "/v1/control/jobs",
		controlTimeout: 5 * time.Second,
		stderr:         io.Discard,
	}
	payload := workflowJobAdmissionPayload("queued", "", "")
	req := signedWebhookRequest(t, http.MethodPost, "/github/workflow_job", payload, githubbridge.EventWorkflowJob, "0692fe63-8654-911b-8912-2e8a7004c836")
	ctx, cancel := context.WithCancel(req.Context())
	cancel()
	req = req.WithContext(ctx)

	status, body := serveIngress(handler, req)
	if status != http.StatusBadGateway {
		t.Fatalf("status=%d body=%q, want cancelled upstream admission as 502", status, body)
	}
	if len(rec.requests) != 0 {
		t.Fatalf("cancelled request reached upstream %d times", len(rec.requests))
	}
}

func TestWebhookIngressAuthenticationAndTransportHeadersFailClosed(t *testing.T) {
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{}`}
	control := newDispatchServer(t, rec)
	defer control.Close()
	handler := &webhookIngressHandler{
		client:         testControlClient(t, 5*time.Second),
		policy:         testIngressPolicy(t),
		secret:         []byte(testWebhookSecret),
		target:         control.URL + "/v1/control/jobs",
		controlTimeout: time.Second,
		stderr:         io.Discard,
	}
	payload := workflowJobAdmissionPayload("queued", "", "")

	for _, tt := range []struct {
		name       string
		mutate     func(*http.Request)
		wantStatus int
		wantError  string
	}{
		{"missing signature", func(r *http.Request) { r.Header.Del(githubbridge.HeaderSignature256) }, http.StatusUnauthorized, "webhook_verification_failed"},
		{"malformed signature", func(r *http.Request) { r.Header.Set(githubbridge.HeaderSignature256, "sha256=ABC") }, http.StatusUnauthorized, "webhook_verification_failed"},
		{"wrong signature", func(r *http.Request) {
			r.Header.Set(githubbridge.HeaderSignature256, "sha256="+strings.Repeat("0", 64))
		}, http.StatusUnauthorized, "webhook_verification_failed"},
		{"missing delivery", func(r *http.Request) { r.Header.Del(githubbridge.HeaderDeliveryID) }, http.StatusBadRequest, "delivery_id_missing"},
		{"non UUID delivery", func(r *http.Request) { r.Header.Set(githubbridge.HeaderDeliveryID, "delivery-1") }, http.StatusBadRequest, "delivery_id_invalid"},
		{"uppercase UUID delivery", func(r *http.Request) {
			r.Header.Set(githubbridge.HeaderDeliveryID, "01234567-89AB-4DEF-8123-456789ABCDEF")
		}, http.StatusBadRequest, "delivery_id_invalid"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			req := signedWebhookRequest(t, http.MethodPost, "/github/workflow_job", payload, githubbridge.EventWorkflowJob, "0b220df1-9691-1513-9ffe-bb337981298d")
			tt.mutate(req)
			status, body := serveIngress(handler, req)
			if status != tt.wantStatus {
				t.Fatalf("status=%d want %d body=%q", status, tt.wantStatus, body)
			}
			response := decodeIngressResponse(t, body)
			if response.Result != "error" || response.Error != tt.wantError {
				t.Fatalf("response=%+v", response)
			}
		})
	}
	if len(rec.requests) != 0 {
		t.Fatalf("unauthenticated/invalid input reached control plane: %+v", rec.requests)
	}
}

func TestWebhookIngressSkipsNonWorkflowAndNonQueuedWithoutPost(t *testing.T) {
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{}`}
	control := newDispatchServer(t, rec)
	defer control.Close()
	handler := &webhookIngressHandler{
		client:         testControlClient(t, 5*time.Second),
		policy:         testIngressPolicy(t),
		secret:         []byte(testWebhookSecret),
		target:         control.URL + "/v1/control/jobs",
		controlTimeout: time.Second,
		stderr:         io.Discard,
	}

	for _, tt := range []struct {
		name    string
		payload string
		event   string
		reason  string
	}{
		{"ping ignored", `{}`, "ping", "event_ignored"},
		{"completed skipped", workflowJobAdmissionPayload("completed", "", ""), githubbridge.EventWorkflowJob, "lifecycle_not_queued"},
		{"in progress skipped", workflowJobAdmissionPayload("in_progress", "", ""), githubbridge.EventWorkflowJob, "lifecycle_not_queued"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			req := signedWebhookRequest(t, http.MethodPost, "/github/workflow_job", tt.payload, tt.event, "01234567-89ab-4def-8123-456789abcdef")
			status, body := serveIngress(handler, req)
			if status != http.StatusAccepted {
				t.Fatalf("status=%d body=%q", status, body)
			}
			response := decodeIngressResponse(t, body)
			if response.Result != "skipped" || response.AdmissionReason != tt.reason {
				t.Fatalf("response=%+v want reason %q", response, tt.reason)
			}
		})
	}
	if len(rec.requests) != 0 {
		t.Fatal("skipped lifecycle must not post canonical admission")
	}
}

func TestWebhookIngressFailClosedInputAndConfig(t *testing.T) {
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{}`}
	control := newDispatchServer(t, rec)
	defer control.Close()
	handler := &webhookIngressHandler{
		client:         testControlClient(t, 5*time.Second),
		policy:         testIngressPolicy(t),
		secret:         []byte(testWebhookSecret),
		target:         control.URL + "/v1/control/jobs",
		controlTimeout: time.Second,
		stderr:         io.Discard,
	}
	missingAction := strings.Replace(workflowJobAdmissionPayload("queued", "", ""), `"action":"queued",`, ``, 1)
	missingIdentity := strings.Replace(workflowJobAdmissionPayload("queued", "", ""), `"run_id":123,`, `"run_id":0,`, 1)
	missingHeadSHA := strings.Replace(workflowJobAdmissionPayload("queued", "", ""), `"head_sha":"`+testHeadSHA+`"`, `"head_sha":""`, 1)
	for _, tt := range []struct {
		name       string
		payload    string
		wantStatus int
		wantCode   string
		wantReason string
	}{
		{"malformed json", `{`, http.StatusBadRequest, "payload_invalid", ""},
		{"missing repo", `{"action":"queued","workflow_job":{"id":456,"run_id":123,"run_attempt":2,"status":"queued","labels":["ci"]}}`, http.StatusBadRequest, "repo_missing", ""},
		{"conflicting identity", workflowJobAdmissionPayload("queued", "", `,"run_id":999`), http.StatusBadRequest, "payload_invalid", ""},
		{"missing action", missingAction, http.StatusBadRequest, "", "lifecycle_missing"},
		{"unsupported action", workflowJobAdmissionPayload("custom", "", ""), http.StatusBadRequest, "", "lifecycle_invalid"},
		{"missing run identity", missingIdentity, http.StatusBadRequest, "", "run_identity_missing"},
		{"missing head sha", missingHeadSHA, http.StatusBadRequest, "", "run_identity_missing"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			req := signedWebhookRequest(t, http.MethodPost, "/github/workflow_job", tt.payload, githubbridge.EventWorkflowJob, "01234567-89ab-4def-8123-456789abcdef")
			status, body := serveIngress(handler, req)
			if status != tt.wantStatus {
				t.Fatalf("status=%d want %d body=%q", status, tt.wantStatus, body)
			}
			response := decodeIngressResponse(t, body)
			if response.Error != tt.wantCode || response.AdmissionReason != tt.wantReason {
				t.Fatalf("response=%+v", response)
			}
		})
	}

	mappingless, err := bridgepolicy.LoadCanaryPolicy(canaryPolicyPath(t, "shadow", 100))
	if err != nil {
		t.Fatal(err)
	}
	handler.policy = mappingless
	req := signedWebhookRequest(t, http.MethodPost, "/github/workflow_job", workflowJobAdmissionPayload("queued", "", ""), githubbridge.EventWorkflowJob, "48d4086b-19c6-dc79-bfc9-f65f48b60487")
	status, body := serveIngress(handler, req)
	if status != http.StatusInternalServerError {
		t.Fatalf("status=%d body=%q", status, body)
	}
	if response := decodeIngressResponse(t, body); response.AdmissionReason != "admission_mapping_missing" {
		t.Fatalf("response=%+v", response)
	}
	if len(rec.requests) != 0 {
		t.Fatal("invalid input/config must not reach control plane")
	}
}

func TestWebhookIngressUpstreamFailureIsFailClosedAndBounded(t *testing.T) {
	for _, tt := range []struct {
		name       string
		upstream   int
		body       string
		wantReason string
	}{
		{"rejected", http.StatusUnprocessableEntity, `{"error":"internal-control-detail"}`, "admission_rejected"},
		{"malformed success", http.StatusCreated, `{}`, "admission_response_invalid"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			rec := &dispatchRecorder{status: tt.upstream, body: tt.body}
			control := newDispatchServer(t, rec)
			defer control.Close()
			handler := &webhookIngressHandler{
				client:         testControlClient(t, 5*time.Second),
				policy:         testIngressPolicy(t),
				secret:         []byte(testWebhookSecret),
				target:         control.URL + "/v1/control/jobs",
				controlTimeout: time.Second,
				stderr:         io.Discard,
			}
			payload := workflowJobAdmissionPayload("queued", "", "")
			req := signedWebhookRequest(t, http.MethodPost, "/github/workflow_job", payload, githubbridge.EventWorkflowJob, "061ca71a-434e-f48a-86c1-0ee46d43069e")
			status, body := serveIngress(handler, req)
			if status != http.StatusBadGateway {
				t.Fatalf("status=%d body=%q", status, body)
			}
			response := decodeIngressResponse(t, body)
			if response.Result != "error" || response.AdmissionReason != tt.wantReason {
				t.Fatalf("response=%+v", response)
			}
			if strings.Contains(body, "internal-control-detail") {
				t.Fatalf("ingress exposed upstream body: %s", body)
			}
			if len(rec.requests) != 1 {
				t.Fatalf("upstream requests=%d, want 1", len(rec.requests))
			}
		})
	}
}

func TestPostControlJSONHonorsContextCancellation(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusCreated)
	}))
	defer server.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := bridgecontrol.PostControlJSON(ctx, "test-admission", server.URL, map[string]string{"probe": "context"}, "idem-context", testControlClient(t, 5*time.Second), io.Discard)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err=%v, want context.Canceled", err)
	}
}

func TestWebhookIngressMethodNotAllowed(t *testing.T) {
	handler := &webhookIngressHandler{secret: []byte(testWebhookSecret)}
	req := signedWebhookRequest(t, http.MethodGet, "/github/workflow_job", `{}`, githubbridge.EventWorkflowJob, "2cbaf76b-2033-7931-5d88-2f8f5d68f131")
	status, body := serveIngress(handler, req)
	if status != http.StatusMethodNotAllowed {
		t.Fatalf("status=%d body=%q", status, body)
	}
}

func TestWebhookIngressReloadsPolicyPerRequest(t *testing.T) {
	policyPath := writeFile(t, "reload-policy.json", policyWithVersion("1.2", "shadow", 100, admissionSelectors("jit_ephemeral")))
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{"id":"job_01KE5Q8600YP1F1M7WM20HANKA"}`}
	control := newDispatchServer(t, rec)
	defer control.Close()
	handler := &webhookIngressHandler{
		client:         testControlClient(t, 5*time.Second),
		policyPath:     policyPath,
		secret:         []byte(testWebhookSecret),
		target:         control.URL + "/v1/control/jobs",
		controlTimeout: time.Second,
		stderr:         io.Discard,
	}
	payload := workflowJobAdmissionPayload("queued", "", "")
	req := signedWebhookRequest(t, http.MethodPost, "/github/workflow_job", payload, githubbridge.EventWorkflowJob, "9a6d0d6f-42a8-b917-39b8-c3c62ba26f31")
	status, _ := serveIngress(handler, req)
	if status != http.StatusOK {
		t.Fatalf("initial status=%d, want 200", status)
	}

	if err := os.WriteFile(policyPath, []byte(policyWith("shadow", 100, defaultSelectors())), 0o600); err != nil {
		t.Fatal(err)
	}
	req = signedWebhookRequest(t, http.MethodPost, "/github/workflow_job", payload, githubbridge.EventWorkflowJob, "76d2127a-38ba-7c87-04ab-7a8457dd586f")
	status, body := serveIngress(handler, req)
	if status != http.StatusInternalServerError {
		t.Fatalf("reloaded status=%d body=%q, want 500", status, body)
	}
	if response := decodeIngressResponse(t, body); response.AdmissionReason != "admission_mapping_missing" {
		t.Fatalf("response=%+v", response)
	}
	if len(rec.requests) != 1 {
		t.Fatalf("upstream requests=%d, want only the pre-reload admission", len(rec.requests))
	}
}

func TestWebhookMuxExactPathOnly(t *testing.T) {
	called := false
	handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		called = true
		w.WriteHeader(http.StatusNoContent)
	})
	mux := newWebhookMux("/github/workflow_job", handler)
	for _, tt := range []struct {
		path       string
		wantStatus int
		wantCalled bool
	}{
		{"/github/workflow_job", http.StatusNoContent, true},
		{"/github/workflow_job/extra", http.StatusNotFound, false},
		{"/github", http.StatusNotFound, false},
	} {
		t.Run(tt.path, func(t *testing.T) {
			called = false
			req := httptest.NewRequest(http.MethodPost, tt.path, nil)
			recorder := httptest.NewRecorder()
			mux.ServeHTTP(recorder, req)
			if recorder.Code != tt.wantStatus || called != tt.wantCalled {
				t.Fatalf("status=%d called=%v want %d/%v", recorder.Code, called, tt.wantStatus, tt.wantCalled)
			}
		})
	}
}

func serveWebhookOptionArgs(endpoint string) []string {
	return []string{
		"--listen", "127.0.0.1:0",
		"--path", "/github/workflow_job",
		"--policy", "canary.json",
		"--webhook-secret-file", "secret",
		"--endpoint", endpoint,
		"--read-timeout", "10s",
		"--write-timeout", "2s",
		"--idle-timeout", "30s",
		"--control-timeout", "5s",
		"--shutdown-timeout", "2s",
	}
}

func replaceServeWebhookArg(in []string, flag, value string) []string {
	out := append([]string(nil), in...)
	for i := 0; i < len(out)-1; i++ {
		if out[i] == flag {
			out[i+1] = value
			return out
		}
	}
	return out
}

func dropServeWebhookArgs(in []string, flags ...string) []string {
	drop := make(map[string]bool, len(flags))
	for _, flag := range flags {
		drop[flag] = true
	}
	out := make([]string, 0, len(in))
	for i := 0; i < len(in); i++ {
		if drop[in[i]] {
			i++
			continue
		}
		out = append(out, in[i])
	}
	return out
}

func TestParseServeWebhookOptions(t *testing.T) {
	control := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer control.Close()
	args := serveWebhookOptionArgs(control.URL)
	opts, code := parseServeWebhookOptions(args, io.Discard)
	if code != -1 {
		t.Fatalf("parse code=%d", code)
	}
	if opts.target != control.URL+"/v1/control/jobs" || opts.path != "/github/workflow_job" || opts.controlTimeout != 5*time.Second {
		t.Fatalf("opts=%+v", opts)
	}

	for _, tt := range []struct {
		name   string
		mutate func([]string) []string
	}{
		{"missing timeouts", func(in []string) []string {
			return dropServeWebhookArgs(in, "--read-timeout", "--write-timeout", "--idle-timeout")
		}},
		{"root path", func(in []string) []string { return replaceServeWebhookArg(in, "--path", "/") }},
		{"trailing slash path", func(in []string) []string { return replaceServeWebhookArg(in, "--path", "/github/") }},
		{"unclean path", func(in []string) []string { return replaceServeWebhookArg(in, "--path", "/github//workflow_job") }},
		{"whitespace path", func(in []string) []string { return replaceServeWebhookArg(in, "--path", "/github/workflow job") }},
		{"wildcard path", func(in []string) []string { return replaceServeWebhookArg(in, "--path", "/github/{event}") }},
		{"dry run endpoint", func(in []string) []string {
			return replaceServeWebhookArg(in, "--endpoint", control.URL+"/v1/control/jobs?dry_run=true")
		}},
		{"overflowing write deadline", func(in []string) []string {
			return replaceServeWebhookArg(in, "--read-timeout", "2562047h47m16.854775807s")
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if _, code := parseServeWebhookOptions(tt.mutate(args), io.Discard); code == -1 {
				t.Fatal("invalid serve-webhook options accepted")
			}
		})
	}
}

func TestNewWebhookHTTPServerReservesReadAndControlTime(t *testing.T) {
	server := newWebhookHTTPServer(http.NewServeMux(), serveWebhookOptions{
		listen:         "127.0.0.1:0",
		readTimeout:    10 * time.Second,
		writeTimeout:   2 * time.Second,
		idleTimeout:    30 * time.Second,
		controlTimeout: 5 * time.Second,
	})
	if server.ReadTimeout != 10*time.Second || server.ReadHeaderTimeout != 10*time.Second {
		t.Fatalf("read timeouts=%s/%s", server.ReadTimeout, server.ReadHeaderTimeout)
	}
	if server.WriteTimeout != 17*time.Second {
		t.Fatalf("write timeout=%s, want read+control+write budget 17s", server.WriteTimeout)
	}
	if server.IdleTimeout != 30*time.Second {
		t.Fatalf("idle timeout=%s", server.IdleTimeout)
	}
}

func TestReadWebhookSecretFile(t *testing.T) {
	path := writeFile(t, "secret", "secret with spaces\r\n")
	secret, err := bridgecontrol.ReadSecretFile(path)
	if err != nil || string(secret) != "secret with spaces" {
		t.Fatalf("secret=%q err=%v", secret, err)
	}
	empty := writeFile(t, "empty-secret", "\n")
	if _, err := bridgecontrol.ReadSecretFile(empty); err == nil {
		t.Fatal("empty secret accepted")
	}
}

func TestRunWebhookHTTPServerServeFailure(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	server := &http.Server{}
	var stderr bytes.Buffer
	if code := runWebhookHTTPServer(server, listener, time.Second, &stderr); code == 0 {
		t.Fatal("closed listener unexpectedly succeeded")
	}
}

func testControlClient(t *testing.T, timeout time.Duration) *http.Client {
	t.Helper()
	client, err := bridgecontrol.NewControlClient(timeout)
	if err != nil {
		t.Fatal(err)
	}
	return client
}

type failingIngressResponse struct{ *httptest.ResponseRecorder }

func (f failingIngressResponse) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

func TestIngressResponseWriteErrorLogged(t *testing.T) {
	var stderr bytes.Buffer
	h := webhookIngressHandler{stderr: &stderr}
	h.writeIngressJSON(failingIngressResponse{httptest.NewRecorder()}, http.StatusAccepted, webhookIngressResponse{})
	if !strings.Contains(stderr.String(), io.ErrClosedPipe.Error()) {
		t.Fatalf("missing write diagnostic: %q", stderr.String())
	}
}

func TestIngressInvalidControlPolicyStatus(t *testing.T) {
	for reason, want := range map[string]int{"control_policy_invalid": http.StatusInternalServerError, "control_policy_unverified": http.StatusBadGateway} {
		if got := admissionIngressStatus(bridgecontrol.AdmissionReport{AdmissionReason: reason}, 1); got != want {
			t.Errorf("%s: got %d, want %d", reason, got, want)
		}
	}
}

func TestControlConnectionReusedAcrossGetAndPost(t *testing.T) {
	peers := make(chan string, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		peers <- r.RemoteAddr
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	client := testControlClient(t, time.Second)
	if _, err := bridgecontrol.GetControlJSON(context.Background(), "test", server.URL, client, io.Discard); err != nil {
		t.Fatal(err)
	}
	if _, err := bridgecontrol.PostControlJSON(context.Background(), "test", server.URL, struct{}{}, "test", client, io.Discard); err != nil {
		t.Fatal(err)
	}
	if first, second := <-peers, <-peers; first != second {
		t.Fatalf("GET and POST used different connections: %s %s", first, second)
	}
}

func TestCmdServeWebhookValidationErrors(t *testing.T) {
	policyPath := canaryPolicyPath(t, "shadow", 100)
	secretPath := writeFile(t, "webhook.secret", "super-secret\n")
	baseArgs := func(extra ...string) []string {
		args := []string{
			"--listen", "127.0.0.1:0",
			"--path", "/webhook",
			"--read-timeout", "2s",
			"--write-timeout", "2s",
			"--idle-timeout", "5s",
			"--control-timeout", "2s",
			"--shutdown-timeout", "1s",
			"--endpoint", "http://127.0.0.1:18080/v1/control/jobs",
		}
		return append(args, extra...)
	}
	for _, tc := range []struct {
		name     string
		args     []string
		wantCode int
	}{
		{"help", []string{"-h"}, 0},
		{"missing policy", baseArgs("--policy", filepath.Join(t.TempDir(), "missing.json"), "--webhook-secret-file", secretPath), 1},
		{"missing secret", baseArgs("--policy", policyPath, "--webhook-secret-file", filepath.Join(t.TempDir(), "missing.secret")), 1},
		{
			"direct trigger missing inventory",
			baseArgs(
				"--policy", policyPath,
				"--webhook-secret-file", secretPath,
				"--direct-trigger",
				"--github-api-url", "https://api.github.com",
				"--github-token-file", secretPath,
				"--route-inventory", filepath.Join(t.TempDir(), "missing-inventory.json"),
				"--classifier-command", "/bin/true",
			),
			1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out, errb bytes.Buffer
			if code := CmdServeWebhook(tc.args, &out, &errb); code != tc.wantCode {
				t.Fatalf("code=%d want=%d stderr=%q", code, tc.wantCode, errb.String())
			}
		})
	}
}
