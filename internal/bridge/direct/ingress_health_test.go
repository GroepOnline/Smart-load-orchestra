package direct

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestWebhookMuxHealthzAndReadyzHealthy(t *testing.T) {
	t.Parallel()
	control := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/readyz" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	}))
	defer control.Close()

	handler := &webhookIngressHandler{
		client:         testControlClient(t, 2*time.Second),
		policyPath:     admissionPolicyPath(t, "shadow", "jit_ephemeral"),
		secret:         []byte("super-secret-webhook-hmac-value"),
		target:         control.URL + "/v1/control/jobs",
		controlTimeout: 2 * time.Second,
		stderr:         io.Discard,
	}
	mux := newWebhookMux("/github/workflow_job", handler)

	liveCode, liveBody := serveIngress(mux, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if liveCode != http.StatusOK {
		t.Fatalf("GET /healthz status=%d body=%s, want 200", liveCode, liveBody)
	}
	var liveDoc map[string]any
	if err := json.Unmarshal([]byte(liveBody), &liveDoc); err != nil {
		t.Fatalf("decode /healthz JSON: %v", err)
	}
	if liveDoc["status"] != "ok" {
		t.Errorf("/healthz status=%v, want ok", liveDoc["status"])
	}

	readyCode, readyBody := serveIngress(mux, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if readyCode != http.StatusOK {
		t.Fatalf("GET /readyz status=%d body=%s, want 200", readyCode, readyBody)
	}
	var readyDoc struct {
		Status string            `json:"status"`
		Checks map[string]string `json:"checks"`
	}
	if err := json.Unmarshal([]byte(readyBody), &readyDoc); err != nil {
		t.Fatalf("decode /readyz JSON: %v", err)
	}
	if readyDoc.Status != "ok" || readyDoc.Checks["canary_policy"] != "ok" || readyDoc.Checks["control_plane"] != "ok" {
		t.Errorf("unexpected /readyz payload: %+v", readyDoc)
	}
	if strings.Contains(readyBody, "super-secret-webhook-hmac-value") {
		t.Errorf("/readyz leaked webhook secret: %s", readyBody)
	}
}

func TestWebhookMuxReadyzFailsClosedWithoutSecretLeakage(t *testing.T) {
	t.Parallel()
	const (
		webhookSecret = "whsec_do_not_leak_this_secret"
		upstreamCred  = "upstream-password-do-not-leak"
		upstreamBody  = "Bearer secret-upstream-token-12345"
	)

	t.Run("missing or invalid policy returns 503", func(t *testing.T) {
		t.Parallel()
		control := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		defer control.Close()

		badPolicy := filepath.Join(t.TempDir(), "broken.json")
		if err := os.WriteFile(badPolicy, []byte(`{"not":"a-policy"}`), 0o600); err != nil {
			t.Fatal(err)
		}
		handler := &webhookIngressHandler{
			client:         testControlClient(t, 2*time.Second),
			policyPath:     badPolicy,
			secret:         []byte(webhookSecret),
			target:         control.URL + "/v1/control/jobs",
			controlTimeout: 2 * time.Second,
			stderr:         io.Discard,
		}
		mux := newWebhookMux("/github/workflow_job", handler)

		code, body := serveIngress(mux, httptest.NewRequest(http.MethodGet, "/readyz", nil))
		if code != http.StatusServiceUnavailable {
			t.Fatalf("GET /readyz with invalid policy status=%d body=%s, want 503", code, body)
		}
		if strings.Contains(body, webhookSecret) {
			t.Errorf("/readyz leaked webhook secret: %s", body)
		}
		if !strings.Contains(body, `"canary_policy"`) {
			t.Errorf("/readyz missing canary_policy check detail: %s", body)
		}
	})

	t.Run("unhealthy control plane returns 503 without leaking upstream body or credentials", func(t *testing.T) {
		t.Parallel()
		control := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(upstreamBody))
		}))
		defer control.Close()

		targetWithCreds := strings.Replace(control.URL, "http://", "http://user:"+upstreamCred+"@", 1) + "/v1/control/jobs"
		handler := &webhookIngressHandler{
			client:         testControlClient(t, 2*time.Second),
			policy:         testIngressPolicy(t),
			secret:         []byte(webhookSecret),
			target:         targetWithCreds,
			controlTimeout: 2 * time.Second,
			stderr:         io.Discard,
		}
		mux := newWebhookMux("/github/workflow_job", handler)

		code, body := serveIngress(mux, httptest.NewRequest(http.MethodGet, "/readyz", nil))
		if code != http.StatusServiceUnavailable {
			t.Fatalf("GET /readyz with unhealthy control plane status=%d body=%s, want 503", code, body)
		}
		for _, forbidden := range []string{webhookSecret, upstreamCred, upstreamBody} {
			if strings.Contains(body, forbidden) {
				t.Errorf("/readyz leaked %q in body: %s", forbidden, body)
			}
		}
	})

	t.Run("unreachable control plane returns 503 while healthz stays 200", func(t *testing.T) {
		t.Parallel()
		control := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		closedURL := control.URL
		control.Close()

		handler := &webhookIngressHandler{
			client:         testControlClient(t, time.Second),
			policy:         testIngressPolicy(t),
			secret:         []byte(webhookSecret),
			target:         closedURL + "/v1/control/jobs",
			controlTimeout: time.Second,
			stderr:         io.Discard,
		}
		mux := newWebhookMux("/github/workflow_job", handler)

		liveCode, _ := serveIngress(mux, httptest.NewRequest(http.MethodGet, "/healthz", nil))
		if liveCode != http.StatusOK {
			t.Fatalf("GET /healthz should stay 200 when control plane is down, got %d", liveCode)
		}
		readyCode, readyBody := serveIngress(mux, httptest.NewRequest(http.MethodGet, "/readyz", nil))
		if readyCode != http.StatusServiceUnavailable {
			t.Fatalf("GET /readyz with unreachable control plane status=%d body=%s, want 503", readyCode, readyBody)
		}
		if strings.Contains(readyBody, webhookSecret) {
			t.Errorf("/readyz leaked webhook secret: %s", readyBody)
		}
	})
}

func TestValidIngressPathRejectsHealthRoutes(t *testing.T) {
	t.Parallel()
	for _, reserved := range []string{"/healthz", "/readyz"} {
		if validIngressPath(reserved) {
			t.Errorf("validIngressPath(%q) = true, want false", reserved)
		}
	}
}

func TestControlReadyzEndpointAndClientGuards(t *testing.T) {
	t.Parallel()
	if _, err := controlReadyzEndpoint(""); err == nil {
		t.Error("expected error for empty target")
	}
	if _, err := controlReadyzEndpoint("://bad"); err == nil {
		t.Error("expected error for malformed target")
	}
	got, err := controlReadyzEndpoint("https://user:pass@orchestra.example/prefix/v1/control/jobs?dry_run=false#frag")
	if err != nil || got != "https://orchestra.example/prefix/readyz" {
		t.Errorf("controlReadyzEndpoint(jobs)=%q err=%v", got, err)
	}
	gotCustom, err := controlReadyzEndpoint("http://127.0.0.1:8080/custom")
	if err != nil || gotCustom != "http://127.0.0.1:8080/readyz" {
		t.Errorf("controlReadyzEndpoint(custom)=%q err=%v", gotCustom, err)
	}

	hNoClient := &webhookIngressHandler{policy: testIngressPolicy(t), target: "http://127.0.0.1:8080/v1/control/jobs"}
	if err := hNoClient.checkControlPlaneReady(t.Context()); err == nil {
		t.Error("expected error when client is nil")
	}
	hNoTarget := &webhookIngressHandler{client: testControlClient(t, time.Second), policy: testIngressPolicy(t)}
	if err := hNoTarget.checkControlPlaneReady(t.Context()); err == nil {
		t.Error("expected error when target is empty")
	}
}
