package cluster

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/mcpadapter"
)

func TestDoctorCommandPassAndFail(t *testing.T) {
	isolateClusterEnv(t)

	ctrlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case mcpadapter.ProtectedResourceMetadataPath:
			_, _ = w.Write([]byte(`{"resource":"https://orchestra.test.internal","authorization_servers":["https://auth.test.internal"]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(ctrlSrv.Close)

	if _, err := SaveLoginContext("test", ContextProfile{
		ControlEndpoint:   ctrlSrv.URL,
		TelemetryEndpoint: "https://tel.test.internal",
		Issuer:            "https://auth.test.internal",
	}); err != nil {
		t.Fatal(err)
	}

	deps := DoctorDeps{
		Version:          "1.0.0",
		ControlEnvName:   "CHEF_CONTROL_ENDPOINT",
		TelemetryEnvName: "CHEF_TELEMETRY_ENDPOINT",
		CheckAuth: func(_ context.Context, issuer, _, _ string, _ bool) AuthStatusSummary {
			return AuthStatusSummary{
				Source:        "cached_session",
				Authenticated: true,
				Backend:       "file",
				Issuer:        issuer,
				TokenType:     "DPoP",
				DPoPEnabled:   true,
			}
		},
		NewRequestFunc: func(_ context.Context, _, _ string) (mcpadapter.RequestFunc, error) {
			return func(_ context.Context, req mcpadapter.APIRequest) (mcpadapter.APIResponse, error) {
				if req.Path == "/v1/control/whoami" {
					return mcpadapter.APIResponse{StatusCode: http.StatusOK, Body: []byte(`{"subject":"op-1","scopes":["control:read"]}`)}, nil
				}
				return mcpadapter.APIResponse{StatusCode: http.StatusOK, Body: []byte(`{"queued_jobs":0}`)}, nil
			}, nil
		},
		Redact: func(s string) string {
			return strings.ReplaceAll(s, "SECRET-TOK", "[REDACTED]")
		},
	}

	// JSON pass.
	var stdout, stderr bytes.Buffer
	err := DoctorCommand(deps)(context.Background(), []string{"--json"}, strings.NewReader(""), &stdout, &stderr)
	if err != nil {
		t.Fatalf("doctor --json failed: %v (out=%s, err=%s)", err, stdout.String(), stderr.String())
	}
	var rep CLIDoctorReport
	if err := json.Unmarshal(stdout.Bytes(), &rep); err != nil {
		t.Fatalf("doctor json invalid: %v", err)
	}
	if !rep.OK || rep.Context != "test" || len(rep.Checks) != 5 {
		t.Fatalf("unexpected doctor report: %+v", rep)
	}

	// Text pass.
	stdout.Reset()
	if err := DoctorCommand(deps)(context.Background(), nil, strings.NewReader(""), &stdout, &stderr); err != nil {
		t.Fatalf("doctor text failed: %v", err)
	}
	if !strings.Contains(stdout.String(), "[PASS] oauth_discovery") || !strings.Contains(stdout.String(), "[PASS] control_whoami") {
		t.Fatalf("unexpected text output:\n%s", stdout.String())
	}

	// Failure + secret redaction check.
	deps.CheckAuth = func(_ context.Context, issuer, _, _ string, _ bool) AuthStatusSummary {
		return AuthStatusSummary{
			Source:        "unauthenticated",
			Authenticated: false,
			Issuer:        issuer,
			Error:         "rejected SECRET-TOK",
			Hint:          "re-login without SECRET-TOK",
		}
	}
	stdout.Reset()
	err = DoctorCommand(deps)(context.Background(), []string{"--json"}, strings.NewReader(""), &stdout, &stderr)
	if !errors.Is(err, mcpadapter.ErrDoctorFailed) {
		t.Fatalf("expected ErrDoctorFailed, got %v", err)
	}
	if strings.Contains(stdout.String(), "SECRET-TOK") {
		t.Fatalf("doctor output leaked secret:\n%s", stdout.String())
	}
}

func TestDoctorMissingContextFailsClosed(t *testing.T) {
	isolateClusterEnv(t)
	var stdout, stderr bytes.Buffer
	err := DoctorCommand(DoctorDeps{
		ControlEnvName:   "CHEF_CONTROL_ENDPOINT",
		TelemetryEnvName: "CHEF_TELEMETRY_ENDPOINT",
	})(context.Background(), []string{"--context", "missing", "--json"}, strings.NewReader(""), &stdout, &stderr)
	if !errors.Is(err, mcpadapter.ErrDoctorFailed) {
		t.Fatalf("expected ErrDoctorFailed, got %v", err)
	}
	if !strings.Contains(stdout.String(), `"context_error"`) {
		t.Fatalf("expected context_error in report:\n%s", stdout.String())
	}

	// No context and no endpoint.
	stdout.Reset()
	err = DoctorCommand(DoctorDeps{
		ControlEnvName:   "CHEF_CONTROL_ENDPOINT",
		TelemetryEnvName: "CHEF_TELEMETRY_ENDPOINT",
	})(context.Background(), nil, strings.NewReader(""), &stdout, &stderr)
	if !errors.Is(err, mcpadapter.ErrDoctorFailed) || !strings.Contains(stdout.String(), "[FAIL] context") {
		t.Fatalf("expected failed text context check, got err=%v out=%s", err, stdout.String())
	}

	// Explicit --endpoint with failing discovery and failing NewRequestFunc.
	badSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(badSrv.Close)
	stdout.Reset()
	err = DoctorCommand(DoctorDeps{
		ControlEnvName:   "CHEF_CONTROL_ENDPOINT",
		TelemetryEnvName: "CHEF_TELEMETRY_ENDPOINT",
		NewRequestFunc: func(_ context.Context, _, _ string) (mcpadapter.RequestFunc, error) {
			return nil, errors.New("token source failed")
		},
	})(context.Background(), []string{"--endpoint", badSrv.URL}, strings.NewReader(""), &stdout, &stderr)
	if !errors.Is(err, mcpadapter.ErrDoctorFailed) {
		t.Fatalf("expected ErrDoctorFailed, got %v", err)
	}
	if !strings.Contains(stdout.String(), "[PASS] context") || !strings.Contains(stdout.String(), "[FAIL] oauth_discovery") {
		t.Fatalf("unexpected explicit endpoint doctor output:\n%s", stdout.String())
	}

	// Positional arg rejected and --help succeeds.
	if err := DoctorCommand(DoctorDeps{})(context.Background(), []string{"extra"}, strings.NewReader(""), &stdout, &stderr); err == nil {
		t.Fatal("expected error for doctor positional arg")
	}
	if err := DoctorCommand(DoctorDeps{})(context.Background(), []string{"--help"}, strings.NewReader(""), &stdout, &stderr); err != nil {
		t.Fatalf("doctor --help failed: %v", err)
	}
}
