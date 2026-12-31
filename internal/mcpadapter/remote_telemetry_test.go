package mcpadapter

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
)

func TestNewRemoteTelemetryRequestFuncValidation(t *testing.T) {
	client := &http.Client{}
	ts := auth.NewStaticTokenSource("svc-tok")

	if _, err := NewRemoteTelemetryRequestFunc(RemoteTelemetryConfig{Endpoint: "", Client: client, TokenSource: ts}); err == nil {
		t.Fatal("expected error for empty endpoint")
	}
	if _, err := NewRemoteTelemetryRequestFunc(RemoteTelemetryConfig{Endpoint: "ftp://telemetry.local", Client: client, TokenSource: ts}); err == nil {
		t.Fatal("expected error for non-http scheme")
	}
	if _, err := NewRemoteTelemetryRequestFunc(RemoteTelemetryConfig{Endpoint: "https://user:pass@telemetry.local", Client: client, TokenSource: ts}); err == nil {
		t.Fatal("expected error for credentials in URL")
	}
	if _, err := NewRemoteTelemetryRequestFunc(RemoteTelemetryConfig{Endpoint: "https://telemetry.local", Client: nil, TokenSource: ts}); err == nil {
		t.Fatal("expected error for nil client")
	}
	if _, err := NewRemoteTelemetryRequestFunc(RemoteTelemetryConfig{Endpoint: "https://telemetry.local", Client: client, TokenSource: nil}); err == nil {
		t.Fatal("expected error for nil token source")
	}
}

func TestHTTPHandlerRemoteTelemetryForwardingWithoutDPoPReplay(t *testing.T) {
	var gotAuth string
	var gotDPoP string
	var gotPath string
	remoteTelemetry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotDPoP = r.Header.Get("DPoP")
		gotPath = r.URL.Path
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"jobs":{"total":7}}`))
	}))
	defer remoteTelemetry.Close()

	forwarder, err := NewRemoteTelemetryRequestFunc(RemoteTelemetryConfig{
		Endpoint:         remoteTelemetry.URL,
		Client:           remoteTelemetry.Client(),
		TokenSource:      auth.NewStaticTokenSource("service-telemetry-token"),
		MaxResponseBytes: 1024,
	})
	if err != nil {
		t.Fatalf("NewRemoteTelemetryRequestFunc: %v", err)
	}

	f := newHTTPHandlerTestFixture(t)
	h, ok := f.handler.(*HTTPHandler)
	if !ok {
		t.Fatalf("unexpected fixture handler type %T", f.handler)
	}
	h.telemetryRequestFn = forwarder

	rec := f.postDPoP(t, []byte(`{"jsonrpc":"2.0","id":21,"method":"tools/call","params":{"name":"get_telemetry_overview"}}`))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	if gotPath != "/v1/telemetry/overview" {
		t.Fatalf("remote path = %q, want /v1/telemetry/overview", gotPath)
	}
	if gotAuth != "Bearer service-telemetry-token" {
		t.Fatalf("remote Authorization = %q, want Bearer service-telemetry-token", gotAuth)
	}
	if gotDPoP != "" {
		t.Fatalf("client DPoP proof must not be forwarded to remote telemetry plane, got %q", gotDPoP)
	}
	var out map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}
	res := out["result"].(map[string]any)
	if isErr, _ := res["isError"].(bool); isErr {
		t.Fatalf("expected successful forwarded telemetry tool call, got error: %v", res)
	}
}

func TestRemoteTelemetryEnforcesMaxResponseBytes(t *testing.T) {
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(strings.Repeat("x", 256)))
	}))
	defer remote.Close()

	fn, err := NewRemoteTelemetryRequestFunc(RemoteTelemetryConfig{
		Endpoint:         remote.URL,
		Client:           remote.Client(),
		TokenSource:      auth.NewStaticTokenSource("svc-tok"),
		MaxResponseBytes: 64,
	})
	if err != nil {
		t.Fatalf("NewRemoteTelemetryRequestFunc: %v", err)
	}
	_, err = fn(context.Background(), APIRequest{
		Plane:  PlaneTelemetry,
		Method: http.MethodGet,
		Path:   "/v1/telemetry/overview",
		Headers: http.Header{
			"DPoP":          []string{"should-be-stripped"},
			"Authorization": []string{"DPoP should-be-stripped"},
		},
	})
	if !errors.Is(err, ErrResponseTooLarge) {
		t.Fatalf("err = %v, want ErrResponseTooLarge", err)
	}
}

func TestResolveRemoteTelemetryTimeoutOverflowBounds(t *testing.T) {
	if _, err := resolveRemoteTelemetryTimeout(maxRemoteTelemetryTimeoutMS + 1); err == nil {
		t.Fatal("expected error for overflowing config telemetry_plane_timeout_ms")
	}
	t.Setenv("CHEF_TELEMETRY_PLANE_TIMEOUT_MS", "9223372036854775807")
	if _, err := resolveRemoteTelemetryTimeout(0); err == nil {
		t.Fatal("expected error for overflowing CHEF_TELEMETRY_PLANE_TIMEOUT_MS")
	}
}
