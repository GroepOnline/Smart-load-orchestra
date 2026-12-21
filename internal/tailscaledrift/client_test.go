package tailscaledrift

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestNewClientValidation(t *testing.T) {
	tests := []struct {
		name string
		cfg  ClientConfig
	}{
		{name: "empty origin", cfg: ClientConfig{Token: "tok"}},
		{name: "invalid scheme", cfg: ClientConfig{Origin: "ftp://auth.example.test", Token: "tok"}},
		{name: "embedded credentials", cfg: ClientConfig{Origin: "https://user:pass@auth.example.test", Token: "tok"}},
		{name: "missing token", cfg: ClientConfig{Origin: "https://auth.example.test"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := NewClient(tc.cfg); err == nil {
				t.Fatalf("NewClient(%+v) = nil error; want error", tc.cfg)
			}
		})
	}
}

func TestClientDevicesAndPolicy(t *testing.T) {
	const secretToken = "ts-read-secret-token-123"
	var gotUA, gotAuth, gotTarget string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotUA = r.Header.Get("User-Agent")
		gotAuth = r.Header.Get("Authorization")
		gotTarget = r.URL.Query().Get("target")
		switch r.URL.Path {
		case "/v1/tailscale/devices":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"devices":[{"id":"n1","hostname":"chefgroep-1","name":"chefgroep-1.tail86a8f2.ts.net","os":"linux","online":true,"updateAvailable":true,"keyExpiryDisabled":false,"tags":["tag:ci-worker"]}]}`))
		case "/v1/tailscale/policy":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"policy":"{\"grants\":[]}","etag":"\"v42\"","digest":"abc"}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	client, err := NewClient(ClientConfig{
		Origin:  srv.URL + "/",
		Token:   secretToken,
		Target:  "prod-eu",
		Version: "1.2.3",
		Timeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	devices, err := client.Devices(context.Background())
	if err != nil {
		t.Fatalf("Devices: %v", err)
	}
	if len(devices) != 1 || devices[0].EffectiveHostname() != "chefgroep-1" || !devices[0].IsOnline() {
		t.Fatalf("unexpected devices: %+v", devices)
	}
	if gotUA != "chefgroep-exec-cli/1.2.3" {
		t.Errorf("User-Agent = %q; want chefgroep-exec-cli/1.2.3", gotUA)
	}
	if gotAuth != "Bearer "+secretToken {
		t.Errorf("Authorization = %q; want Bearer token", gotAuth)
	}
	if gotTarget != "prod-eu" {
		t.Errorf("target query = %q; want prod-eu", gotTarget)
	}

	policy, err := client.Policy(context.Background())
	if err != nil {
		t.Fatalf("Policy: %v", err)
	}
	if policy.ETag != `"v42"` || policy.Policy != `{"grants":[]}` {
		t.Fatalf("unexpected policy: %+v", policy)
	}
}

func TestClientAPIErrorsAndRedaction(t *testing.T) {
	const secretToken = "super-secret-bearer-xyz"

	tests := []struct {
		name   string
		path   string
		status int
		body   string
	}{
		{name: "devices 403 redacts token", path: "/v1/tailscale/devices", status: http.StatusForbidden, body: "denied for " + secretToken},
		{name: "devices bad json", path: "/v1/tailscale/devices", status: http.StatusOK, body: "{bad"},
		{name: "devices missing array", path: "/v1/tailscale/devices", status: http.StatusOK, body: `{}`},
		{name: "policy 502", path: "/v1/tailscale/policy", status: http.StatusBadGateway, body: "upstream error"},
		{name: "policy bad json", path: "/v1/tailscale/policy", status: http.StatusOK, body: "{bad"},
		{name: "policy missing etag", path: "/v1/tailscale/policy", status: http.StatusOK, body: `{"policy":"{}"}`},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()

			client, err := NewClient(ClientConfig{Origin: srv.URL, Token: secretToken})
			if err != nil {
				t.Fatalf("NewClient: %v", err)
			}
			var callErr error
			if strings.HasSuffix(tc.path, "/devices") {
				_, callErr = client.Devices(context.Background())
			} else {
				_, callErr = client.Policy(context.Background())
			}
			if callErr == nil {
				t.Fatal("expected error; got nil")
			}
			if strings.Contains(callErr.Error(), secretToken) {
				t.Errorf("error leaked bearer token: %v", callErr)
			}
		})
	}
}

func TestDeviceHelpers(t *testing.T) {
	yes, no := true, false
	d := Device{
		ID:                 "123",
		NodeID:             "node-abc",
		Name:               "jan.tail86a8f2.ts.net",
		ConnectedToControl: &yes,
	}
	if d.EffectiveID() != "node-abc" {
		t.Errorf("EffectiveID = %q; want node-abc", d.EffectiveID())
	}
	if d.EffectiveHostname() != "jan" {
		t.Errorf("EffectiveHostname = %q; want jan", d.EffectiveHostname())
	}
	if !d.IsOnline() {
		t.Error("IsOnline = false; want true from connectedToControl")
	}
	d.Online = &no
	if d.IsOnline() {
		t.Error("IsOnline = true; want false when Online explicitly false")
	}
}
