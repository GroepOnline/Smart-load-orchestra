package sdk_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/pkg/sdk"
)

func TestSDKConstructorsAndRequests(t *testing.T) {
	const secret = "orchestra-test-bearer-token"
	var seenAuth, seenUA string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenAuth = r.Header.Get("Authorization")
		seenUA = r.Header.Get("User-Agent")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"items":[]}`))
	}))
	defer srv.Close()

	cfg := sdk.Config{
		ServerURL: srv.URL,
		Component: "cli",
		Version:   "1.0.0",
		TokenProvider: func(context.Context) (string, error) {
			return secret, nil
		},
	}

	ctrl, err := sdk.NewControlClient(cfg)
	if err != nil {
		t.Fatalf("NewControlClient: %v", err)
	}
	resp, err := ctrl.ListPool(context.Background(), nil)
	if err != nil {
		t.Fatalf("ListPool: %v", err)
	}
	_ = resp.Body.Close()
	if seenAuth != "Bearer "+secret {
		t.Fatalf("expected bearer header, got %q", seenAuth)
	}
	if !strings.HasPrefix(seenUA, "chefgroep-exec-cli/") {
		t.Fatalf("expected chefgroep-exec User-Agent, got %q", seenUA)
	}

	if _, err := sdk.NewNodeClient(cfg); err != nil {
		t.Fatalf("NewNodeClient: %v", err)
	}
	tel, err := sdk.NewTelemetryClient(cfg)
	if err != nil {
		t.Fatalf("NewTelemetryClient: %v", err)
	}
	tResp, err := tel.GetOverview(context.Background())
	if err != nil {
		t.Fatalf("GetOverview: %v", err)
	}
	_ = tResp.Body.Close()
}

func TestSDKRejectsEmptyServerURL(t *testing.T) {
	if _, err := sdk.NewControlClient(sdk.Config{}); err == nil {
		t.Fatal("expected error for empty ServerURL")
	}
	if _, err := sdk.NewNodeClient(sdk.Config{}); err == nil {
		t.Fatal("expected error for empty ServerURL")
	}
	if _, err := sdk.NewTelemetryClient(sdk.Config{}); err == nil {
		t.Fatal("expected error for empty ServerURL")
	}
}
