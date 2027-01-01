package cluster

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/mcpadapter"
)

func TestDiscoverProtectedResourceMetadata(t *testing.T) {
	var seenUA string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenUA = r.Header.Get("User-Agent")
		if r.URL.Path != mcpadapter.ProtectedResourceMetadataPath {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"resource": "https://orchestra.staging.internal/",
			"authorization_servers": ["https://auth.staging.internal/"],
			"bearer_methods_supported": ["header"],
			"dpop_signing_alg_values_supported": ["ES256", "EdDSA"],
			"scopes_supported": ["control:read"]
		}`))
	}))
	t.Cleanup(srv.Close)

	res, err := DiscoverProtectedResourceMetadata(context.Background(), nil, srv.URL)
	if err != nil {
		t.Fatalf("DiscoverProtectedResourceMetadata failed: %v", err)
	}
	if !strings.HasPrefix(seenUA, "chefgroep-exec-cli/") {
		t.Fatalf("User-Agent = %q; want chefgroep-exec-cli/ prefix", seenUA)
	}
	if res.Issuer != "https://auth.staging.internal" {
		t.Fatalf("Issuer = %q", res.Issuer)
	}
	if res.Resource != "https://orchestra.staging.internal" {
		t.Fatalf("Resource = %q", res.Resource)
	}
}

func TestDiscoverProtectedResourceMetadataErrors(t *testing.T) {
	cases := []struct {
		name   string
		status int
		body   string
	}{
		{"http-404", http.StatusNotFound, `{}`},
		{"bad-json", http.StatusOK, `{bad`},
		{"missing-auth-servers", http.StatusOK, `{"resource":"https://orchestra.internal"}`},
		{"missing-resource", http.StatusOK, `{"authorization_servers":["https://auth.internal"]}`},
		{"creds-in-issuer", http.StatusOK, `{"resource":"https://orchestra.internal","authorization_servers":["https://u:p@auth.internal"]}`},
		{"bad-resource-scheme", http.StatusOK, `{"resource":"ftp://orchestra.internal","authorization_servers":["https://auth.internal"]}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			t.Cleanup(srv.Close)
			if _, err := DiscoverProtectedResourceMetadata(context.Background(), srv.Client(), srv.URL); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}

func TestPrepareLoginTargetPrecedence(t *testing.T) {
	isolateClusterEnv(t)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == mcpadapter.ProtectedResourceMetadataPath {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"resource":"https://discovered-res.internal","authorization_servers":["https://discovered-auth.internal"]}`))
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(srv.Close)

	// Discovered values win over defaults when flags/env are unset.
	target, err := PrepareLoginTarget(context.Background(), LoginTargetInput{
		Endpoint: srv.URL,
		Version:  "1.0.0",
	})
	if err != nil {
		t.Fatalf("PrepareLoginTarget: %v", err)
	}
	if target.Issuer != "https://discovered-auth.internal" || target.Resource != "https://discovered-res.internal" {
		t.Fatalf("unexpected discovered target: %+v", target)
	}

	// Explicit flags override discovered values.
	target, err = PrepareLoginTarget(context.Background(), LoginTargetInput{
		Endpoint:          srv.URL,
		TelemetryEndpoint: "https://tel.override.internal",
		ContextName:       "custom",
		Issuer:            "https://flag-auth.internal",
		Resource:          "https://flag-res.internal",
		ClientID:          "custom-client",
	})
	if err != nil {
		t.Fatalf("PrepareLoginTarget(override): %v", err)
	}
	if target.Issuer != "https://flag-auth.internal" || target.Resource != "https://flag-res.internal" || target.ClientID != "custom-client" {
		t.Fatalf("unexpected override target: %+v", target)
	}
}

func TestWriteLoginOutputRedactsSecrets(t *testing.T) {
	creds := &auth.SessionCredentials{
		Issuer:         "https://auth.staging.internal",
		ClientID:       "chef-cli",
		AccessToken:    "super-secret-access-token",
		RefreshToken:   "super-secret-refresh-token",
		TokenType:      "DPoP",
		DPoPPrivateKey: "-----BEGIN PRIVATE KEY-----\nSECRET\n-----END PRIVATE KEY-----",
		DPoPThumbprint: "thumb-123",
		DPoPKeySource:  auth.DPoPKeySourceSession,
		ExpiresAt:      time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC),
	}

	var jsonBuf bytes.Buffer
	if err := WriteLoginOutput(&jsonBuf, true, "file", "/tmp/creds.json", "staging", "https://orchestra.staging.internal", creds); err != nil {
		t.Fatalf("WriteLoginOutput(json): %v", err)
	}
	for _, secret := range []string{creds.AccessToken, creds.RefreshToken, "PRIVATE KEY"} {
		if strings.Contains(jsonBuf.String(), secret) {
			t.Fatalf("JSON login output leaked %q", secret)
		}
	}
	var decoded map[string]any
	if err := json.Unmarshal(jsonBuf.Bytes(), &decoded); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}
	if decoded["context"] != "staging" || decoded["control_endpoint"] != "https://orchestra.staging.internal" {
		t.Fatalf("unexpected JSON summary: %v", decoded)
	}

	var textBuf bytes.Buffer
	if err := WriteLoginOutput(&textBuf, false, "file", "", "staging", "https://orchestra.staging.internal", creds); err != nil {
		t.Fatalf("WriteLoginOutput(text): %v", err)
	}
	if !strings.Contains(textBuf.String(), "context staging") {
		t.Fatalf("text output missing context: %s", textBuf.String())
	}
}
