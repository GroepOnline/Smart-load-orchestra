package auth

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

func generateTestRSAKeyPEM(t *testing.T) (*rsa.PrivateKey, string) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	pemBytes := pem.EncodeToMemory(&pem.Block{
		Type:  "RSA PRIVATE KEY",
		Bytes: x509.MarshalPKCS1PrivateKey(key),
	})
	return key, string(pemBytes)
}

func TestVaultBackendResolveKV2AndKV1(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Vault-Token") != "vault-root-secret" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		if !strings.HasPrefix(r.Header.Get("User-Agent"), "chefgroep-exec-server/") {
			t.Errorf("missing ChefGroep User-Agent: %q", r.Header.Get("User-Agent"))
		}
		switch r.URL.Path {
		case "/v1/secret/data/github-app":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"data": map[string]any{"app_id": "42", "installation_id": "99"},
				},
			})
		case "/v1/secret/scalar":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{"value": "scalar-secret"},
			})
		case "/v1/secret/missing":
			w.WriteHeader(http.StatusNotFound)
		default:
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer srv.Close()

	vb, err := NewVaultBackend(VaultBackendConfig{
		Address:          srv.URL,
		Token:            "vault-root-secret",
		Version:          "test",
		Timeout:          time.Second,
		MaxResponseBytes: 4096,
	})
	if err != nil {
		t.Fatalf("NewVaultBackend: %v", err)
	}
	if vb.Provider() != "vault" {
		t.Fatalf("provider=%q", vb.Provider())
	}
	raw, err := vb.Resolve(context.Background(), "secret/data/github-app")
	if err != nil {
		t.Fatalf("Resolve kv2: %v", err)
	}
	if !strings.Contains(string(raw), `"app_id":"42"`) {
		t.Fatalf("unexpected kv2 payload: %s", string(raw))
	}
	scalar, err := vb.Resolve(context.Background(), "/secret/scalar")
	if err != nil || string(scalar) != "scalar-secret" {
		t.Fatalf("Resolve scalar: %q err=%v", string(scalar), err)
	}
	if _, err := vb.Resolve(context.Background(), "secret/missing"); !errors.Is(err, ErrSecretNotFound) {
		t.Fatalf("missing secret err=%v, want ErrSecretNotFound", err)
	}
	if _, err := vb.Resolve(context.Background(), "../escape"); !errors.Is(err, ErrInvalidSecretRef) {
		t.Fatalf("traversal err=%v, want ErrInvalidSecretRef", err)
	}
}

func TestVaultBackendValidation(t *testing.T) {
	if _, err := NewVaultBackend(VaultBackendConfig{}); err == nil {
		t.Fatal("expected error for empty config")
	}
	if _, err := NewVaultBackend(VaultBackendConfig{Address: "https://vault.local", Token: "t", Timeout: time.Second, MaxResponseBytes: 10}); err == nil {
		t.Fatal("expected error for missing version")
	}
}

func TestGitHubAppBrokerIssueAndRevoke(t *testing.T) {
	key, keyPEM := generateTestRSAKeyPEM(t)
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	var mintCalls, revokeCalls atomic.Int32
	var gotRepo string

	githubSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.Header.Get("User-Agent"), "chefgroep-exec-server/") {
			t.Errorf("unexpected User-Agent: %q", r.Header.Get("User-Agent"))
		}
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/app/installations/777/access_tokens":
			mintCalls.Add(1)
			authz := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
			parsed, err := jwt.Parse(authz, func(_ *jwt.Token) (any, error) { return &key.PublicKey, nil }, jwt.WithTimeFunc(func() time.Time { return now }))
			if err != nil || !parsed.Valid {
				t.Errorf("invalid app JWT: %v", err)
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			var reqBody struct {
				Repositories []string          `json:"repositories"`
				Permissions  map[string]string `json:"permissions"`
			}
			if err := json.NewDecoder(r.Body).Decode(&reqBody); err != nil {
				t.Errorf("decode mint request: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if len(reqBody.Repositories) != 1 || reqBody.Permissions["contents"] != "read" {
				t.Errorf("unexpected mint scope: %+v", reqBody)
				w.WriteHeader(http.StatusUnprocessableEntity)
				return
			}
			gotRepo = reqBody.Repositories[0]
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"token":      "test_ephemeral_attempt_token",
				"expires_at": now.Add(time.Hour).Format(time.RFC3339),
			})
		case r.Method == http.MethodDelete && r.URL.Path == "/installation/token":
			if r.Header.Get("Authorization") != "Bearer test_ephemeral_attempt_token" {
				t.Errorf("unexpected revoke auth header: %q", r.Header.Get("Authorization"))
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			revokeCalls.Add(1)
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer githubSrv.Close()

	secretJSON, _ := json.Marshal(map[string]string{
		"app_id":          "12345",
		"installation_id": "777",
		"private_key_pem": keyPEM,
	})
	resolver, err := NewResolver(ResolverConfig{
		Custom: []Backend{BackendFunc{
			Name: "vault",
			Fn: func(_ context.Context, uri string) ([]byte, error) {
				if uri != "secret/data/gh" {
					return nil, ErrSecretNotFound
				}
				return secretJSON, nil
			},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	broker, err := NewGitHubAppBroker(GitHubAppBrokerConfig{
		Resolver:         resolver,
		APIBaseURL:       githubSrv.URL,
		Binding:          "attempt_git",
		Version:          "test",
		Timeout:          time.Second,
		MaxResponseBytes: 4096,
		Clock:            func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewGitHubAppBroker: %v", err)
	}

	// Denied binding must fail closed.
	_, err = broker.IssueAttemptToken(context.Background(), AttemptCredentialRequest{
		AttemptID:   "att_01",
		Repository:  "GroepOnline/private-repo",
		SecretRefID: "sec_01",
		SecretRef:   SecretRef{Provider: "vault", ExternalURI: "secret/data/gh", AllowedBindings: []string{"webhook"}},
		LeaseTTL:    2 * time.Minute,
	})
	if !errors.Is(err, ErrSecretBindingDenied) {
		t.Fatalf("denied binding err=%v, want ErrSecretBindingDenied", err)
	}

	// Authorized binding mints a single-repo, lease-bounded token.
	cred, err := broker.IssueAttemptToken(context.Background(), AttemptCredentialRequest{
		AttemptID:   "att_01",
		Repository:  "GroepOnline/private-repo",
		SecretRefID: "sec_01",
		SecretRef:   SecretRef{Provider: "vault", ExternalURI: "secret/data/gh", AllowedBindings: []string{"attempt_git"}},
		LeaseTTL:    2 * time.Minute,
	})
	if err != nil {
		t.Fatalf("IssueAttemptToken: %v", err)
	}
	if cred.Token != "test_ephemeral_attempt_token" || cred.SecretRef != "sec_01" {
		t.Fatalf("unexpected cred: %+v", cred)
	}
	if strings.Contains(cred.Token, "BEGIN RSA PRIVATE KEY") {
		t.Fatal("broker leaked raw private key")
	}
	if gotRepo != "private-repo" {
		t.Fatalf("repo=%q, want private-repo", gotRepo)
	}
	if !cred.ExpiresAt.Equal(now.Add(2 * time.Minute)) {
		t.Fatalf("expires_at=%v, want lease-bounded %v", cred.ExpiresAt, now.Add(2*time.Minute))
	}
	if mintCalls.Load() != 1 {
		t.Fatalf("mintCalls=%d, want 1", mintCalls.Load())
	}

	// Revoke revokes the minted token and is idempotent on repeat calls.
	if err := broker.RevokeAttemptToken(context.Background(), "att_01"); err != nil {
		t.Fatalf("RevokeAttemptToken: %v", err)
	}
	if err := broker.RevokeAttemptToken(context.Background(), "att_01"); err != nil {
		t.Fatalf("second RevokeAttemptToken: %v", err)
	}
	if revokeCalls.Load() != 1 {
		t.Fatalf("revokeCalls=%d, want 1", revokeCalls.Load())
	}
}
