package auth

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestNewVaultBackendFromEnv(t *testing.T) {
	// Unset CHEF_VAULT_ADDR returns (nil, nil) without requiring tokens.
	t.Setenv(EnvVaultAddr, "")
	t.Setenv(EnvVaultToken, "")
	t.Setenv(EnvVaultTokenFile, "")
	vb, err := NewVaultBackendFromEnv(time.Second, 4096, "server", "test")
	if err != nil || vb != nil {
		t.Fatalf("unset CHEF_VAULT_ADDR: got (%v, %v), want (nil, nil)", vb, err)
	}

	// Whitespace-only CHEF_VAULT_ADDR is treated as unset.
	t.Setenv(EnvVaultAddr, "   ")
	vb, err = NewVaultBackendFromEnv(time.Second, 4096, "server", "test")
	if err != nil || vb != nil {
		t.Fatalf("blank CHEF_VAULT_ADDR: got (%v, %v), want (nil, nil)", vb, err)
	}

	var gotToken string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotToken = r.Header.Get("X-Vault-Token")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{
				"data": map[string]any{"value": "vault-webhook-secret"},
			},
		})
	}))
	defer srv.Close()

	// CHEF_VAULT_ADDR set without token or token file fails fast.
	t.Setenv(EnvVaultAddr, srv.URL)
	if _, err := NewVaultBackendFromEnv(time.Second, 4096, "server", "test"); err == nil {
		t.Fatal("expected error when CHEF_VAULT_ADDR is set without token")
	}

	// Empty token file fails fast.
	emptyPath := filepath.Join(t.TempDir(), "empty-vault-token")
	if err := os.WriteFile(emptyPath, []byte("  \n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(EnvVaultTokenFile, emptyPath)
	if _, err := NewVaultBackendFromEnv(time.Second, 4096, "server", "test"); err == nil {
		t.Fatal("expected error for empty CHEF_VAULT_TOKEN_FILE")
	}

	// Missing token file fails fast.
	t.Setenv(EnvVaultTokenFile, filepath.Join(t.TempDir(), "missing-token"))
	if _, err := NewVaultBackendFromEnv(time.Second, 4096, "server", "test"); err == nil {
		t.Fatal("expected error for missing CHEF_VAULT_TOKEN_FILE")
	}

	// Valid CHEF_VAULT_TOKEN_FILE resolves secrets with trimmed token.
	tokenPath := filepath.Join(t.TempDir(), "vault-token")
	if err := os.WriteFile(tokenPath, []byte("vault-file-tok\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(EnvVaultTokenFile, tokenPath)
	vb, err = NewVaultBackendFromEnv(time.Second, 4096, "server", "test")
	if err != nil || vb == nil {
		t.Fatalf("token file NewVaultBackendFromEnv: got (%v, %v)", vb, err)
	}
	raw, err := vb.Resolve(context.Background(), "secret/data/webhook")
	if err != nil || string(raw) != "vault-webhook-secret" {
		t.Fatalf("Resolve with token file: got (%q, %v)", string(raw), err)
	}
	if gotToken != "vault-file-tok" {
		t.Fatalf("X-Vault-Token = %q, want vault-file-tok", gotToken)
	}
	if closer, ok := vb.(io.Closer); !ok || closer.Close() != nil {
		t.Fatalf("expected Vault backend to close cleanly")
	}

	// Inline CHEF_VAULT_TOKEN takes precedence over CHEF_VAULT_TOKEN_FILE.
	t.Setenv(EnvVaultToken, "vault-inline-tok")
	vb, err = NewVaultBackendFromEnv(time.Second, 4096, "server", "test")
	if err != nil || vb == nil {
		t.Fatalf("inline token NewVaultBackendFromEnv: got (%v, %v)", vb, err)
	}
	raw, err = vb.Resolve(context.Background(), "secret/data/webhook")
	if err != nil || string(raw) != "vault-webhook-secret" {
		t.Fatalf("Resolve with inline token: got (%q, %v)", string(raw), err)
	}
	if gotToken != "vault-inline-tok" {
		t.Fatalf("X-Vault-Token = %q, want vault-inline-tok", gotToken)
	}
	if closer, ok := vb.(io.Closer); !ok || closer.Close() != nil {
		t.Fatal("expected inline-token Vault backend to close cleanly")
	}

	// Invalid CHEF_VAULT_ADDR URL fails validation.
	t.Setenv(EnvVaultAddr, "ftp://vault.invalid")
	if _, err := NewVaultBackendFromEnv(time.Second, 4096, "server", "test"); err == nil || !strings.Contains(err.Error(), "vault address") {
		t.Fatalf("invalid address err = %v, want vault address error", err)
	}
}

func TestVaultURIRejectsAmbiguousSegments(t *testing.T) {
	for _, path := range []string{"secret/%2e%2e/key", "secret/%2F/key", "secret/./key", "secret/%00", "secret/%zz"} {
		if _, err := validateVaultURI(path); !errors.Is(err, ErrInvalidSecretRef) {
			t.Errorf("validateVaultURI(%q) = %v, want invalid secret ref", path, err)
		}
	}
}

func TestVaultRejectsAmbiguousBaseURL(t *testing.T) {
	t.Setenv(EnvVaultToken, "test")
	for _, addr := range []string{"https://user@vault.test", "https://vault.test?query", "https://vault.test#fragment"} {
		t.Setenv(EnvVaultAddr, addr)
		if _, err := NewVaultBackendFromEnv(time.Second, 4096, "server", "test"); !errors.Is(err, ErrInvalidSecretRef) {
			t.Errorf("Vault address %q accepted, error = %v", addr, err)
		}
	}
}
