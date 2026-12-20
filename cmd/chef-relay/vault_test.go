package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/relay"
)

func TestBuildWorkerVaultBackend(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	fc, err := relay.LoadFileConfig("../../configs/relay.json")
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := fc.RuntimeConfig("relay-vault-test")
	if err != nil {
		t.Fatal(err)
	}

	vaultRef := auth.SecretRef{
		Provider:        string(domain.SecretVault),
		ExternalURI:     "secret/data/webhooks/signing",
		AllowedBindings: []string{cfg.WebhookSecretBinding},
	}

	// Unset CHEF_VAULT_ADDR leaves Vault unconfigured; vault refs return ErrUnknownSecretProvider.
	t.Setenv("CHEF_VAULT_ADDR", "")
	t.Setenv("CHEF_VAULT_TOKEN", "")
	t.Setenv("CHEF_VAULT_TOKEN_FILE", "")
	t.Setenv("CHEF_SECRET_FILE_ROOT", "")
	_, res, err := buildWorker(cfg, noopSlotProvider{}, logger)
	if err != nil {
		t.Fatalf("buildWorker without Vault: %v", err)
	}
	if _, err := res.Resolve(context.Background(), vaultRef, cfg.WebhookSecretBinding); !errors.Is(err, auth.ErrUnknownSecretProvider) {
		_ = res.Close()
		t.Fatalf("unset Vault resolve err = %v, want ErrUnknownSecretProvider", err)
	}
	_ = res.Close()

	// CHEF_VAULT_ADDR without token fails fast.
	t.Setenv("CHEF_VAULT_ADDR", "http://127.0.0.1:8200")
	if _, _, err := buildWorker(cfg, noopSlotProvider{}, logger); err == nil {
		t.Fatal("expected error when CHEF_VAULT_ADDR is set without Vault token")
	}

	// Empty token file fails fast.
	emptyToken := filepath.Join(t.TempDir(), "empty-token")
	if err := os.WriteFile(emptyToken, []byte(" \n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CHEF_VAULT_TOKEN_FILE", emptyToken)
	if _, _, err := buildWorker(cfg, noopSlotProvider{}, logger); err == nil {
		t.Fatal("expected error when CHEF_VAULT_TOKEN_FILE is empty")
	}

	// Configured Vault server resolves webhook signing secrets through authResolver.
	vaultSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.UserAgent() != "chefgroep-exec-relay/"+version || r.Header.Get("X-Vault-Token") != "relay-vault-tok" || r.URL.Path != "/v1/secret/data/webhooks/signing" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{
				"data": map[string]any{"value": "whsec_vault_relay_signing_secret"},
			},
		})
	}))
	defer vaultSrv.Close()

	t.Setenv("CHEF_VAULT_ADDR", vaultSrv.URL)
	t.Setenv("CHEF_VAULT_TOKEN", "relay-vault-tok")
	t.Setenv("CHEF_VAULT_TOKEN_FILE", "")
	w, res, err := buildWorker(cfg, noopSlotProvider{}, logger)
	if err != nil {
		t.Fatalf("buildWorker with Vault: %v", err)
	}
	if w == nil || res == nil {
		t.Fatal("expected non-nil worker and resolver")
	}
	sec, err := res.Resolve(context.Background(), vaultRef, cfg.WebhookSecretBinding)
	if err != nil {
		_ = res.Close()
		t.Fatalf("resolve Vault secret in relay: %v", err)
	}
	if sec.Reveal() != "whsec_vault_relay_signing_secret" {
		_ = res.Close()
		t.Fatalf("resolved secret = %q, want whsec_vault_relay_signing_secret", sec.Reveal())
	}
	if err := res.Close(); err != nil {
		t.Fatalf("resolver Close: %v", err)
	}

	// Invalid file root with Vault configured fails cleanly and closes Vault backend.
	t.Setenv("CHEF_SECRET_FILE_ROOT", filepath.Join(t.TempDir(), "missing-root"))
	if _, _, err := buildWorker(cfg, noopSlotProvider{}, logger); err == nil {
		t.Fatal("expected error for nonexistent CHEF_SECRET_FILE_ROOT with Vault configured")
	}
}
