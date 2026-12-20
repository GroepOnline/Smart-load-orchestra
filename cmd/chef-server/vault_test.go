package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func TestBuildTelemetryPlaneRuntimeVaultBackend(t *testing.T) {
	cfgPath := "../../configs/control-plane.json"
	cfg, err := loadControlPlaneFile(cfgPath)
	if err != nil {
		t.Fatalf("loadControlPlaneFile: %v", err)
	}

	t.Setenv("CHEF_BOOTSTRAP_OIDC_ISSUER", "https://issuer.example.test")
	t.Setenv("CHEF_BOOTSTRAP_OIDC_JWKS_URL", "https://issuer.example.test/.well-known/jwks.json")
	t.Setenv("CHEF_AUTH_INTROSPECT_URL", "")
	t.Setenv("CHEF_SECRET_FILE_ROOT", "")

	client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:0"})
	t.Cleanup(func() { _ = client.Close() })
	pin := redisstore.NewStandalonePin(client)

	vaultRef := auth.SecretRef{
		Provider:        string(domain.SecretVault),
		ExternalURI:     "secret/data/webhooks/replay",
		AllowedBindings: []string{cfg.WebhookSecretBinding},
	}

	// Unset CHEF_VAULT_ADDR keeps Vault disabled; vault refs return ErrUnknownSecretProvider.
	t.Setenv("CHEF_VAULT_ADDR", "")
	t.Setenv("CHEF_VAULT_TOKEN", "")
	t.Setenv("CHEF_VAULT_TOKEN_FILE", "")
	handler, closer, err := buildTelemetryPlaneRuntime(cfgPath, pin)
	if err != nil {
		t.Fatalf("buildTelemetryPlaneRuntime without Vault: %v", err)
	}
	if handler == nil || closer == nil {
		t.Fatal("expected non-nil telemetry handler and closer")
	}
	res, ok := closer.(*auth.Resolver)
	if !ok {
		_ = closer.Close()
		t.Fatalf("closer type = %T, want *auth.Resolver", closer)
	}
	if _, err := res.Resolve(context.Background(), vaultRef, cfg.WebhookSecretBinding); !errors.Is(err, auth.ErrUnknownSecretProvider) {
		_ = closer.Close()
		t.Fatalf("unset Vault resolve err = %v, want ErrUnknownSecretProvider", err)
	}
	_ = closer.Close()

	// CHEF_VAULT_ADDR without token fails fast.
	t.Setenv("CHEF_VAULT_ADDR", "http://127.0.0.1:8200")
	if _, _, err := buildTelemetryPlaneRuntime(cfgPath, pin); err == nil {
		t.Fatal("expected error when CHEF_VAULT_ADDR is set without Vault token")
	}

	// Configured Vault server resolves webhook signing secrets through telemetry's authResolver.
	vaultSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.UserAgent() != "chefgroep-exec-server/"+version || r.Header.Get("X-Vault-Token") != "telemetry-vault-tok" || r.URL.Path != "/v1/secret/data/webhooks/replay" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]string{"value": "whsec_vault_telemetry_replay_secret"},
		})
	}))
	defer vaultSrv.Close()

	t.Setenv("CHEF_VAULT_ADDR", vaultSrv.URL)
	t.Setenv("CHEF_VAULT_TOKEN", "telemetry-vault-tok")
	t.Setenv("CHEF_VAULT_TOKEN_FILE", "")
	handler, closer, err = buildTelemetryPlaneRuntime(cfgPath, pin)
	if err != nil {
		t.Fatalf("buildTelemetryPlaneRuntime with Vault: %v", err)
	}
	if handler == nil || closer == nil {
		t.Fatal("expected non-nil telemetry handler and closer")
	}
	res, ok = closer.(*auth.Resolver)
	if !ok {
		_ = closer.Close()
		t.Fatalf("closer type = %T, want *auth.Resolver", closer)
	}
	sec, err := res.Resolve(context.Background(), vaultRef, cfg.WebhookSecretBinding)
	if err != nil {
		_ = closer.Close()
		t.Fatalf("resolve Vault secret in telemetry plane: %v", err)
	}
	if sec.Reveal() != "whsec_vault_telemetry_replay_secret" {
		_ = closer.Close()
		t.Fatalf("resolved secret = %q, want whsec_vault_telemetry_replay_secret", sec.Reveal())
	}
	if err := closer.Close(); err != nil {
		t.Fatalf("telemetry resolver Close: %v", err)
	}

	// Invalid file root with Vault configured fails cleanly and closes Vault backend.
	t.Setenv("CHEF_SECRET_FILE_ROOT", filepath.Join(t.TempDir(), "missing-root"))
	if _, _, err := buildTelemetryPlaneRuntime(cfgPath, pin); err == nil {
		t.Fatal("expected error for nonexistent CHEF_SECRET_FILE_ROOT with Vault configured")
	}
}
