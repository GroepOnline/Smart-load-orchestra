package serverapp

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"os"
	"path/filepath"
	"testing"
)

func TestLoadSnapshotPushConfigHeadersAndOAuth(t *testing.T) {
	dir := t.TempDir()
	hmacPath := filepath.Join(dir, "hmac")
	cfIDPath := filepath.Join(dir, "cf-id")
	cfSecretPath := filepath.Join(dir, "cf-secret")
	keyPath := filepath.Join(dir, "oauth.pem")
	if err := os.WriteFile(hmacPath, []byte("whsec_dGVzdC1zZWNyZXQtMTIzNDU2Nzg5MDEyMzQ1Njc4OTA="), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cfIDPath, []byte("client-id-1"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cfSecretPath, []byte("client-secret-1"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
	if err := os.WriteFile(keyPath, pemBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	t.Setenv("CHEF_STATUS_PUSH_ENABLED", "true")
	t.Setenv("CHEF_STATUS_PUSH_URL", "https://status.example/v1/projects/p1/provider-snapshots")
	t.Setenv("CHEF_STATUS_PUSH_SCOPE_KEY", "prod-eu")
	t.Setenv("CHEF_STATUS_PUSH_SECRET_FILE", hmacPath)
	t.Setenv("CHEF_STATUS_PUSH_INTERVAL_MS", "30000")
	t.Setenv("CHEF_STATUS_PUSH_TIMEOUT_MS", "5000")
	t.Setenv("CHEF_STATUS_PUSH_HEADERS", `{"X-Region":"eu-west-1"}`)
	t.Setenv("CHEF_STATUS_PUSH_HEADER_FILES", "CF-Access-Client-Id="+cfIDPath+",CF-Access-Client-Secret="+cfSecretPath)
	t.Setenv("CHEF_STATUS_PUSH_OAUTH_TOKEN_URL", "https://auth.example/oauth/token")
	t.Setenv("CHEF_STATUS_PUSH_OAUTH_CLIENT_ID", "orchestra-status-push")
	t.Setenv("CHEF_STATUS_PUSH_OAUTH_AUTH_METHOD", "private_key_jwt")
	t.Setenv("CHEF_STATUS_PUSH_OAUTH_PRIVATE_KEY_FILE", keyPath)
	t.Setenv("CHEF_STATUS_PUSH_OAUTH_KEY_ID", "kid-status-1")
	t.Setenv("CHEF_STATUS_PUSH_OAUTH_SCOPE", "status:push")

	cfg, err := loadSnapshotPushConfigFromEnv()
	if err != nil {
		t.Fatalf("loadSnapshotPushConfigFromEnv: %v", err)
	}
	if cfg.Headers["X-Region"] != "eu-west-1" {
		t.Fatalf("unexpected static headers: %+v", cfg.Headers)
	}
	if cfg.HeaderFiles["CF-Access-Client-Id"] != cfIDPath || cfg.HeaderFiles["CF-Access-Client-Secret"] != cfSecretPath {
		t.Fatalf("unexpected header files: %+v", cfg.HeaderFiles)
	}
	if cfg.OAuth == nil || cfg.OAuth.ClientID != "orchestra-status-push" || cfg.OAuth.KeyID != "kid-status-1" {
		t.Fatalf("unexpected oauth config: %+v", cfg.OAuth)
	}
	emitter, err := newSnapshotEmitterFromConfig(cfg)
	if err != nil || !emitter.Enabled() {
		t.Fatalf("newSnapshotEmitterFromConfig failed: emitter=%v err=%v", emitter, err)
	}
}

func TestLoadSnapshotPushConfigRejectsMisconfiguredOAuth(t *testing.T) {
	dir := t.TempDir()
	hmacPath := filepath.Join(dir, "hmac")
	if err := os.WriteFile(hmacPath, []byte("whsec_dGVzdC1zZWNyZXQtMTIzNDU2Nzg5MDEyMzQ1Njc4OTA="), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CHEF_STATUS_PUSH_ENABLED", "true")
	t.Setenv("CHEF_STATUS_PUSH_URL", "https://status.example/v1/projects/p1/provider-snapshots")
	t.Setenv("CHEF_STATUS_PUSH_SCOPE_KEY", "prod-eu")
	t.Setenv("CHEF_STATUS_PUSH_SECRET_FILE", hmacPath)
	t.Setenv("CHEF_STATUS_PUSH_INTERVAL_MS", "30000")
	t.Setenv("CHEF_STATUS_PUSH_TIMEOUT_MS", "5000")
	t.Setenv("CHEF_STATUS_PUSH_OAUTH_CLIENT_ID", "orphan-client-id")

	if _, err := loadSnapshotPushConfigFromEnv(); err == nil {
		t.Fatal("expected error when CHEF_STATUS_PUSH_OAUTH_CLIENT_ID is set without TOKEN_URL")
	}
}
