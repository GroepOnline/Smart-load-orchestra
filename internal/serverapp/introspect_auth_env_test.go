package serverapp

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
)

func TestIntrospectorFromEnvPrivateKeyJWT(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
	keyPath := filepath.Join(t.TempDir(), "introspect.pem")
	if err := os.WriteFile(keyPath, pemBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	t.Setenv("CHEF_AUTH_INTROSPECT_URL", "https://auth.example/oauth/introspect")
	t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_ID", "orchestra-control")
	t.Setenv("CHEF_AUTH_INTROSPECT_AUTH_METHOD", "private_key_jwt")
	t.Setenv("CHEF_AUTH_INTROSPECT_PRIVATE_KEY_FILE", keyPath)
	t.Setenv("CHEF_AUTH_INTROSPECT_KEY_ID", "kid-introspect-1")
	t.Setenv("CHEF_AUTH_INTROSPECT_ASSERTION_AUDIENCE", "https://auth.example")
	t.Setenv("CHEF_AUTH_INTROSPECT_ASSERTION_TTL_SEC", "90")

	var cfg controlPlaneFile
	cfg.Auth.IntrospectionTimeoutMS = 2000
	cfg.Auth.IntrospectionMaxBodyBytes = 1 << 20
	cfg.Auth.Audience = "orchestra-control"

	intro, err := introspectorFromEnv(cfg, http.DefaultClient, nil)
	if err != nil || intro == nil {
		t.Fatalf("introspectorFromEnv failed: intro=%v err=%v", intro, err)
	}
}

func TestReadIntrospectAuthConfigFromEnvRejectsBothKeySources(t *testing.T) {
	keyPath := filepath.Join(t.TempDir(), "introspect.pem")
	if err := os.WriteFile(keyPath, []byte("dummy"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CHEF_AUTH_INTROSPECT_PRIVATE_KEY_FILE", keyPath)
	t.Setenv("CHEF_AUTH_INTROSPECT_PRIVATE_KEY_PEM", "inline-pem")
	if _, err := auth.ReadIntrospectAuthConfigFromEnv(); err == nil {
		t.Fatal("expected error when both PRIVATE_KEY_FILE and PRIVATE_KEY_PEM are set")
	}
}

func TestReadIntrospectAuthConfigFromEnvRejectsBothClientSecretSources(t *testing.T) {
	secretPath := filepath.Join(t.TempDir(), "introspect-secret")
	if err := os.WriteFile(secretPath, []byte("file-secret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET", "inline-secret")
	t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET_FILE", secretPath)
	if _, err := auth.ReadIntrospectAuthConfigFromEnv(); err == nil {
		t.Fatal("expected error when both CLIENT_SECRET and CLIENT_SECRET_FILE are set")
	}
}
