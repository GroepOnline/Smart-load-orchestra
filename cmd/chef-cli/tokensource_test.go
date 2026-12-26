package main

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
)

func TestCLIWhoamiWithOAuthTokenSourceAnd401Retry(t *testing.T) {
	var tokenCalls atomic.Int32
	oauthSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := tokenCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"access_token":"cli-oauth-tok-%d","token_type":"Bearer","expires_in":300}`, n)
	}))
	t.Cleanup(oauthSrv.Close)

	ctrlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer cli-oauth-tok-2" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"subject":"svc-cli"}`))
	}))
	t.Cleanup(ctrlSrv.Close)

	t.Setenv(envAuthToken, "")
	t.Setenv(auth.EnvAuthTokenURL, oauthSrv.URL+"/oauth/token")
	t.Setenv(auth.EnvAuthClientID, "svc-cli")
	t.Setenv(auth.EnvAuthClientSecret, "cli-secret")
	t.Setenv(auth.EnvAuthResource, "https://orchestra.example.invalid")
	t.Setenv(auth.EnvAuthScope, "control:read")

	var stdout, stderr bytes.Buffer
	if err := run([]string{"whoami", "--endpoint", ctrlSrv.URL}, strings.NewReader(""), &stdout, &stderr); err != nil {
		t.Fatalf("whoami failed: %v (stderr=%s)", err, stderr.String())
	}
	if !strings.Contains(stdout.String(), `"svc-cli"`) {
		t.Fatalf("stdout = %s", stdout.String())
	}
	if got := tokenCalls.Load(); got != 2 {
		t.Fatalf("tokenCalls = %d; want 2", got)
	}
}

func TestRedactCredentialWithPreservesUnrelatedRedactedText(t *testing.T) {
	const input = `{"note":"user wrote [redacted] literally"}`

	if got := redactCredentialWith(nil, input, ""); got != input {
		t.Fatalf("no creds: got %q; want unchanged %q", got, input)
	}
	if got := redactCredentialWith(auth.NewStaticTokenSource(""), input, ""); got != input {
		t.Fatalf("empty static source: got %q; want unchanged %q", got, input)
	}
	if got := redactCredentialWith(auth.NewStaticTokenSource("other-secret"), input, "other-secret"); got != input {
		t.Fatalf("unmatched secret: got %q; want unchanged %q", got, input)
	}

	const withSecret = `{"note":"keep [redacted] and hide my-secret-val"}`
	wantWithSecret := `{"note":"keep [redacted] and hide [REDACTED]"}`
	if got := redactCredentialWith(auth.NewStaticTokenSource("my-secret-val"), withSecret, "my-secret-val"); got != wantWithSecret {
		t.Fatalf("matched static secret: got %q; want %q", got, wantWithSecret)
	}

	oauthTS, err := auth.NewOAuthTokenSource(auth.OAuthTokenSourceConfig{
		TokenURL:     "https://auth.example.invalid/oauth/token",
		ClientID:     "svc-cli",
		ClientSecret: "oauth-secret-val",
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := redactCredentialWith(oauthTS, input, ""); got != input {
		t.Fatalf("unmatched oauth secret: got %q; want unchanged %q", got, input)
	}
	if got := redactCredentialWith(oauthTS, "leak oauth-secret-val here", ""); got != "leak [REDACTED] here" {
		t.Fatalf("matched oauth secret: got %q; want %q", got, "leak [REDACTED] here")
	}
}

func writeTempCLIKeyPEM(t *testing.T, name string) (string, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	jkt, err := auth.JWKThumbprint(&key.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	return path, jkt
}

func TestCLITokenSourceInvalidatesCacheOnDPoPKeyFileChange(t *testing.T) {
	key1Path, wantJKT1 := writeTempCLIKeyPEM(t, "dpop-1.pem")
	key2Path, wantJKT2 := writeTempCLIKeyPEM(t, "dpop-2.pem")

	t.Setenv(envAuthToken, "")
	t.Setenv(auth.EnvAuthTokenURL, "https://auth.example.invalid/oauth/token")
	t.Setenv(auth.EnvAuthClientID, "svc-cli")
	t.Setenv(auth.EnvAuthClientSecret, "cli-secret")
	t.Setenv(auth.EnvAuthClientSecretFile, "")
	t.Setenv(auth.EnvAuthPrivateKeyFile, "")
	t.Setenv(auth.EnvAuthDPoPKeyFile, "")

	ts0, err := cliTokenSource(t.Context())
	if err != nil {
		t.Fatalf("cliTokenSource without DPoP: %v", err)
	}
	if oauthTS, ok := ts0.(*auth.OAuthTokenSource); !ok {
		t.Fatalf("expected *auth.OAuthTokenSource, got %T", ts0)
	} else if _, err := oauthTS.DPoPThumbprint(); err == nil {
		t.Fatal("expected error when DPoP key is unset")
	}

	t.Setenv(auth.EnvAuthDPoPKeyFile, key1Path)
	ts1, err := cliTokenSource(t.Context())
	if err != nil {
		t.Fatalf("cliTokenSource with key1: %v", err)
	}
	if ts1 == ts0 {
		t.Fatal("expected cache invalidation when CHEF_AUTH_DPOP_KEY_FILE is set")
	}
	jkt1, err := ts1.(*auth.OAuthTokenSource).DPoPThumbprint()
	if err != nil || jkt1 != wantJKT1 {
		t.Fatalf("key1 thumbprint = %q (err=%v), want %q", jkt1, err, wantJKT1)
	}

	t.Setenv(auth.EnvAuthDPoPKeyFile, key2Path)
	ts2, err := cliTokenSource(t.Context())
	if err != nil {
		t.Fatalf("cliTokenSource with key2: %v", err)
	}
	if ts2 == ts1 {
		t.Fatal("expected cache invalidation when CHEF_AUTH_DPOP_KEY_FILE changes")
	}
	jkt2, err := ts2.(*auth.OAuthTokenSource).DPoPThumbprint()
	if err != nil || jkt2 != wantJKT2 {
		t.Fatalf("key2 thumbprint = %q (err=%v), want %q", jkt2, err, wantJKT2)
	}
}
