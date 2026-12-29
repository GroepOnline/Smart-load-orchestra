package control

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
)

func TestBridgeControlJSONWithPrivateKeyJWTAnd401Retry(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	keyPath := filepath.Join(t.TempDir(), "bridge.pem")
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}

	var tokenCalls atomic.Int32
	oauthSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil || r.PostForm.Get("client_assertion") == "" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		n := tokenCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"access_token":"bridge-jwt-tok-%d","token_type":"Bearer","expires_in":300}`, n)
	}))
	t.Cleanup(oauthSrv.Close)

	ctrlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer bridge-jwt-tok-2" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	t.Cleanup(ctrlSrv.Close)

	t.Setenv(EnvAuthToken, "")
	t.Setenv(auth.EnvAuthTokenURL, oauthSrv.URL+"/oauth/token")
	t.Setenv(auth.EnvAuthClientID, "svc-bridge")
	t.Setenv(auth.EnvAuthPrivateKeyFile, keyPath)
	t.Setenv(auth.EnvAuthClientSecret, "")
	t.Setenv(auth.EnvAuthClientSecretFile, "")

	client, err := NewControlClient(2 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	res, err := GetControlJSON(t.Context(), "test", ctrlSrv.URL+"/v1/control/whoami", client, &stderr)
	if err != nil {
		t.Fatalf("getControlJSON: %v (stderr=%s)", err, stderr.String())
	}
	if res.Status != http.StatusOK {
		t.Fatalf("status = %d; want 200", res.Status)
	}
	if got := tokenCalls.Load(); got != 2 {
		t.Fatalf("tokenCalls = %d; want 2", got)
	}
}

func writeTempBridgeKeyPEM(t *testing.T, name string) (string, string) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	jkt, err := auth.JWKThumbprint(pub)
	if err != nil {
		t.Fatal(err)
	}
	return path, jkt
}

func TestBridgeTokenSourceInvalidatesCacheOnDPoPKeyFileChange(t *testing.T) {
	key1Path, wantJKT1 := writeTempBridgeKeyPEM(t, "dpop-1.pem")
	key2Path, wantJKT2 := writeTempBridgeKeyPEM(t, "dpop-2.pem")

	t.Setenv(EnvAuthToken, "")
	t.Setenv(auth.EnvAuthTokenURL, "https://auth.example.invalid/oauth/token")
	t.Setenv(auth.EnvAuthClientID, "svc-bridge")
	t.Setenv(auth.EnvAuthClientSecret, "bridge-secret")
	t.Setenv(auth.EnvAuthClientSecretFile, "")
	t.Setenv(auth.EnvAuthPrivateKeyFile, "")
	t.Setenv(auth.EnvAuthDPoPKeyFile, "")

	ts0, err := BridgeTokenSource()
	if err != nil {
		t.Fatalf("bridgeTokenSource without DPoP: %v", err)
	}
	if oauthTS, ok := ts0.(*auth.OAuthTokenSource); !ok {
		t.Fatalf("expected *auth.OAuthTokenSource, got %T", ts0)
	} else if _, err := oauthTS.DPoPThumbprint(); err == nil {
		t.Fatal("expected error when DPoP key is unset")
	}

	t.Setenv(auth.EnvAuthDPoPKeyFile, key1Path)
	ts1, err := BridgeTokenSource()
	if err != nil {
		t.Fatalf("bridgeTokenSource with key1: %v", err)
	}
	if ts1 == ts0 {
		t.Fatal("expected cache invalidation when CHEF_AUTH_DPOP_KEY_FILE is set")
	}
	jkt1, err := ts1.(*auth.OAuthTokenSource).DPoPThumbprint()
	if err != nil || jkt1 != wantJKT1 {
		t.Fatalf("key1 thumbprint = %q (err=%v), want %q", jkt1, err, wantJKT1)
	}

	t.Setenv(auth.EnvAuthDPoPKeyFile, key2Path)
	ts2, err := BridgeTokenSource()
	if err != nil {
		t.Fatalf("bridgeTokenSource with key2: %v", err)
	}
	if ts2 == ts1 {
		t.Fatal("expected cache invalidation when CHEF_AUTH_DPOP_KEY_FILE changes")
	}
	jkt2, err := ts2.(*auth.OAuthTokenSource).DPoPThumbprint()
	if err != nil || jkt2 != wantJKT2 {
		t.Fatalf("key2 thumbprint = %q (err=%v), want %q", jkt2, err, wantJKT2)
	}
}
