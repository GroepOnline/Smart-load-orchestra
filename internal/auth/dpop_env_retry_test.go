package auth

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lestrrat-go/jwx/v4/jwa"
	"github.com/lestrrat-go/jwx/v4/jwt"
)

func writeTempECKeyPEM(t *testing.T) (*ecdsa.PrivateKey, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate ec key: %v", err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatalf("marshal pkcs8 key: %v", err)
	}
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
	path := filepath.Join(t.TempDir(), "dpop.pem")
	if err := os.WriteFile(path, pemBytes, 0o600); err != nil {
		t.Fatalf("write dpop key file: %v", err)
	}
	return key, path
}

func TestNewTokenSourceFromEnvLoadsDPoPKeyAndDoWithAuthRetryAttachesProof(t *testing.T) {
	dpopKey, dpopKeyPath := writeTempECKeyPEM(t)

	var tokenCalls atomic.Int32
	tokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("DPoP") == "" {
			http.Error(w, "missing token endpoint DPoP header", http.StatusBadRequest)
			return
		}
		n := tokenCalls.Add(1)
		tok := "dpop-tok-1"
		if n > 1 {
			tok = "dpop-tok-2"
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token": tok,
			"token_type":   "DPoP",
			"expires_in":   300,
		})
	}))
	defer tokenSrv.Close()

	var resourceCalls atomic.Int32
	resourceSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := resourceCalls.Add(1)
		expectedTok := "dpop-tok-1"
		if n > 1 {
			expectedTok = "dpop-tok-2"
		}
		if got := r.Header.Get("Authorization"); got != "DPoP "+expectedTok {
			http.Error(w, "unexpected auth header: "+got, http.StatusBadRequest)
			return
		}
		dpopProof := r.Header.Get("DPoP")
		if dpopProof == "" {
			http.Error(w, "missing resource DPoP proof", http.StatusBadRequest)
			return
		}
		parsed, err := jwt.ParseString(dpopProof, jwt.WithKey(jwa.ES256(), &dpopKey.PublicKey), jwt.WithValidate(false))
		if err != nil {
			http.Error(w, "invalid DPoP proof", http.StatusBadRequest)
			return
		}
		ath, _ := jwt.Get[string](parsed, "ath")
		if ath != AccessTokenHash(expectedTok) {
			http.Error(w, "ath mismatch", http.StatusBadRequest)
			return
		}
		if n == 1 {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer resourceSrv.Close()

	t.Setenv(EnvAuthTokenURL, tokenSrv.URL+"/oauth/token")
	t.Setenv(EnvAuthClientID, "svc-orchestra")
	t.Setenv(EnvAuthClientSecret, "secret-123")
	t.Setenv(EnvAuthDPoPKeyFile, dpopKeyPath)

	ts, err := NewTokenSourceFromEnv(TokenSourceEnvOptions{Component: "cli", Version: "1.0.0"})
	if err != nil {
		t.Fatalf("NewTokenSourceFromEnv: %v", err)
	}
	res, usedToken, err := DoWithAuthRetry(context.Background(), ts, func(tok string) (*http.Request, error) {
		req, reqErr := http.NewRequestWithContext(context.Background(), http.MethodGet, resourceSrv.URL+"/v1/jobs?limit=10", http.NoBody)
		if reqErr != nil {
			return nil, reqErr
		}
		req.Header.Set("Authorization", "Bearer "+tok)
		return req, nil
	}, http.DefaultClient.Do)
	if err != nil {
		t.Fatalf("DoWithAuthRetry: %v", err)
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("expected HTTP 200 after 401 refresh retry, got %d", res.StatusCode)
	}
	if usedToken != "dpop-tok-2" || resourceCalls.Load() != 2 || tokenCalls.Load() != 2 {
		t.Fatalf("unexpected retry state: usedToken=%q resourceCalls=%d tokenCalls=%d", usedToken, resourceCalls.Load(), tokenCalls.Load())
	}
}

func TestNewTokenSourceFromEnvRejectsMissingDPoPKeyFile(t *testing.T) {
	t.Setenv(EnvAuthTokenURL, "https://auth.example.com/oauth/token")
	t.Setenv(EnvAuthClientID, "svc-orchestra")
	t.Setenv(EnvAuthClientSecret, "secret-123")

	_, err := NewTokenSourceFromEnv(TokenSourceEnvOptions{
		DPoPKeyFile: filepath.Join(t.TempDir(), "does-not-exist.pem"),
	})
	if err == nil || !strings.Contains(err.Error(), "dpop key file flag") {
		t.Fatalf("expected dpop key file error, got %v", err)
	}
}
