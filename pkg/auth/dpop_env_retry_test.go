package auth

import (
	"bytes"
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
	"sync"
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

func TestOAuthTokenSourcePersistsDPoPNonceAcrossSuccessAndRefresh(t *testing.T) {
	dpopKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate dpop key: %v", err)
	}
	var seenNonces []string
	var call atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		parsed, parseErr := jwt.ParseString(r.Header.Get("DPoP"), jwt.WithKey(jwa.ES256(), &dpopKey.PublicKey), jwt.WithValidate(false))
		if parseErr != nil {
			http.Error(w, "invalid dpop", http.StatusBadRequest)
			return
		}
		nonce, _ := jwt.Get[string](parsed, "nonce")
		seenNonces = append(seenNonces, nonce)
		n := call.Add(1)
		w.Header().Set("Content-Type", "application/json")
		switch n {
		case 1:
			w.Header().Set("DPoP-Nonce", "nonce-from-200")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token": "tok-initial",
				"token_type":   "DPoP",
				"expires_in":   300,
			})
		case 2:
			if nonce != "nonce-from-200" {
				http.Error(w, "expected persisted 200 nonce", http.StatusBadRequest)
				return
			}
			w.Header().Set("DPoP-Nonce", "nonce-rotated")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token": "tok-exchanged",
				"token_type":   "DPoP",
				"expires_in":   180,
			})
		default:
			if nonce != "nonce-rotated" {
				http.Error(w, "expected rotated nonce", http.StatusBadRequest)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token": "tok-refreshed",
				"token_type":   "DPoP",
				"expires_in":   300,
			})
		}
	}))
	defer srv.Close()

	src, err := NewOAuthTokenSource(OAuthTokenSourceConfig{
		TokenURL:     srv.URL + "/oauth/token",
		ClientID:     "svc-orchestra",
		ClientSecret: "secret-123",
		DPoPKey:      dpopKey,
	})
	if err != nil {
		t.Fatalf("NewOAuthTokenSource: %v", err)
	}
	tok1, err := src.Token(context.Background())
	if err != nil || tok1 != "tok-initial" {
		t.Fatalf("initial Token: tok=%q err=%v", tok1, err)
	}
	exRes, err := src.ExchangeToken(context.Background(), TokenExchangeRequest{SubjectToken: "sub-tok"})
	if err != nil || exRes.AccessToken != "tok-exchanged" {
		t.Fatalf("ExchangeToken: res=%+v err=%v", exRes, err)
	}
	src.Invalidate(tok1)
	tok2, err := src.Token(context.Background())
	if err != nil || tok2 != "tok-refreshed" {
		t.Fatalf("refreshed Token: tok=%q err=%v", tok2, err)
	}
	if len(seenNonces) != 3 || seenNonces[0] != "" || seenNonces[1] != "nonce-from-200" || seenNonces[2] != "nonce-rotated" {
		t.Fatalf("unexpected DPoP nonce sequence: %#v", seenNonces)
	}
}

func TestNormalizeDPoPHTUNormalizesEmptyPathAndDefaultPorts(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"https://api.example.com", "https://api.example.com/"},
		{"https://API.EXAMPLE.COM:443", "https://api.example.com/"},
		{"https://API.EXAMPLE.COM:443/v1/Items?x=1#frag", "https://api.example.com/v1/Items"},
		{"http://EXAMPLE.COM:80", "http://example.com/"},
		{"http://EXAMPLE.COM:80/v1/items", "http://example.com/v1/items"},
		{"https://api.example.com:8443/v1/items", "https://api.example.com:8443/v1/items"},
		{"http://api.example.com:443/v1/items", "http://api.example.com:443/v1/items"},
		{"https://[::1]:443/v1/items", "https://[::1]/v1/items"},
		{"https://[::1]:8443", "https://[::1]:8443/"},
	}
	for _, tc := range cases {
		got, err := NormalizeDPoPHTU(tc.in)
		if err != nil {
			t.Fatalf("NormalizeDPoPHTU(%q) error: %v", tc.in, err)
		}
		if got != tc.want {
			t.Fatalf("NormalizeDPoPHTU(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestOAuthTokenSourceConcurrentRandAccessRace(t *testing.T) {
	clientKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate client key: %v", err)
	}
	dpopKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate dpop key: %v", err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token": "tok-concurrent",
			"token_type":   "DPoP",
			"expires_in":   120,
		})
	}))
	defer srv.Close()

	// Use a non-concurrency-safe bytes.Reader filled with deterministic unique blocks.
	entropy := make([]byte, 16*256)
	for i := range entropy {
		entropy[i] = byte(i%251 + 1)
	}
	src, err := NewOAuthTokenSource(OAuthTokenSourceConfig{
		TokenURL:   srv.URL + "/oauth/token",
		ClientID:   "svc-orchestra",
		PrivateKey: clientKey,
		KeyID:      "kid-race",
		DPoPKey:    dpopKey,
		Rand:       bytes.NewReader(entropy),
	})
	if err != nil {
		t.Fatalf("NewOAuthTokenSource: %v", err)
	}

	const workers = 12
	var wg sync.WaitGroup
	errs := make(chan error, workers*2)
	jtis := make(chan string, workers)
	for i := range workers {
		wg.Add(2)
		go func(idx int) {
			defer wg.Done()
			proof, proofErr := src.DPoPProof(http.MethodGet, "https://api.example.com/v1/items", "tok-concurrent", "")
			if proofErr != nil {
				errs <- proofErr
				return
			}
			parsed, parseErr := jwt.ParseString(proof, jwt.WithKey(jwa.ES256(), &dpopKey.PublicKey), jwt.WithValidate(false))
			if parseErr != nil {
				errs <- parseErr
				return
			}
			jti, _ := parsed.JwtID()
			if jti == "" {
				errs <- os.ErrInvalid
				return
			}
			jtis <- jti
			_ = idx
		}(i)
		go func() {
			defer wg.Done()
			if _, exErr := src.ExchangeToken(context.Background(), TokenExchangeRequest{SubjectToken: "sub-tok"}); exErr != nil {
				errs <- exErr
			}
		}()
	}
	wg.Wait()
	close(errs)
	close(jtis)
	for err := range errs {
		t.Fatalf("concurrent DPoPProof/ExchangeToken failed: %v", err)
	}
	seen := make(map[string]struct{}, workers)
	for jti := range jtis {
		if _, dup := seen[jti]; dup {
			t.Fatalf("duplicate jti observed under concurrent reads: %q", jti)
		}
		seen[jti] = struct{}{}
	}
}

func TestDoWithAuthRetryHandlesResourceDPoPNonceSeparatelyFromTokenNonce(t *testing.T) {
	dpopKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate dpop key: %v", err)
	}
	var tokenNonces []string
	var tokenCalls atomic.Int32
	tokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		parsed, parseErr := jwt.ParseString(r.Header.Get("DPoP"), jwt.WithKey(jwa.ES256(), &dpopKey.PublicKey), jwt.WithValidate(false))
		if parseErr != nil {
			http.Error(w, "invalid token dpop", http.StatusBadRequest)
			return
		}
		nonce, _ := jwt.Get[string](parsed, "nonce")
		tokenNonces = append(tokenNonces, nonce)
		n := tokenCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("DPoP-Nonce", "as-nonce-1")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token": "rs-dpop-tok-" + string(rune('0'+n)),
			"token_type":   "DPoP",
			"expires_in":   300,
		})
	}))
	defer tokenSrv.Close()

	var resourceNonces []string
	var resourceCalls atomic.Int32
	resourceSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := resourceCalls.Add(1)
		parsed, parseErr := jwt.ParseString(r.Header.Get("DPoP"), jwt.WithKey(jwa.ES256(), &dpopKey.PublicKey), jwt.WithValidate(false))
		if parseErr != nil {
			http.Error(w, "invalid resource dpop", http.StatusBadRequest)
			return
		}
		nonce, _ := jwt.Get[string](parsed, "nonce")
		resourceNonces = append(resourceNonces, nonce)
		switch n {
		case 1:
			w.Header().Set("WWW-Authenticate", `DPoP realm="api", error="use_dpop_nonce", error_description="nonce required"`)
			w.Header().Set("DPoP-Nonce", "rs-nonce-1")
			w.WriteHeader(http.StatusUnauthorized)
		case 2:
			if r.Header.Get("Authorization") != "DPoP rs-dpop-tok-1" || nonce != "rs-nonce-1" {
				http.Error(w, "expected same token with rs-nonce-1", http.StatusBadRequest)
				return
			}
			w.Header().Set("DPoP-Nonce", "rs-nonce-2")
			w.WriteHeader(http.StatusOK)
		default:
			if nonce != "rs-nonce-2" {
				http.Error(w, "expected rotated rs-nonce-2", http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer resourceSrv.Close()

	src, err := NewOAuthTokenSource(OAuthTokenSourceConfig{
		TokenURL:     tokenSrv.URL + "/oauth/token",
		ClientID:     "svc-orchestra",
		ClientSecret: "secret-123",
		DPoPKey:      dpopKey,
	})
	if err != nil {
		t.Fatalf("NewOAuthTokenSource: %v", err)
	}
	buildReq := func(tok string) (*http.Request, error) {
		req, reqErr := http.NewRequestWithContext(context.Background(), http.MethodGet, resourceSrv.URL+"/v1/jobs", http.NoBody)
		if reqErr != nil {
			return nil, reqErr
		}
		req.Header.Set("Authorization", "Bearer "+tok)
		return req, nil
	}

	res1, used1, err := DoWithAuthRetry(context.Background(), src, buildReq, http.DefaultClient.Do)
	if err != nil {
		t.Fatalf("first DoWithAuthRetry: %v", err)
	}
	_ = res1.Body.Close()
	if res1.StatusCode != http.StatusOK || used1 != "rs-dpop-tok-1" {
		t.Fatalf("unexpected first result: status=%d used=%q", res1.StatusCode, used1)
	}
	if tokenCalls.Load() != 1 || resourceCalls.Load() != 2 {
		t.Fatalf("expected 1 token call and 2 resource calls, got token=%d resource=%d", tokenCalls.Load(), resourceCalls.Load())
	}

	// Second call reuses the rotated resource nonce without a 401 challenge.
	res2, _, err := DoWithAuthRetry(context.Background(), src, buildReq, http.DefaultClient.Do)
	if err != nil {
		t.Fatalf("second DoWithAuthRetry: %v", err)
	}
	_ = res2.Body.Close()
	if res2.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on second call, got %d", res2.StatusCode)
	}

	// Refreshing the token must still present the token-endpoint nonce, not the resource nonce.
	src.Invalidate("rs-dpop-tok-1")
	if _, err := src.Token(context.Background()); err != nil {
		t.Fatalf("refresh Token: %v", err)
	}
	if len(tokenNonces) != 2 || tokenNonces[0] != "" || tokenNonces[1] != "as-nonce-1" {
		t.Fatalf("token endpoint nonces polluted by resource nonce: %#v", tokenNonces)
	}
	if len(resourceNonces) != 3 || resourceNonces[0] != "" || resourceNonces[1] != "rs-nonce-1" || resourceNonces[2] != "rs-nonce-2" {
		t.Fatalf("unexpected resource nonce sequence: %#v", resourceNonces)
	}
}

func TestParseDPoPNonceWWWAuthenticate(t *testing.T) {
	cases := []struct {
		header string
		want   bool
	}{
		{`DPoP error="use_dpop_nonce"`, true},
		{`DPoP realm="api", algs="ES256 EdDSA", error="use_dpop_nonce", error_description="retry"`, true},
		{`Bearer realm="api", DPoP error=use_dpop_nonce`, true},
		{`dpop error="use_dpop_nonce"`, true},
		{`Bearer error="use_dpop_nonce"`, false},
		{`DPoP error="invalid_token"`, false},
		{`DPoP error="invalid_dpop_proof", error_description="use_dpop_nonce"`, false},
		{``, false},
	}
	for _, tc := range cases {
		if got := parseDPoPNonceWWWAuthenticate(tc.header); got != tc.want {
			t.Fatalf("parseDPoPNonceWWWAuthenticate(%q) = %v, want %v", tc.header, got, tc.want)
		}
	}
}
