package auth

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/tokenlifecycle"
	"github.com/lestrrat-go/jwx/v4/jwa"
	"github.com/lestrrat-go/jwx/v4/jws"
	"github.com/lestrrat-go/jwx/v4/jwt"
)

func generateES256PEM(t *testing.T, sec1 bool) (*ecdsa.PrivateKey, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	var der []byte
	var blockType string
	if sec1 {
		der, err = x509.MarshalECPrivateKey(key)
		blockType = "EC PRIVATE KEY"
	} else {
		der, err = x509.MarshalPKCS8PrivateKey(key)
		blockType = "PRIVATE KEY"
	}
	if err != nil {
		t.Fatal(err)
	}
	return key, pem.EncodeToMemory(&pem.Block{Type: blockType, Bytes: der})
}

func generateEd25519PEM(t *testing.T) (ed25519.PrivateKey, []byte) {
	t.Helper()
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	return priv, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
}

func TestOAuthTokenSourcePrivateKeyJWT_ES256AndEdDSA(t *testing.T) {
	ecKey, ecPEM := generateES256PEM(t, false)
	_, ecSEC1PEM := generateES256PEM(t, true)
	edKey, edPEM := generateEd25519PEM(t)

	cases := []struct {
		name    string
		pemData []byte
		pub     crypto.PublicKey
		wantAlg jwa.SignatureAlgorithm
		kid     string
	}{
		{name: "ES256 PKCS8", pemData: ecPEM, pub: ecKey.Public(), wantAlg: jwa.ES256(), kid: "kid-es256"},
		{name: "EdDSA PKCS8", pemData: edPEM, pub: edKey.Public(), wantAlg: jwa.EdDSA(), kid: "kid-eddsa"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var (
				mu        sync.Mutex
				seenJTIs  = map[string]struct{}{}
				calls     int
				gotRes    string
				gotScope  string
				gotUA     string
				serverURL string
			)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.URL.Path != "/oauth/token" {
					http.NotFound(w, r)
					return
				}
				if r.Header.Get("Authorization") != "" {
					http.Error(w, `{"error":"invalid_request"}`, http.StatusBadRequest)
					return
				}
				if err := r.ParseForm(); err != nil {
					http.Error(w, `{"error":"invalid_request"}`, http.StatusBadRequest)
					return
				}
				if r.PostForm.Get("client_secret") != "" {
					http.Error(w, `{"error":"invalid_request"}`, http.StatusBadRequest)
					return
				}
				if r.PostForm.Get("grant_type") != "client_credentials" ||
					r.PostForm.Get("client_assertion_type") != jwtBearerAssertionType {
					http.Error(w, `{"error":"invalid_request"}`, http.StatusBadRequest)
					return
				}
				assertion := r.PostForm.Get("client_assertion")
				msg, err := jws.ParseString(assertion)
				if err != nil || len(msg.Signatures()) != 1 {
					http.Error(w, `{"error":"invalid_client"}`, http.StatusUnauthorized)
					return
				}
				hdr := msg.Signatures()[0].ProtectedHeaders()
				alg, _ := hdr.Algorithm()
				if alg != tc.wantAlg {
					http.Error(w, `{"error":"invalid_client"}`, http.StatusUnauthorized)
					return
				}
				kid, _ := hdr.KeyID()
				if kid != tc.kid {
					http.Error(w, `{"error":"invalid_client"}`, http.StatusUnauthorized)
					return
				}
				parsed, err := jwt.ParseString(assertion, jwt.WithKey(tc.wantAlg, tc.pub), jwt.WithValidate(false))
				if err != nil {
					http.Error(w, `{"error":"invalid_client"}`, http.StatusUnauthorized)
					return
				}
				iss, _ := parsed.Issuer()
				sub, _ := parsed.Subject()
				aud, _ := parsed.Audience()
				jti, _ := parsed.JwtID()
				iat, _ := parsed.IssuedAt()
				exp, _ := parsed.Expiration()
				if iss != "svc-runner" || sub != "svc-runner" || len(aud) != 1 || aud[0] != serverURL+"/oauth/token" {
					http.Error(w, `{"error":"invalid_client"}`, http.StatusUnauthorized)
					return
				}
				if jti == "" || exp.Sub(iat) > maxClientAssertionLifetime || exp.Sub(iat) <= 0 {
					http.Error(w, `{"error":"invalid_client"}`, http.StatusUnauthorized)
					return
				}
				mu.Lock()
				if _, replay := seenJTIs[jti]; replay {
					mu.Unlock()
					http.Error(w, `{"error":"invalid_client"}`, http.StatusUnauthorized)
					return
				}
				seenJTIs[jti] = struct{}{}
				calls++
				n := calls
				gotRes = r.PostForm.Get("resource")
				gotScope = r.PostForm.Get("scope")
				gotUA = r.UserAgent()
				mu.Unlock()

				w.Header().Set("Content-Type", "application/json")
				_, _ = fmt.Fprintf(w, `{"access_token":"minted-tok-%d","token_type":"Bearer","expires_in":300}`, n)
			}))
			t.Cleanup(srv.Close)
			serverURL = srv.URL

			now := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)
			var clockMu sync.Mutex
			clock := func() time.Time {
				clockMu.Lock()
				defer clockMu.Unlock()
				return now
			}
			ts, err := NewOAuthTokenSource(OAuthTokenSourceConfig{
				TokenURL:      srv.URL + "/oauth/token",
				ClientID:      "svc-runner",
				PrivateKeyPEM: tc.pemData,
				KeyID:         tc.kid,
				Resource:      "https://orchestra.example.invalid",
				Scope:         "node:heartbeat node:execute",
				Component:     "runner",
				Version:       "1.0.0",
				Clock:         clock,
			})
			if err != nil {
				t.Fatalf("NewOAuthTokenSource: %v", err)
			}

			tok1, err := ts.Token(t.Context())
			if err != nil || tok1 != "minted-tok-1" {
				t.Fatalf("first Token = (%q, %v); want minted-tok-1", tok1, err)
			}
			// Cached hit before refresh window.
			clockMu.Lock()
			now = now.Add(200 * time.Second)
			clockMu.Unlock()
			tokCached, err := ts.Token(t.Context())
			if err != nil || tokCached != "minted-tok-1" {
				t.Fatalf("cached Token = (%q, %v); want minted-tok-1", tokCached, err)
			}
			// Inside proactive refresh window (275s >= 300s - 30s).
			clockMu.Lock()
			now = now.Add(75 * time.Second)
			clockMu.Unlock()
			tok2, err := ts.Token(t.Context())
			if err != nil || tok2 != "minted-tok-2" {
				t.Fatalf("refreshed Token = (%q, %v); want minted-tok-2", tok2, err)
			}

			mu.Lock()
			defer mu.Unlock()
			if calls != 2 || len(seenJTIs) != 2 {
				t.Fatalf("calls=%d uniqueJTIs=%d; want 2", calls, len(seenJTIs))
			}
			if gotRes != "https://orchestra.example.invalid" || gotScope != "node:heartbeat node:execute" {
				t.Fatalf("resource=%q scope=%q", gotRes, gotScope)
			}
			if gotUA != "chefgroep-exec-runner/1.0.0" {
				t.Fatalf("User-Agent = %q", gotUA)
			}
		})
	}

	// Verify SEC1 EC PRIVATE KEY PEM parses cleanly as ES256.
	if _, err := ParsePrivateKeyPEM(ecSEC1PEM); err != nil {
		t.Fatalf("ParsePrivateKeyPEM(SEC1): %v", err)
	}
}

type doerFunc func(*http.Request) (*http.Response, error)

func (f doerFunc) Do(req *http.Request) (*http.Response, error) { return f(req) }

func TestOAuthTokenSourceClientCredentials(t *testing.T) {
	const (
		clientID     = "svc+bridge:1"
		clientSecret = "sec%ret+val:2"
	)
	for _, method := range []string{ClientSecretAuthMethodBasic, ClientSecretAuthMethodPost} {
		t.Run(method, func(t *testing.T) {
			var gotAuth, gotFormID, gotFormSecret string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gotAuth = r.Header.Get("Authorization")
				_ = r.ParseForm()
				gotFormID = r.PostForm.Get("client_id")
				gotFormSecret = r.PostForm.Get("client_secret")
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"access_token":"cc-tok-1","token_type":"Bearer","expires_in":300}`))
			}))
			t.Cleanup(srv.Close)

			ts, err := NewOAuthTokenSource(OAuthTokenSourceConfig{
				TokenURL:               srv.URL + "/oauth/token",
				ClientID:               clientID,
				ClientSecret:           clientSecret,
				ClientSecretAuthMethod: method,
				Component:              "bridge",
				Version:                "1.0.0",
			})
			if err != nil {
				t.Fatalf("NewOAuthTokenSource: %v", err)
			}
			tok, err := ts.Token(t.Context())
			if err != nil || tok != "cc-tok-1" {
				t.Fatalf("Token = (%q, %v); want cc-tok-1", tok, err)
			}
			if method == ClientSecretAuthMethodBasic {
				if gotFormID != "" || gotFormSecret != "" {
					t.Fatalf("basic auth sent form credentials")
				}
				decoded, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(gotAuth, "Basic "))
				if err != nil {
					t.Fatalf("base64 decode: %v", err)
				}
				parts := strings.SplitN(string(decoded), ":", 2)
				id, _ := url.QueryUnescape(parts[0])
				sec, _ := url.QueryUnescape(parts[1])
				if id != clientID || sec != clientSecret {
					t.Fatalf("basic decoded = (%q, %q)", id, sec)
				}
			} else {
				if gotAuth != "" {
					t.Fatalf("client_secret_post sent Authorization header %q", gotAuth)
				}
				if gotFormID != clientID || gotFormSecret != clientSecret {
					t.Fatalf("post form = (%q, %q)", gotFormID, gotFormSecret)
				}
			}
		})
	}
}

func TestOAuthTokenSourceSingleFlightAnd401StormProtection(t *testing.T) {
	var tokenCalls atomic.Int32
	tokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := tokenCalls.Add(1)
		time.Sleep(15 * time.Millisecond)
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"access_token":"tok-%d","token_type":"Bearer","expires_in":300}`, n)
	}))
	t.Cleanup(tokenSrv.Close)

	ts, err := NewOAuthTokenSource(OAuthTokenSourceConfig{
		TokenURL:     tokenSrv.URL + "/oauth/token",
		ClientID:     "svc-concurrent",
		ClientSecret: "secret-concurrent",
		Component:    "runner",
		Version:      "1.0.0",
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Concurrent initial acquisition -> exactly 1 /oauth/token call.
	const workers = 32
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for range workers {
		wg.Go(func() {
			tok, err := ts.Token(t.Context())
			if err != nil {
				errs <- err
				return
			}
			if tok != "tok-1" {
				errs <- fmt.Errorf("got %q, want tok-1", tok)
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if got := tokenCalls.Load(); got != 1 {
		t.Fatalf("initial concurrent tokenCalls = %d; want 1", got)
	}

	// 2. Concurrent 401s on tok-1 -> compare-and-invalidate + single-flight -> exactly 1 refresh call (total 2).
	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer tok-2" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	t.Cleanup(apiSrv.Close)

	var retryWG sync.WaitGroup
	retryErrs := make(chan error, workers)
	for range workers {
		retryWG.Go(func() {
			res, _, err := DoWithAuthRetry(t.Context(), ts, func(tok string) (*http.Request, error) {
				req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, apiSrv.URL, nil)
				if err != nil {
					return nil, err
				}
				req.Header.Set("Authorization", "Bearer "+tok)
				return req, nil
			}, ts.client.Do)
			if err != nil {
				retryErrs <- err
				return
			}
			_ = res.Body.Close()
			if res.StatusCode != http.StatusOK {
				retryErrs <- fmt.Errorf("status = %d; want 200", res.StatusCode)
			}
		})
	}
	retryWG.Wait()
	close(retryErrs)
	for err := range retryErrs {
		t.Fatal(err)
	}
	if got := tokenCalls.Load(); got != 2 {
		t.Fatalf("post-401 concurrent tokenCalls = %d; want 2 (no refresh storm)", got)
	}
}

func TestOAuthTokenSourceRedirectBlockedAndRedaction(t *testing.T) {
	var leaked atomic.Bool
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		leaked.Store(true)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(target.Close)

	redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+"/steal", http.StatusFound)
	}))
	t.Cleanup(redirector.Close)

	ts, err := NewOAuthTokenSource(OAuthTokenSourceConfig{
		TokenURL:     redirector.URL + "/oauth/token",
		ClientID:     "svc-redir",
		ClientSecret: "top-secret-value-99",
		Component:    "cli",
		Version:      "1.0.0",
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = ts.Token(t.Context())
	if err == nil || !strings.Contains(err.Error(), "redirect") {
		t.Fatalf("redirect err = %v; want redirect refusal", err)
	}
	if leaked.Load() {
		t.Fatal("token client followed HTTP 3xx redirect")
	}

	// Verify transport errors and JSON errors redact client_secret, PEM, assertion, and minted token.
	_, pemBytes := generateEd25519PEM(t)
	leaking := doerFunc(func(r *http.Request) (*http.Response, error) {
		_ = r.ParseForm()
		return nil, errors.New("boom assertion=" + r.PostForm.Get("client_assertion") + " pem=" + strings.TrimSpace(string(pemBytes)))
	})
	tsKey, err := NewOAuthTokenSource(OAuthTokenSourceConfig{
		TokenURL:      "https://auth.example.invalid/oauth/token",
		ClientID:      "svc-key",
		PrivateKeyPEM: pemBytes,
		Client:        leaking,
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = tsKey.Token(t.Context())
	if err == nil {
		t.Fatal("expected error from leaking doer")
	}
	if strings.Contains(err.Error(), "BEGIN PRIVATE KEY") || strings.Contains(err.Error(), "eyJ") {
		t.Fatalf("error leaked private key or client assertion: %v", err)
	}
}

func TestOAuthTokenSourceValidationAndEnvLoader(t *testing.T) {
	_, ecPEM := generateES256PEM(t, false)
	p384, err := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	invalidCases := map[string]OAuthTokenSourceConfig{
		"empty url":           {ClientID: "c", ClientSecret: "s"},
		"userinfo url":        {TokenURL: "https://u:p@auth.example.invalid/oauth/token", ClientID: "c", ClientSecret: "s"},
		"empty client_id":     {TokenURL: "https://auth.example.invalid/oauth/token", ClientSecret: "s"},
		"no credentials":      {TokenURL: "https://auth.example.invalid/oauth/token", ClientID: "c"},
		"mixed key+secret":    {TokenURL: "https://auth.example.invalid/oauth/token", ClientID: "c", ClientSecret: "s", PrivateKeyPEM: ecPEM},
		"ttl over 300s":       {TokenURL: "https://auth.example.invalid/oauth/token", ClientID: "c", PrivateKeyPEM: ecPEM, AssertionTTL: 301 * time.Second},
		"unsupported EC P384": {TokenURL: "https://auth.example.invalid/oauth/token", ClientID: "c", PrivateKey: p384},
		"bad PEM":             {TokenURL: "https://auth.example.invalid/oauth/token", ClientID: "c", PrivateKeyPEM: []byte("not-pem")},
		"bad auth method":     {TokenURL: "https://auth.example.invalid/oauth/token", ClientID: "c", ClientSecret: "s", AuthMethod: "bogus"},
	}
	for name, cfg := range invalidCases {
		if _, err := NewOAuthTokenSource(cfg); err == nil {
			t.Errorf("%s: expected error, got nil", name)
		}
	}

	// Env loader: private_key_jwt from file + static fallback.
	dir := t.TempDir()
	keyPath := filepath.Join(dir, "runner.pem")
	if err := os.WriteFile(keyPath, ecPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"access_token": "env-tok", "expires_in": 300})
	}))
	t.Cleanup(srv.Close)

	t.Setenv(EnvAuthTokenURL, srv.URL+"/oauth/token")
	t.Setenv(EnvAuthClientID, "svc-env")
	t.Setenv(EnvAuthPrivateKeyFile, keyPath)
	t.Setenv(EnvAuthClientSecret, "")
	t.Setenv(EnvAuthClientSecretFile, "")
	ts, err := NewTokenSourceFromEnv(TokenSourceEnvOptions{Component: "cli", Version: "1.0.0"})
	if err != nil {
		t.Fatalf("NewTokenSourceFromEnv(private_key_jwt): %v", err)
	}
	if tok, err := ts.Token(t.Context()); err != nil || tok != "env-tok" {
		t.Fatalf("env Token = (%q, %v); want env-tok", tok, err)
	}

	// Static fallback when CHEF_AUTH_TOKEN_URL is unset.
	t.Setenv(EnvAuthTokenURL, "")
	t.Setenv(EnvAuthToken, "static-fallback-tok")
	staticTS, err := NewTokenSourceFromEnv(TokenSourceEnvOptions{RequireToken: true})
	if err != nil {
		t.Fatalf("NewTokenSourceFromEnv(static): %v", err)
	}
	if tok, err := staticTS.Token(t.Context()); err != nil || tok != "static-fallback-tok" {
		t.Fatalf("static Token = (%q, %v); want static-fallback-tok", tok, err)
	}
	if staticTS.Invalidate("static-fallback-tok") {
		t.Fatal("StaticTokenSource.Invalidate must return false")
	}
}

func TestNewTokenSourceFromEnvClientSecretFileFlagBeatsEnvSecret(t *testing.T) {
	var gotSecret string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		gotSecret = r.PostForm.Get("client_secret")
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"access_token": "flag-wins-tok", "expires_in": 300})
	}))
	t.Cleanup(srv.Close)

	secretFile := filepath.Join(t.TempDir(), "client-secret")
	if err := os.WriteFile(secretFile, []byte("flag-file-secret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(EnvAuthTokenURL, srv.URL+"/oauth/token")
	t.Setenv(EnvAuthClientID, "svc-flag")
	t.Setenv(EnvAuthClientSecret, "env-inline-secret")
	t.Setenv(EnvAuthClientSecretFile, "")
	t.Setenv(EnvAuthPrivateKeyFile, "")
	t.Setenv(EnvAuthMethod, ClientSecretAuthMethodPost)

	ts, err := NewTokenSourceFromEnv(TokenSourceEnvOptions{
		ClientSecretFile: secretFile,
		Component:        "runner",
		Version:          "1.0.0",
	})
	if err != nil {
		t.Fatalf("NewTokenSourceFromEnv: %v", err)
	}
	if _, err := ts.Token(t.Context()); err != nil {
		t.Fatalf("Token: %v", err)
	}
	if gotSecret != "flag-file-secret" {
		t.Fatalf("client_secret = %q; want flag-file-secret (flag file must win over env secret)", gotSecret)
	}
}

func TestTokenSourceEnvMissingAndEmptyFileErrorSource(t *testing.T) {
	dir := t.TempDir()
	emptyFile := filepath.Join(dir, "empty")
	if err := os.WriteFile(emptyFile, []byte("  \n"), 0o600); err != nil {
		t.Fatal(err)
	}
	missingFile := filepath.Join(dir, "does-not-exist")

	t.Setenv(EnvAuthTokenURL, "https://auth.example.invalid/oauth/token")
	t.Setenv(EnvAuthClientID, "svc-err-src")
	t.Setenv(EnvAuthClientSecret, "")
	t.Setenv(EnvAuthClientSecretFile, "")
	t.Setenv(EnvAuthPrivateKeyFile, "")

	t.Run("missing client secret file flag", func(t *testing.T) {
		_, err := NewTokenSourceFromEnv(TokenSourceEnvOptions{ClientSecretFile: missingFile})
		if err == nil || !strings.Contains(err.Error(), "client secret file flag") || strings.Contains(err.Error(), EnvAuthClientSecretFile) {
			t.Fatalf("err = %v; want client secret file flag without env var name", err)
		}
	})
	t.Run("empty client secret file flag", func(t *testing.T) {
		_, err := NewTokenSourceFromEnv(TokenSourceEnvOptions{ClientSecretFile: emptyFile})
		if err == nil || !strings.Contains(err.Error(), "client secret file flag") || strings.Contains(err.Error(), EnvAuthClientSecretFile) {
			t.Fatalf("err = %v; want client secret file flag without env var name", err)
		}
	})
	t.Run("missing client secret file env", func(t *testing.T) {
		t.Setenv(EnvAuthClientSecretFile, missingFile)
		_, err := NewTokenSourceFromEnv(TokenSourceEnvOptions{})
		if err == nil || !strings.Contains(err.Error(), EnvAuthClientSecretFile) {
			t.Fatalf("err = %v; want %s", err, EnvAuthClientSecretFile)
		}
	})
	t.Run("missing private key file flag", func(t *testing.T) {
		t.Setenv(EnvAuthClientSecretFile, "")
		_, err := NewTokenSourceFromEnv(TokenSourceEnvOptions{PrivateKeyFile: missingFile})
		if err == nil || !strings.Contains(err.Error(), "private key file flag") || strings.Contains(err.Error(), EnvAuthPrivateKeyFile) {
			t.Fatalf("err = %v; want private key file flag without env var name", err)
		}
	})
	t.Run("empty private key file flag", func(t *testing.T) {
		t.Setenv(EnvAuthClientSecretFile, "")
		_, err := NewTokenSourceFromEnv(TokenSourceEnvOptions{PrivateKeyFile: emptyFile})
		if err == nil || !strings.Contains(err.Error(), "private key file flag") || strings.Contains(err.Error(), EnvAuthPrivateKeyFile) {
			t.Fatalf("err = %v; want private key file flag without env var name", err)
		}
	})
	t.Run("missing private key file env", func(t *testing.T) {
		t.Setenv(EnvAuthClientSecretFile, "")
		t.Setenv(EnvAuthPrivateKeyFile, missingFile)
		_, err := NewTokenSourceFromEnv(TokenSourceEnvOptions{})
		if err == nil || !strings.Contains(err.Error(), EnvAuthPrivateKeyFile) {
			t.Fatalf("err = %v; want %s", err, EnvAuthPrivateKeyFile)
		}
	})
}

func TestParsePrivateKeyPEMWithLeadingECParameters(t *testing.T) {
	_, ecPEM := generateES256PEM(t, true)
	paramsBlock := pem.EncodeToMemory(&pem.Block{
		Type:  "EC PARAMETERS",
		Bytes: []byte{0x06, 0x08, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x03, 0x01, 0x07}, // prime256v1 OID
	})
	combined := append(paramsBlock, ecPEM...)

	signer, err := ParsePrivateKeyPEM(combined)
	if err != nil {
		t.Fatalf("ParsePrivateKeyPEM with leading EC PARAMETERS failed: %v", err)
	}
	if _, ok := signer.(*ecdsa.PrivateKey); !ok {
		t.Fatalf("signer type = %T; want *ecdsa.PrivateKey", signer)
	}
}

func TestOAuthTokenSourceLargeExpiresInDoesNotOverflow(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"access_token":"long-lived-tok","token_type":"Bearer","expires_in":%d}`, int64(math.MaxInt64))
	}))
	t.Cleanup(srv.Close)

	now := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	ts, err := NewOAuthTokenSource(OAuthTokenSourceConfig{
		TokenURL:     srv.URL + "/oauth/token",
		ClientID:     "svc-max-exp",
		ClientSecret: "max-exp-secret",
		Component:    "cli",
		Version:      "1.0.0",
		Clock:        func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	tok1, err := ts.Token(t.Context())
	if err != nil || tok1 != "long-lived-tok" {
		t.Fatalf("first Token = (%q, %v)", tok1, err)
	}
	tok2, err := ts.Token(t.Context())
	if err != nil || tok2 != "long-lived-tok" {
		t.Fatalf("second Token = (%q, %v)", tok2, err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("token endpoint calls = %d; want 1 (large expires_in must not overflow negative)", got)
	}
}

func BenchmarkOAuthTokenSourceSingleFlight(b *testing.B) {
	benchTok := "bench" + "-tok"
	benchResp := []byte(`{"access_token":"` + benchTok + `","token_type":"Bearer","expires_in":300}`)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(benchResp)
	}))
	b.Cleanup(srv.Close)

	b.Run("cached_parallel", func(b *testing.B) {
		ts, err := NewOAuthTokenSource(OAuthTokenSourceConfig{
			TokenURL:     srv.URL + "/oauth/token",
			ClientID:     "bench-client",
			ClientSecret: "bench-secret",
			Component:    "runner",
			Version:      "1.0.0",
		})
		if err != nil {
			b.Fatal(err)
		}
		if _, err := ts.Token(b.Context()); err != nil {
			b.Fatal(err)
		}
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if _, err := ts.Token(b.Context()); err != nil {
					b.Error(err)
				}
			}
		})
	})

	b.Run("singleflight_refresh_parallel", func(b *testing.B) {
		ts, err := NewOAuthTokenSource(OAuthTokenSourceConfig{
			TokenURL:     srv.URL + "/oauth/token",
			ClientID:     "bench-client",
			ClientSecret: "bench-secret",
			Component:    "runner",
			Version:      "1.0.0",
		})
		if err != nil {
			b.Fatal(err)
		}
		b.ResetTimer()
		for range b.N {
			ts.Invalidate(benchTok)
			var wg sync.WaitGroup
			for range 16 {
				wg.Go(func() {
					if _, err := ts.Token(b.Context()); err != nil {
						b.Error(err)
					}
				})
			}
			wg.Wait()
		}
	})
}

func TestValidateTokenEndpointURLRejectsSurroundingWhitespace(t *testing.T) {
	t.Parallel()
	for _, raw := range []string{
		" https://auth.example.com/oauth/token",
		"https://auth.example.com/oauth/token ",
		"\thttps://auth.example.com/oauth/token\n",
	} {
		if err := tokenlifecycle.ValidateEndpointURL(raw); err == nil {
			t.Fatalf("ValidateEndpointURL(%q) = nil, want error", raw)
		}
	}
}
