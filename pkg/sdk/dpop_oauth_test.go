package sdk_test

import (
	"context"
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
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lestrrat-go/jwx/v4/jwa"
	"github.com/lestrrat-go/jwx/v4/jwk"
	"github.com/lestrrat-go/jwx/v4/jws"
	"github.com/lestrrat-go/jwx/v4/jwt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	pkgauth "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/sdk"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/sdk/control"
)

type testAuthFixture struct {
	issuer     string
	audience   string
	kid        string
	issuerKey  ed25519.PrivateKey
	issuerPub  ed25519.PublicKey
	dpopKey    *ecdsa.PrivateKey
	dpopJKT    string
	jwksServer *httptest.Server
	authn      auth.Authenticator
}

func newTestAuthFixture(t *testing.T) *testAuthFixture {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate issuer key: %v", err)
	}
	dpopKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate dpop key: %v", err)
	}
	jkt, err := pkgauth.JWKThumbprint(dpopKey.Public())
	if err != nil {
		t.Fatalf("compute dpop jkt: %v", err)
	}

	const (
		issuer   = "https://issuer.orchestra.test"
		audience = "orchestra-control"
		kid      = "kid-1"
	)

	key, err := jwk.Import[jwk.Key](pub)
	if err != nil {
		t.Fatalf("import jwk: %v", err)
	}
	_ = key.Set(jwk.KeyIDKey, kid)
	_ = key.Set(jwk.AlgorithmKey, jwa.EdDSA())
	set := jwk.NewSet()
	if err := set.AddKey(key); err != nil {
		t.Fatalf("add jwk: %v", err)
	}
	jwksBytes, err := json.Marshal(set)
	if err != nil {
		t.Fatalf("marshal jwks: %v", err)
	}

	jwksSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(jwksBytes)
	}))
	t.Cleanup(jwksSrv.Close)

	src, err := auth.NewHTTPJWKSSource(auth.HTTPJWKSSource{
		URL:              jwksSrv.URL,
		Client:           jwksSrv.Client(),
		Timeout:          5 * time.Second,
		MaxDocumentBytes: 64 << 10,
		MaxKeys:          16,
	})
	if err != nil {
		t.Fatalf("NewHTTPJWKSSource: %v", err)
	}
	verifier, err := auth.NewVerifier(src, auth.VerifierConfig{
		Issuer:             issuer,
		Audience:           audience,
		MaxTokenTTL:        time.Hour,
		MinRefreshInterval: time.Second,
	})
	if err != nil {
		t.Fatalf("NewVerifier: %v", err)
	}
	replay, err := auth.NewDPoPReplayCache(64, 5*time.Minute, time.Now)
	if err != nil {
		t.Fatalf("NewDPoPReplayCache: %v", err)
	}
	dpopV, err := auth.NewDPoPVerifier(auth.DPoPVerifierConfig{
		ClockSkew:   time.Minute,
		ReplayStore: replay,
	})
	if err != nil {
		t.Fatalf("NewDPoPVerifier: %v", err)
	}
	authn, err := auth.NewIntrospectingAuthenticator(nil, verifier, auth.WithDPoPVerifier(dpopV))
	if err != nil {
		t.Fatalf("NewIntrospectingAuthenticator: %v", err)
	}
	return &testAuthFixture{
		issuer:     issuer,
		audience:   audience,
		kid:        kid,
		issuerKey:  priv,
		issuerPub:  pub,
		dpopKey:    dpopKey,
		dpopJKT:    jkt,
		jwksServer: jwksSrv,
		authn:      authn,
	}
}

func (f *testAuthFixture) mintJWT(t *testing.T, jkt string) string {
	t.Helper()
	now := time.Now().UTC()
	b := jwt.NewBuilder().
		Subject("svc-sdk-test").
		Issuer(f.issuer).
		Audience([]string{f.audience}).
		IssuedAt(now.Add(-5 * time.Second)).
		Expiration(now.Add(15 * time.Minute))
	if jkt != "" {
		b = b.Claim("cnf", map[string]any{"jkt": jkt})
	}
	tok, err := b.Build()
	if err != nil {
		t.Fatalf("build jwt: %v", err)
	}
	hdrs := jws.NewHeaders()
	_ = hdrs.Set(jws.KeyIDKey, f.kid)
	signed, err := jwt.Sign(tok, jwt.WithKey(jwa.EdDSA(), f.issuerKey, jws.WithProtectedHeaders(hdrs)))
	if err != nil {
		t.Fatalf("sign jwt: %v", err)
	}
	return string(signed)
}

func encodeECKeyPEM(t *testing.T, key *ecdsa.PrivateKey) []byte {
	t.Helper()
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatalf("marshal pkcs8: %v", err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
}

func extractJWTNonce(rawJWT string) string {
	parts := strings.Split(rawJWT, ".")
	if len(parts) != 3 {
		return ""
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return ""
	}
	var claims struct {
		Nonce string `json:"nonce"`
	}
	if err := json.Unmarshal(payload, &claims); err != nil {
		return ""
	}
	return claims.Nonce
}

func TestSDKDPoPAuthAndSchemeParity(t *testing.T) {
	fix := newTestAuthFixture(t)
	boundToken := fix.mintJWT(t, fix.dpopJKT)

	tokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("DPoP") == "" {
			http.Error(w, `{"error":"invalid_dpop_proof"}`, http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token": boundToken,
			"token_type":   "DPoP",
			"expires_in":   600,
		})
	}))
	defer tokenSrv.Close()

	apiSrv := httptest.NewServer(auth.RequireAuthentication(fix.authn, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"items":[]}`))
	})))
	defer apiSrv.Close()

	// 1. Bearer client presenting a cnf.jkt-bound token fails with 401 dpop_required.
	bearerClient, err := sdk.NewControlClient(sdk.Config{
		ServerURL: apiSrv.URL,
		TokenProvider: func(context.Context) (string, error) {
			return boundToken, nil
		},
	})
	if err != nil {
		t.Fatalf("NewControlClient(bearer): %v", err)
	}
	bearerResp, err := bearerClient.ListPoolWithResponse(context.Background(), nil)
	if err != nil {
		t.Fatalf("bearer ListPool: %v", err)
	}
	if bearerResp.StatusCode() != http.StatusUnauthorized || !strings.Contains(string(bearerResp.Body), "dpop_required") {
		t.Fatalf("expected 401 dpop_required for bearer bound token, got %d: %s", bearerResp.StatusCode(), string(bearerResp.Body))
	}

	// 2. OAuth DPoP client succeeds against enforceSchemeParity middleware.
	dpopClient, err := sdk.NewControlClient(sdk.Config{
		ServerURL: apiSrv.URL,
		Component: "sdk-test",
		Version:   "1.0.0",
		OAuth: &sdk.DPoPAuthConfig{
			TokenURL:     tokenSrv.URL,
			ClientID:     "sdk-client",
			ClientSecret: "sdk-secret",
			DPoPKey:      fix.dpopKey,
		},
	})
	if err != nil {
		t.Fatalf("NewControlClient(dpop): %v", err)
	}
	dpopResp, err := dpopClient.ListPoolWithResponse(context.Background(), nil)
	if err != nil {
		t.Fatalf("dpop ListPool: %v", err)
	}
	if dpopResp.StatusCode() != http.StatusOK {
		t.Fatalf("expected 200 OK for DPoP client, got %d: %s", dpopResp.StatusCode(), string(dpopResp.Body))
	}
}

func TestSDKDPoPNonceRetryWithBodyAndBearerFallback(t *testing.T) {
	fix := newTestAuthFixture(t)
	boundToken := fix.mintJWT(t, fix.dpopJKT)
	unboundToken := fix.mintJWT(t, "")
	const expectedNonce = "server-nonce-42"

	tokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Header.Get("DPoP") != "" {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token": boundToken,
				"token_type":   "DPoP",
				"expires_in":   600,
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token": unboundToken,
			"token_type":   "Bearer",
			"expires_in":   600,
		})
	}))
	defer tokenSrv.Close()

	var attempts atomic.Int32
	var seenBody string
	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.Header.Get("Authorization"), "DPoP ") {
			body, _ := io.ReadAll(r.Body)
			if attempts.Add(1) == 1 {
				w.Header().Set("WWW-Authenticate", `DPoP algs="ES256 EdDSA", error="use_dpop_nonce"`)
				w.Header().Set("DPoP-Nonce", expectedNonce)
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			gotNonce := extractJWTNonce(r.Header.Get("DPoP"))
			if gotNonce != expectedNonce {
				http.Error(w, "wrong nonce", http.StatusUnauthorized)
				return
			}
			seenBody = string(body)
		}
		auth.RequireAuthentication(fix.authn, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"id":"pool_1"}`))
		})).ServeHTTP(w, r)
	}))
	defer apiSrv.Close()

	// Write DPoP key to temp file to also exercise DPoPKeyFile loading.
	keyFile := filepath.Join(t.TempDir(), "dpop.pem")
	if err := os.WriteFile(keyFile, encodeECKeyPEM(t, fix.dpopKey), 0o600); err != nil {
		t.Fatalf("write dpop key file: %v", err)
	}
	secretFile := filepath.Join(t.TempDir(), "secret.txt")
	if err := os.WriteFile(secretFile, []byte("file-client-secret\n"), 0o600); err != nil {
		t.Fatalf("write secret file: %v", err)
	}

	dpopClient, err := sdk.NewControlClient(sdk.Config{
		ServerURL: apiSrv.URL,
		OAuth: &sdk.DPoPAuthConfig{
			TokenURL:         tokenSrv.URL,
			ClientID:         "sdk-client",
			ClientSecretFile: secretFile,
			DPoPKeyFile:      keyFile,
		},
	})
	if err != nil {
		t.Fatalf("NewControlClient(dpop file): %v", err)
	}
	resp, err := dpopClient.CreatePoolWithBodyWithResponse(context.Background(), nil, "application/json", strings.NewReader(`{"name":"alpha"}`))
	if err != nil {
		t.Fatalf("CreatePoolWithBody: %v", err)
	}
	if resp.StatusCode() != http.StatusOK {
		t.Fatalf("expected 200 after nonce retry, got %d: %s", resp.StatusCode(), string(resp.Body))
	}
	if attempts.Load() != 2 {
		t.Fatalf("expected 2 attempts (initial + nonce retry), got %d", attempts.Load())
	}
	if seenBody != `{"name":"alpha"}` {
		t.Fatalf("expected preserved request body on retry, got %q", seenBody)
	}

	// OAuth without DPoPKey falls back cleanly to Bearer.
	bearerOAuth, err := sdk.NewControlClient(sdk.Config{
		ServerURL: apiSrv.URL,
		OAuth: &sdk.DPoPAuthConfig{
			TokenURL:     tokenSrv.URL,
			ClientID:     "sdk-client",
			ClientSecret: "sdk-secret",
		},
	})
	if err != nil {
		t.Fatalf("NewControlClient(oauth bearer): %v", err)
	}
	bResp, err := bearerOAuth.ListPoolWithResponse(context.Background(), &control.ListPoolParams{})
	if err != nil {
		t.Fatalf("oauth bearer ListPool: %v", err)
	}
	if bResp.StatusCode() != http.StatusOK {
		t.Fatalf("expected 200 for oauth bearer fallback, got %d", bResp.StatusCode())
	}
}

type leakingRoundTripper struct{}

func (leakingRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) {
	return nil, errors.New("boom auth=" + r.Header.Get("Authorization") + " dpop=" + r.Header.Get("DPoP"))
}

func TestSDKRedactsTokenAndDPoPProofOnTransportError(t *testing.T) {
	dpopKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate dpop key: %v", err)
	}
	const secretTok = "super-secret-dpop-access-token-999"
	tokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token": secretTok,
			"token_type":   "DPoP",
			"expires_in":   600,
		})
	}))
	defer tokenSrv.Close()

	client, err := sdk.NewControlClient(sdk.Config{
		ServerURL:  "https://orchestra.example.test",
		HTTPClient: &http.Client{Transport: leakingRoundTripper{}},
		OAuth: &sdk.DPoPAuthConfig{
			TokenURL:     tokenSrv.URL,
			ClientID:     "sdk-client",
			ClientSecret: "sdk-secret",
			DPoPKey:      dpopKey,
			HTTPClient:   tokenSrv.Client(),
		},
	})
	if err != nil {
		t.Fatalf("NewControlClient: %v", err)
	}
	_, err = client.ListPool(context.Background(), nil)
	if err == nil {
		t.Fatal("expected transport error")
	}
	msg := err.Error()
	if strings.Contains(msg, secretTok) {
		t.Fatalf("error leaked access token: %s", msg)
	}
	if strings.Contains(msg, "eyJ") {
		t.Fatalf("error leaked DPoP proof JWT: %s", msg)
	}
}

func TestSDKConfigValidationErrors(t *testing.T) {
	dpopKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	emptyFile := filepath.Join(t.TempDir(), "empty")
	_ = os.WriteFile(emptyFile, []byte("   \n"), 0o600)

	cases := []struct {
		name string
		cfg  sdk.Config
	}{
		{
			name: "mutually exclusive OAuth and TokenProvider",
			cfg: sdk.Config{
				ServerURL:     "https://orchestra.example.test",
				TokenProvider: func(context.Context) (string, error) { return "tok", nil },
				OAuth:         &sdk.DPoPAuthConfig{TokenURL: "https://auth.test/oauth/token", ClientID: "c", ClientSecret: "s"},
			},
		},
		{
			name: "ClientSecret and ClientSecretFile both set",
			cfg: sdk.Config{
				ServerURL: "https://orchestra.example.test",
				OAuth:     &sdk.DPoPAuthConfig{TokenURL: "https://auth.test/oauth/token", ClientID: "c", ClientSecret: "s", ClientSecretFile: emptyFile},
			},
		},
		{
			name: "empty ClientSecretFile",
			cfg: sdk.Config{
				ServerURL: "https://orchestra.example.test",
				OAuth:     &sdk.DPoPAuthConfig{TokenURL: "https://auth.test/oauth/token", ClientID: "c", ClientSecretFile: emptyFile},
			},
		},
		{
			name: "missing ClientSecretFile",
			cfg: sdk.Config{
				ServerURL: "https://orchestra.example.test",
				OAuth:     &sdk.DPoPAuthConfig{TokenURL: "https://auth.test/oauth/token", ClientID: "c", ClientSecretFile: filepath.Join(t.TempDir(), "missing")},
			},
		},
		{
			name: "DPoPKey and DPoPKeyFile both set",
			cfg: sdk.Config{
				ServerURL: "https://orchestra.example.test",
				OAuth:     &sdk.DPoPAuthConfig{TokenURL: "https://auth.test/oauth/token", ClientID: "c", ClientSecret: "s", DPoPKey: crypto.Signer(dpopKey), DPoPKeyFile: emptyFile},
			},
		},
		{
			name: "empty DPoPKeyFile",
			cfg: sdk.Config{
				ServerURL: "https://orchestra.example.test",
				OAuth:     &sdk.DPoPAuthConfig{TokenURL: "https://auth.test/oauth/token", ClientID: "c", ClientSecret: "s", DPoPKeyFile: emptyFile},
			},
		},
		{
			name: "missing PrivateKeyFile",
			cfg: sdk.Config{
				ServerURL: "https://orchestra.example.test",
				OAuth:     &sdk.DPoPAuthConfig{TokenURL: "https://auth.test/oauth/token", ClientID: "c", PrivateKeyFile: filepath.Join(t.TempDir(), "missing.pem")},
			},
		},
		{
			name: "invalid OAuth config missing TokenURL",
			cfg: sdk.Config{
				ServerURL: "https://orchestra.example.test",
				OAuth:     &sdk.DPoPAuthConfig{ClientID: "c", ClientSecret: "s"},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := sdk.NewControlClient(tc.cfg); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}
