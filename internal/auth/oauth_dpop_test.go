package auth

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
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

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth/dpopfast"
	"github.com/lestrrat-go/jwx/v4/jwa"

	pkgauth "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
)

var _ pkgauth.DPoPResourceNonceStore = (*SessionTokenSource)(nil)

func writeTempDPoPKeyPEM(t *testing.T, key crypto.Signer) string {
	t.Helper()
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
	p := filepath.Join(t.TempDir(), "dpop.pem")
	if err := os.WriteFile(p, pemBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestDPoPKeyRoundTripAndResolveLoginSigner(t *testing.T) {
	key, err := GenerateDPoPKey()
	if err != nil {
		t.Fatalf("GenerateDPoPKey: %v", err)
	}
	encoded, err := EncodeDPoPPrivateKey(key)
	if err != nil {
		t.Fatalf("EncodeDPoPPrivateKey: %v", err)
	}
	if len(encoded) > 256 {
		t.Fatalf("encoded P-256 PKCS#8 key unexpectedly large (%d bytes)", len(encoded))
	}
	decoded, err := DecodeDPoPPrivateKey(encoded)
	if err != nil {
		t.Fatalf("DecodeDPoPPrivateKey: %v", err)
	}
	wantJKT, _ := pkgauth.JWKThumbprint(key.Public())
	gotJKT, _ := pkgauth.JWKThumbprint(decoded.Public())
	if gotJKT != wantJKT {
		t.Fatalf("decoded JKT = %q; want %q", gotJKT, wantJKT)
	}

	if _, err := DecodeDPoPPrivateKey("not-valid-base64!!!"); err == nil {
		t.Fatal("expected error for invalid base64 key")
	}

	t.Setenv(pkgauth.EnvAuthDPoPKeyFile, "")
	s, src, err := ResolveLoginDPoPSigner("", false)
	if err != nil || s == nil || src != DPoPKeySourceSession {
		t.Fatalf("default ResolveLoginDPoPSigner = (%v, %q, %v); want (non-nil, session, nil)", s, src, err)
	}

	pemPath := writeTempDPoPKeyPEM(t, key)
	t.Setenv(pkgauth.EnvAuthDPoPKeyFile, pemPath)
	s, src, err = ResolveLoginDPoPSigner("", true)
	if err != nil || s != nil || src != "" {
		t.Fatalf("--no-dpop ResolveLoginDPoPSigner = (%v, %q, %v); want (nil, \"\", nil)", s, src, err)
	}

	if _, _, err := ResolveLoginDPoPSigner(pemPath, true); err == nil {
		t.Fatal("expected error when combining --no-dpop and --dpop-key-file")
	}

	s, src, err = ResolveLoginDPoPSigner("", false)
	if err != nil || src != DPoPKeySourceFile {
		t.Fatalf("env file ResolveLoginDPoPSigner = (%v, %q, %v); want (non-nil, file, nil)", s, src, err)
	}
	envJKT, _ := pkgauth.JWKThumbprint(s.Public())
	if envJKT != wantJKT {
		t.Fatalf("env key JKT = %q; want %q", envJKT, wantJKT)
	}
}

func verifyTokenEndpointDPoPProof(proof, expectedHTU, expectedJKT, expectedNonce string) error {
	hdrB64, payloadB64, sigB64, signingInput, ok := dpopfast.SplitCompactJWS(proof)
	if !ok {
		return fmt.Errorf("%w: proof must be a compact JWS", ErrInvalidDPoPProof)
	}
	jkt, err := dpopfast.VerifyHeaderAndSignature(hdrB64, sigB64, signingInput)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidDPoPProof, err)
	}
	if jkt != expectedJKT {
		return fmt.Errorf("jkt=%q want=%q", jkt, expectedJKT)
	}
	var scratch [512]byte
	payloadBytes, err := dpopfast.DecodeBase64RawURL(payloadB64, scratch[:])
	if err != nil {
		return err
	}
	var claims struct {
		HTM   string `json:"htm"`
		HTU   string `json:"htu"`
		Nonce string `json:"nonce"`
	}
	if err := json.Unmarshal(payloadBytes, &claims); err != nil {
		return err
	}
	if claims.HTM != http.MethodPost || claims.HTU != expectedHTU {
		return fmt.Errorf("htm=%q htu=%q want POST %q", claims.HTM, claims.HTU, expectedHTU)
	}
	if expectedNonce != "" && claims.Nonce != expectedNonce {
		return fmt.Errorf("nonce=%q want=%q", claims.Nonce, expectedNonce)
	}
	return nil
}

func newDPoPTokenAuthServer(
	t *testing.T,
	wantJKT, tok1, tok2 string,
	tokenAttempts *atomic.Int32,
) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/oauth/token" || r.Method != http.MethodPost {
			http.NotFound(w, r)
			return
		}
		proof := r.Header.Get("DPoP")
		if proof == "" {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"invalid_dpop_proof"}`))
			return
		}
		_ = r.ParseForm()
		grantType := r.PostForm.Get("grant_type")
		attempt := tokenAttempts.Add(1)

		wantNonce := ""
		switch attempt {
		case 2:
			wantNonce = "as-nonce-authorization_code-1"
		case 4:
			wantNonce = "as-nonce-refresh_token-3"
		}
		expectedHTU := "http://" + r.Host + "/oauth/token"
		if verifyErr := verifyTokenEndpointDPoPProof(proof, expectedHTU, wantJKT, wantNonce); verifyErr != nil {
			t.Errorf("token endpoint DPoP verify failed (grant=%s attempt=%d): %v", grantType, attempt, verifyErr)
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"invalid_dpop_proof"}`))
			return
		}

		if (grantType == "authorization_code" && attempt == 1) || (grantType == "refresh_token" && attempt == 3) {
			w.Header().Set("DPoP-Nonce", fmt.Sprintf("as-nonce-%s-%d", grantType, attempt))
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"use_dpop_nonce"}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		tok := tok1
		refresh := "refresh-tok-1"
		expires := 60
		if grantType == "refresh_token" {
			tok = tok2
			refresh = "refresh-tok-2"
			expires = 600
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token":  tok,
			"refresh_token": refresh,
			"token_type":    "DPoP",
			"expires_in":    expires,
			"scope":         "control:read",
		})
	}))
	t.Cleanup(srv.Close)
	return srv
}

func newRealDPoPMiddlewareServer(t *testing.T, nowFn func() time.Time, gotJKT *string) *httptest.Server {
	t.Helper()
	jwks := newJWKS(t, makeSet(t, testPublic, jwa.EdDSA(), testKID))
	verifier := newTestVerifier(t, newSource(t, jwks.URL))
	replayCache, err := NewDPoPReplayCache(64, 5*time.Minute, nowFn)
	if err != nil {
		t.Fatal(err)
	}
	apiDPoPV, err := NewDPoPVerifier(DPoPVerifierConfig{
		ClockSkew:   time.Minute,
		ReplayStore: replayCache,
		Now:         nowFn,
	})
	if err != nil {
		t.Fatal(err)
	}
	authn, err := NewIntrospectingAuthenticator(nil, verifier, WithDPoPVerifier(apiDPoPV))
	if err != nil {
		t.Fatal(err)
	}
	apiSrv := httptest.NewServer(RequireAuthentication(authn, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p, ok := PrincipalFromContext(r.Context())
		if !ok {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		*gotJKT = p.ConfirmationJKT
		w.WriteHeader(http.StatusOK)
	})))
	t.Cleanup(apiSrv.Close)
	return apiSrv
}

func callDPoPAPI(t *testing.T, ts pkgauth.TokenSource, apiSrv *httptest.Server) int {
	t.Helper()
	res, _, err := pkgauth.DoWithAuthRetry(context.Background(), ts, func(token string) (*http.Request, error) {
		req, reqErr := http.NewRequestWithContext(context.Background(), http.MethodGet, apiSrv.URL+"/v1/control/pools", nil)
		if reqErr != nil {
			return nil, reqErr
		}
		req.Header.Set("Authorization", "Bearer "+token)
		return req, nil
	}, apiSrv.Client().Do)
	if err != nil {
		t.Fatalf("DoWithAuthRetry: %v", err)
	}
	_ = res.Body.Close()
	return res.StatusCode
}

func TestLoginPKCEWithDPoPAndNonceRetryAndMiddlewareE2E(t *testing.T) {
	key, err := GenerateDPoPKey()
	if err != nil {
		t.Fatal(err)
	}
	wantJKT, _ := pkgauth.JWKThumbprint(key.Public())
	fixedNow := testNow
	var tokenAttempts atomic.Int32
	var gotAuthorizeJKT string

	boundAccessTok1 := signBoundJWT(t, validClaims(), wantJKT)
	boundAccessTok2 := signBoundJWT(t, claimSet{
		sub: "user-operator-2", iss: testIssuer, aud: []string{testAudience},
		iat: fixedNow.Add(-time.Minute), exp: fixedNow.Add(5 * time.Minute), scope: "control:read",
	}, wantJKT)

	authSrv := newDPoPTokenAuthServer(t, wantJKT, boundAccessTok1, boundAccessTok2, &tokenAttempts)
	creds, err := LoginPKCE(context.Background(), InteractiveOAuthConfig{
		Issuer: authSrv.URL, ClientID: "chef-cli", Resource: testAudience, Scope: "control:read",
		Clock: func() time.Time { return fixedNow }, DPoPSigner: key, DPoPKeySource: DPoPKeySourceSession,
		OnAuthURL: func(authURL string) error {
			u, _ := url.Parse(authURL)
			gotAuthorizeJKT = u.Query().Get("dpop_jkt")
			cbURL := fmt.Sprintf("%s?code=auth-code-dpop&state=%s", u.Query().Get("redirect_uri"), url.QueryEscape(u.Query().Get("state")))
			go func() {
				if resp, getErr := http.Get(cbURL); getErr == nil {
					_ = resp.Body.Close()
				}
			}()
			return nil
		},
	})
	if err != nil {
		t.Fatalf("LoginPKCE: %v", err)
	}
	if gotAuthorizeJKT != wantJKT || creds.TokenType != "DPoP" || creds.DPoPThumbprint != wantJKT || creds.DPoPPrivateKey == "" {
		t.Fatalf("unexpected PKCE DPoP result: authJKT=%q creds=%+v", gotAuthorizeJKT, creds)
	}

	store, err := NewFileCredentialStore(filepath.Join(t.TempDir(), "creds.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Save(context.Background(), authSrv.URL, creds); err != nil {
		t.Fatal(err)
	}

	currentNow := fixedNow
	var clockMu sync.Mutex
	nowFn := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return currentNow
	}

	ts, err := NewSessionTokenSource(SessionTokenSourceConfig{Store: store, Key: authSrv.URL, Clock: nowFn})
	if err != nil {
		t.Fatal(err)
	}
	var gotPrincipalJKT string
	apiSrv := newRealDPoPMiddlewareServer(t, nowFn, &gotPrincipalJKT)

	if status := callDPoPAPI(t, ts, apiSrv); status != http.StatusOK || gotPrincipalJKT != wantJKT {
		t.Fatalf("initial API call: status=%d jkt=%q; want 200 and %q", status, gotPrincipalJKT, wantJKT)
	}
	if gotJKT, jktErr := ts.DPoPThumbprint(); jktErr != nil || gotJKT != wantJKT || ts.TokenType() != "DPoP" {
		t.Fatalf("DPoPThumbprint=(%q,%v) TokenType=%q", gotJKT, jktErr, ts.TokenType())
	}

	proof, err := ts.DPoPProof(http.MethodGet, apiSrv.URL+"/v1/control/pools", boundAccessTok1, "")
	if err != nil {
		t.Fatal(err)
	}
	redacted := ts.Redact("leak key=" + creds.DPoPPrivateKey + " proof=" + proof)
	if strings.Contains(redacted, creds.DPoPPrivateKey) || strings.Contains(redacted, proof) {
		t.Fatalf("SessionTokenSource.Redact failed to scrub key or proof: %q", redacted)
	}

	clockMu.Lock()
	currentNow = fixedNow.Add(2 * time.Minute)
	clockMu.Unlock()

	if status := callDPoPAPI(t, ts, apiSrv); status != http.StatusOK {
		t.Fatalf("refreshed API call status = %d; want 200", status)
	}
	if tokenAttempts.Load() != 4 {
		t.Fatalf("tokenAttempts = %d; want 4", tokenAttempts.Load())
	}
	reloaded, err := store.Load(context.Background(), authSrv.URL)
	if err != nil || reloaded.AccessToken != boundAccessTok2 || reloaded.DPoPPrivateKey != creds.DPoPPrivateKey {
		t.Fatalf("rotated session did not preserve DPoP binding: err=%v creds=%+v", err, reloaded)
	}
}

func TestLoginDeviceWithDPoPAndNonceRetry(t *testing.T) {
	key, err := GenerateDPoPKey()
	if err != nil {
		t.Fatal(err)
	}
	wantJKT, _ := pkgauth.JWKThumbprint(key.Public())
	fixedNow := testNow

	var tokenCalls atomic.Int32
	authSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/oauth/device_authorization":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"device_code":"dev-code-1","user_code":"ABCD-1234","verification_uri":"https://auth.test/device","expires_in":300,"interval":1}`))
		case "/oauth/token":
			if r.Header.Get("DPoP") == "" {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":"invalid_dpop_proof"}`))
				return
			}
			switch tokenCalls.Add(1) {
			case 1:
				w.Header().Set("DPoP-Nonce", "dev-nonce-1")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":"use_dpop_nonce"}`))
			case 2:
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":"authorization_pending"}`))
			default:
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"access_token":"dev-dpop-access","refresh_token":"dev-dpop-refresh","token_type":"DPoP","expires_in":300,"scope":"control:read"}`))
			}
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(authSrv.Close)

	creds, err := LoginDevice(context.Background(), InteractiveOAuthConfig{
		Issuer:        authSrv.URL,
		ClientID:      "chef-cli",
		Clock:         func() time.Time { return fixedNow },
		Sleep:         func(context.Context, time.Duration) error { return nil },
		DPoPSigner:    key,
		DPoPKeySource: DPoPKeySourceSession,
	})
	if err != nil {
		t.Fatalf("LoginDevice: %v", err)
	}
	if creds.TokenType != "DPoP" || creds.DPoPThumbprint != wantJKT || creds.DPoPPrivateKey == "" || tokenCalls.Load() != 3 {
		t.Fatalf("unexpected device creds=%+v calls=%d", creds, tokenCalls.Load())
	}
}

func TestSessionTokenSourceDPoPFailClosedAndBearerCompat(t *testing.T) {
	keyA, _ := GenerateDPoPKey()
	keyB, _ := GenerateDPoPKey()
	jktA, _ := pkgauth.JWKThumbprint(keyA.Public())
	pemA := writeTempDPoPKeyPEM(t, keyA)
	pemB := writeTempDPoPKeyPEM(t, keyB)

	save := func(t *testing.T, creds *SessionCredentials) (*FileCredentialStore, string) {
		t.Helper()
		store, err := NewFileCredentialStore(filepath.Join(t.TempDir(), "creds.json"))
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Save(context.Background(), creds.Issuer, creds); err != nil {
			t.Fatal(err)
		}
		return store, creds.Issuer
	}

	const issuer = "https://auth.example.test"
	future := time.Now().UTC().Add(time.Hour)

	t.Run("missing session private key fails closed", func(t *testing.T) {
		store, key := save(t, &SessionCredentials{
			Issuer: issuer, ClientID: "chef-cli", AccessToken: "tok", TokenType: "DPoP",
			ExpiresAt: future, DPoPThumbprint: jktA, DPoPKeySource: DPoPKeySourceSession,
		})
		ts, _ := NewSessionTokenSource(SessionTokenSourceConfig{Store: store, Key: key})
		if _, err := ts.Token(context.Background()); err == nil || !strings.Contains(err.Error(), "chef-cli login") {
			t.Fatalf("got err=%v; want fail-closed error mentioning chef-cli login", err)
		}
	})

	t.Run("corrupted session private key fails closed", func(t *testing.T) {
		store, key := save(t, &SessionCredentials{
			Issuer: issuer, ClientID: "chef-cli", AccessToken: "tok", TokenType: "DPoP",
			ExpiresAt: future, DPoPPrivateKey: "corrupted-key", DPoPThumbprint: jktA, DPoPKeySource: DPoPKeySourceSession,
		})
		ts, _ := NewSessionTokenSource(SessionTokenSourceConfig{Store: store, Key: key})
		if _, err := ts.Token(context.Background()); err == nil || !strings.Contains(err.Error(), "chef-cli login") {
			t.Fatalf("got err=%v; want fail-closed error mentioning chef-cli login", err)
		}
	})

	t.Run("file key source missing env fails closed", func(t *testing.T) {
		store, key := save(t, &SessionCredentials{
			Issuer: issuer, ClientID: "chef-cli", AccessToken: "tok", TokenType: "DPoP",
			ExpiresAt: future, DPoPThumbprint: jktA, DPoPKeySource: DPoPKeySourceFile,
		})
		ts, _ := NewSessionTokenSource(SessionTokenSourceConfig{Store: store, Key: key})
		if _, err := ts.Token(context.Background()); err == nil || !strings.Contains(err.Error(), pkgauth.EnvAuthDPoPKeyFile) {
			t.Fatalf("got err=%v; want fail-closed error mentioning %s", err, pkgauth.EnvAuthDPoPKeyFile)
		}
	})

	t.Run("file key source mismatched key fails closed", func(t *testing.T) {
		store, key := save(t, &SessionCredentials{
			Issuer: issuer, ClientID: "chef-cli", AccessToken: "tok", TokenType: "DPoP",
			ExpiresAt: future, DPoPThumbprint: jktA, DPoPKeySource: DPoPKeySourceFile,
		})
		ts, _ := NewSessionTokenSource(SessionTokenSourceConfig{Store: store, Key: key, DPoPKeyFile: pemB})
		if _, err := ts.Token(context.Background()); err == nil || !strings.Contains(err.Error(), "thumbprint") {
			t.Fatalf("got err=%v; want thumbprint mismatch error", err)
		}
	})

	t.Run("file key source matching key succeeds", func(t *testing.T) {
		store, key := save(t, &SessionCredentials{
			Issuer: issuer, ClientID: "chef-cli", AccessToken: "tok-file-ok", TokenType: "DPoP",
			ExpiresAt: future, DPoPThumbprint: jktA, DPoPKeySource: DPoPKeySourceFile,
		})
		ts, _ := NewSessionTokenSource(SessionTokenSourceConfig{Store: store, Key: key, DPoPKeyFile: pemA})
		tok, err := ts.Token(context.Background())
		if err != nil || tok != "tok-file-ok" || ts.TokenType() != "DPoP" {
			t.Fatalf("Token()=(%q,%v) type=%q; want tok-file-ok, nil, DPoP", tok, err, ts.TokenType())
		}
	})

	t.Run("legacy bearer session remains backward compatible", func(t *testing.T) {
		store, key := save(t, &SessionCredentials{
			Issuer: issuer, ClientID: "chef-cli", AccessToken: "legacy-bearer-tok", TokenType: "Bearer",
			ExpiresAt: future,
		})
		ts, _ := NewSessionTokenSource(SessionTokenSourceConfig{Store: store, Key: key})
		tok, err := ts.Token(context.Background())
		if err != nil || tok != "legacy-bearer-tok" || ts.TokenType() != "Bearer" {
			t.Fatalf("Token()=(%q,%v) type=%q; want legacy-bearer-tok, nil, Bearer", tok, err, ts.TokenType())
		}
	})

	t.Run("unsupported curve rejected in NewSessionTokenSource", func(t *testing.T) {
		p384, _ := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
		store, key := save(t, &SessionCredentials{
			Issuer: issuer, ClientID: "chef-cli", AccessToken: "tok", ExpiresAt: future,
		})
		if _, err := NewSessionTokenSource(SessionTokenSourceConfig{Store: store, Key: key, DPoPSigner: p384}); err == nil {
			t.Fatal("expected error for unsupported P-384 DPoP signer")
		}
	})

	t.Run("resource server DPoP-Nonce caching and OpenExistingFileCredentialStore", func(t *testing.T) {
		encodedKey, err := EncodeDPoPPrivateKey(keyA)
		if err != nil {
			t.Fatal(err)
		}
		credPath := filepath.Join(t.TempDir(), "creds-rs.json")
		store, err := NewFileCredentialStore(credPath)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Save(context.Background(), issuer, &SessionCredentials{
			Issuer: issuer, ClientID: "chef-cli", AccessToken: "rs-tok", TokenType: "DPoP",
			ExpiresAt: future, DPoPPrivateKey: encodedKey, DPoPThumbprint: jktA, DPoPKeySource: DPoPKeySourceSession,
		}); err != nil {
			t.Fatal(err)
		}
		existing, found, err := OpenExistingFileCredentialStore(credPath)
		if err != nil || !found || existing == nil {
			t.Fatalf("OpenExistingFileCredentialStore = (%v, %t, %v); want (non-nil, true, nil)", existing, found, err)
		}
		ts, err := NewSessionTokenSource(SessionTokenSourceConfig{Store: existing, Key: issuer})
		if err != nil {
			t.Fatal(err)
		}
		var rsCalls atomic.Int32
		rsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if rsCalls.Add(1) == 1 {
				w.Header().Set("DPoP-Nonce", "rs-nonce-1")
				w.Header().Set("WWW-Authenticate", `DPoP error="use_dpop_nonce"`)
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			w.Header().Set("DPoP-Nonce", "rs-nonce-2")
			w.WriteHeader(http.StatusOK)
		}))
		t.Cleanup(rsSrv.Close)
		if status := callDPoPAPI(t, ts, rsSrv); status != http.StatusOK {
			t.Fatalf("resource server status = %d; want 200", status)
		}
		if got := ts.ResourceDPoPNonce(rsSrv.URL + "/v1/control/jobs"); got != "rs-nonce-2" {
			t.Fatalf("ResourceDPoPNonce = %q; want rs-nonce-2", got)
		}
	})
}

func TestResolveSessionDPoPSignerReturnsNilOnThumbprintMismatch(t *testing.T) {
	keyA, err := GenerateDPoPKey()
	if err != nil {
		t.Fatal(err)
	}
	keyB, err := GenerateDPoPKey()
	if err != nil {
		t.Fatal(err)
	}
	jktA, _ := pkgauth.JWKThumbprint(keyA.Public())
	encodedB, err := EncodeDPoPPrivateKey(keyB)
	if err != nil {
		t.Fatal(err)
	}
	pemB := writeTempDPoPKeyPEM(t, keyB)
	store, err := NewFileCredentialStore(filepath.Join(t.TempDir(), "creds.json"))
	if err != nil {
		t.Fatal(err)
	}
	const issuer = "https://auth.example.test"

	cases := []struct {
		name  string
		cfg   SessionTokenSourceConfig
		creds *SessionCredentials
	}{
		{
			name: "stored key mismatch",
			cfg:  SessionTokenSourceConfig{Store: store, Key: issuer},
			creds: &SessionCredentials{
				Issuer: issuer, TokenType: "DPoP", DPoPPrivateKey: encodedB,
				DPoPThumbprint: jktA, DPoPKeySource: DPoPKeySourceSession,
			},
		},
		{
			name: "explicit signer mismatch",
			cfg:  SessionTokenSourceConfig{Store: store, Key: issuer, DPoPSigner: keyB},
			creds: &SessionCredentials{
				Issuer: issuer, TokenType: "DPoP", DPoPThumbprint: jktA,
			},
		},
		{
			name: "key file mismatch",
			cfg:  SessionTokenSourceConfig{Store: store, Key: issuer, DPoPKeyFile: pemB},
			creds: &SessionCredentials{
				Issuer: issuer, TokenType: "DPoP", DPoPThumbprint: jktA, DPoPKeySource: DPoPKeySourceFile,
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ts, err := NewSessionTokenSource(tc.cfg)
			if err != nil {
				t.Fatal(err)
			}
			signer, jkt, err := ts.resolveSessionDPoPSigner(tc.creds)
			if err == nil || signer != nil || jkt != "" {
				t.Fatalf("resolveSessionDPoPSigner() = (%v, %q, %v); want (nil, \"\", error)", signer, jkt, err)
			}
		})
	}
}

func TestSessionTokenSourceRejectsBearerToDPoPRefreshUpgradeWithoutKey(t *testing.T) {
	authSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/oauth/token" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"upgraded-dpop-tok","refresh_token":"rot-ref","token_type":"DPoP","expires_in":300,"scope":"control:read"}`))
	}))
	t.Cleanup(authSrv.Close)

	store, err := NewFileCredentialStore(filepath.Join(t.TempDir(), "creds.json"))
	if err != nil {
		t.Fatal(err)
	}
	expired := testNow.Add(-time.Minute)
	initial := &SessionCredentials{
		Issuer:       authSrv.URL,
		ClientID:     "chef-cli",
		AccessToken:  "old-bearer-tok",
		RefreshToken: "ref-1",
		TokenType:    "Bearer",
		ExpiresAt:    expired,
	}
	if err := store.Save(context.Background(), authSrv.URL, initial); err != nil {
		t.Fatal(err)
	}
	ts, err := NewSessionTokenSource(SessionTokenSourceConfig{
		Store: store,
		Key:   authSrv.URL,
		Clock: func() time.Time { return testNow },
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ts.Token(context.Background()); err == nil || !strings.Contains(err.Error(), "DPoP") {
		t.Fatalf("Token() err = %v; want fail-closed DPoP refresh error", err)
	}
	persisted, err := store.Load(context.Background(), authSrv.URL)
	if err != nil {
		t.Fatalf("store.Load: %v", err)
	}
	if persisted.TokenType != "Bearer" || persisted.AccessToken != "old-bearer-tok" {
		t.Fatalf("store was overwritten with broken credentials: %+v", persisted)
	}
}
