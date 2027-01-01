package authgo_test

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	authgo "github.com/GroepOnline/chefgroep-auth/packages/auth-go"
)

func TestAuthGoClaimsAndConfirmation(t *testing.T) {
	t.Parallel()

	var nilActor *authgo.ActorClaim
	if nilActor.Depth() != 0 || nilActor.Clone() != nil {
		t.Fatal("nil ActorClaim should have depth 0 and nil clone")
	}

	chain := &authgo.ActorClaim{
		Sub:      "svc-a",
		ClientID: "client-a",
		Act:      &authgo.ActorClaim{Sub: "svc-b"},
	}
	if chain.Depth() != 1 {
		t.Fatalf("expected depth 1, got %d", chain.Depth())
	}
	cloned := chain.Clone()
	cloned.Act.Sub = "mutated"
	if chain.Act.Sub != "svc-b" {
		t.Fatal("Clone must deep-copy nested Act")
	}

	if jkt, err := authgo.ParseConfirmationClaimJSON(nil); err != nil || jkt != "" {
		t.Fatalf("expected empty omitted cnf, got %q err=%v", jkt, err)
	}
	if jkt, err := authgo.ParseConfirmationClaimJSON(json.RawMessage(`{"jkt":"thumb-123"}`)); err != nil || jkt != "thumb-123" {
		t.Fatalf("expected valid cnf.jkt, got %q err=%v", jkt, err)
	}
	for _, raw := range []string{`{bad`, `null`, `{}`, `{"x5t":"abc"}`, `{"jkt":123}`, `{"jkt":"bad space"}`} {
		if _, err := authgo.ParseConfirmationClaimJSON(json.RawMessage(raw)); !errors.Is(err, authgo.ErrMalformedClaim) {
			t.Fatalf("expected ErrMalformedClaim for cnf=%s, got %v", raw, err)
		}
	}

	if act, err := authgo.ParseActClaimJSON(nil); err != nil || act != nil {
		t.Fatalf("expected nil omitted act, got %v err=%v", act, err)
	}
	for _, raw := range []string{`{bad`, `null`, `{"sub":""}`, `{"sub":"ok","client_id":42}`} {
		if _, err := authgo.ParseActClaimJSON(json.RawMessage(raw)); !errors.Is(err, authgo.ErrMalformedClaim) {
			t.Fatalf("expected ErrMalformedClaim for act=%s, got %v", raw, err)
		}
	}
}

func TestAuthGoCredentialAndHTU(t *testing.T) {
	t.Parallel()

	if _, err := authgo.ExtractAuthCredential(nil); !errors.Is(err, authgo.ErrMissingAuthHeader) {
		t.Fatalf("nil request: got %v", err)
	}

	cases := []struct {
		name    string
		auth    []string
		dpop    []string
		wantErr error
	}{
		{name: "missing", wantErr: authgo.ErrMissingAuthHeader},
		{name: "blank", auth: []string{"   "}, wantErr: authgo.ErrMissingAuthHeader},
		{name: "duplicate-auth", auth: []string{"Bearer a", "Bearer b"}, wantErr: authgo.ErrMalformedAuthHeader},
		{name: "no-sep", auth: []string{"Bearer"}, wantErr: authgo.ErrMalformedAuthHeader},
		{name: "space-in-token", auth: []string{"Bearer a b"}, wantErr: authgo.ErrMalformedAuthHeader},
		{name: "unknown-scheme", auth: []string{"Basic abc"}, wantErr: authgo.ErrMalformedAuthHeader},
		{name: "dup-dpop", auth: []string{"DPoP tok"}, dpop: []string{"p1", "p2"}, wantErr: authgo.ErrDuplicateDPoPProof},
		{name: "missing-dpop", auth: []string{"DPoP tok"}, wantErr: authgo.ErrMissingDPoPProof},
		{name: "blank-dpop", auth: []string{"DPoP tok"}, dpop: []string{"  "}, wantErr: authgo.ErrMissingDPoPProof},
		{name: "comma-dpop", auth: []string{"DPoP tok"}, dpop: []string{"a,b"}, wantErr: authgo.ErrInvalidDPoPProof},
		{name: "valid-bearer", auth: []string{"Bearer tok"}},
		{name: "valid-dpop", auth: []string{"DPoP tok"}, dpop: []string{"proof-value"}},
	}
	for _, tc := range cases {
		req := httptest.NewRequest(http.MethodGet, "https://api.example.com/v1/items", nil)
		for _, a := range tc.auth {
			req.Header.Add("Authorization", a)
		}
		for _, d := range tc.dpop {
			req.Header.Add("DPoP", d)
		}
		_, err := authgo.ExtractAuthCredential(req)
		if !errors.Is(err, tc.wantErr) {
			t.Fatalf("%s: got err=%v want %v", tc.name, err, tc.wantErr)
		}
	}

	if err := authgo.EnforceSchemeParity(authgo.AuthSchemeBearer, "jkt"); !errors.Is(err, authgo.ErrDPoPRequired) {
		t.Fatalf("expected ErrDPoPRequired, got %v", err)
	}
	if err := authgo.EnforceSchemeParity(authgo.AuthSchemeDPoP, ""); !errors.Is(err, authgo.ErrDPoPUnboundToken) {
		t.Fatalf("expected ErrDPoPUnboundToken, got %v", err)
	}
	if err := authgo.EnforceSchemeParity(authgo.AuthSchemeDPoP, "jkt"); err != nil {
		t.Fatalf("expected nil parity error, got %v", err)
	}

	got, err := authgo.NormalizeHTU("HTTPS://API.EXAMPLE.COM:443?q=1#frag")
	if err != nil || got != "https://api.example.com/" {
		t.Fatalf("NormalizeHTU: got %q err=%v", got, err)
	}
	for _, bad := range []string{"://bad", "ftp://example.com/a", "https:///no-host"} {
		if _, err := authgo.NormalizeHTU(bad); err == nil {
			t.Fatalf("expected NormalizeHTU error for %q", bad)
		}
	}
}

func TestAuthGoCreateAndVerifyProof(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	ecKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate P-256: %v", err)
	}
	edPub, edPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate Ed25519: %v", err)
	}

	for _, signer := range []crypto.Signer{ecKey, edPriv} {
		jkt, err := authgo.JWKThumbprint(signer.Public())
		if err != nil {
			t.Fatalf("thumbprint: %v", err)
		}
		proof, err := authgo.CreateProof(signer, http.MethodPost, "https://api.example.com/v1/jobs?x=1", "tok-1", "nonce-1", now)
		if err != nil {
			t.Fatalf("CreateProof: %v", err)
		}
		replay := authgo.NewMemoryReplayStore(2, func() time.Time { return now })
		verifier, err := authgo.NewDPoPVerifier(authgo.DPoPVerifierConfig{
			ReplayStore:       replay,
			PublicBaseURL:     "https://api.example.com/v1",
			TrustProxyHeaders: true,
			Now:               func() time.Time { return now },
		})
		if err != nil {
			t.Fatalf("NewDPoPVerifier: %v", err)
		}
		req := httptest.NewRequest(http.MethodPost, "/jobs", nil)
		if err := verifier.VerifyProof(req, proof, "tok-1", jkt); err != nil {
			t.Fatalf("VerifyProof valid: %v", err)
		}
		if err := verifier.VerifyProof(req, proof, "tok-1", jkt); !errors.Is(err, authgo.ErrDPoPProofReplayed) {
			t.Fatalf("expected replay error, got %v", err)
		}
		if err := verifier.VerifyProof(req, proof, "tok-1", "wrong-jkt"); !errors.Is(err, authgo.ErrDPoPBindingMismatch) {
			t.Fatalf("expected binding mismatch, got %v", err)
		}
	}

	// Verify proxy headers & TLS scheme resolution without PublicBaseURL.
	edJKT, _ := authgo.JWKThumbprint(edPub)
	edProof, err := authgo.CreateProof(edPriv, http.MethodGet, "https://proxy.example.com/items", "tok-2", "", now)
	if err != nil {
		t.Fatalf("CreateProof proxy: %v", err)
	}
	proxyVerifier, err := authgo.NewDPoPVerifier(authgo.DPoPVerifierConfig{
		TrustProxyHeaders: true,
		Now:               func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewDPoPVerifier proxy: %v", err)
	}
	proxyReq := httptest.NewRequest(http.MethodGet, "/items", nil)
	proxyReq.RemoteAddr = "127.0.0.1:12345"
	proxyReq.TLS = &tls.ConnectionState{}
	proxyReq.Header.Set("X-Forwarded-Proto", "http, https")
	proxyReq.Header.Set("X-Forwarded-Host", "internal, proxy.example.com")
	if err := proxyVerifier.VerifyProof(proxyReq, edProof, "tok-2", edJKT); err != nil {
		t.Fatalf("VerifyProof proxy: %v", err)
	}

	// Exercise error branches in NewDPoPVerifier, JWKThumbprint, and CreateProof.
	if _, err := authgo.NewDPoPVerifier(authgo.DPoPVerifierConfig{PublicBaseURL: "ftp://bad"}); err == nil {
		t.Fatal("expected invalid PublicBaseURL error")
	}
	if _, err := authgo.JWKThumbprint("unsupported"); err == nil {
		t.Fatal("expected unsupported key type error")
	}
	if _, err := authgo.JWKThumbprint(ed25519.PublicKey([]byte{1, 2, 3})); err == nil {
		t.Fatal("expected bad Ed25519 key size error")
	}
	p384, _ := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	if _, err := authgo.JWKThumbprint(&p384.PublicKey); err == nil {
		t.Fatal("expected P-384 error")
	}
	if _, err := authgo.CreateProof(nil, http.MethodGet, "https://api.example.com", "", "", now); err == nil {
		t.Fatal("expected nil signer error")
	}
	if _, err := authgo.CreateProof(ecKey, "", "https://api.example.com", "", "", now); err == nil {
		t.Fatal("expected empty method error")
	}
	if _, err := authgo.CreateProof(p384, http.MethodGet, "https://api.example.com", "", "", now); err == nil {
		t.Fatal("expected P-384 signer error")
	}
}

type stubReplayStore struct {
	outcome authgo.ReplayOutcome
	err     error
}

func (s stubReplayStore) CheckAndRecord(context.Context, string, string, time.Duration) (authgo.ReplayOutcome, error) {
	return s.outcome, s.err
}

func TestAuthGoReplayAndMalformedProofs(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	cur := now
	store := authgo.NewMemoryReplayStore(1, func() time.Time { return cur })
	if _, err := store.CheckAndRecord(context.Background(), "", "jkt", 0); !errors.Is(err, authgo.ErrInvalidDPoPProof) {
		t.Fatalf("expected invalid proof on empty jti, got %v", err)
	}
	if out, err := store.CheckAndRecord(context.Background(), "j1", "jkt", 0); err != nil || out != authgo.ReplayFresh {
		t.Fatalf("expected fresh, got %v %v", out, err)
	}
	if out, err := store.CheckAndRecord(context.Background(), "j2", "jkt", time.Second); err != nil || out != authgo.ReplayCapacityExceeded {
		t.Fatalf("expected capacity exceeded, got %v %v", out, err)
	}
	cur = cur.Add(121 * time.Second)
	if out, err := store.CheckAndRecord(context.Background(), "j1", "jkt", time.Second); err != nil || out != authgo.ReplayFresh {
		t.Fatalf("expected expired entry evicted, got %v %v", out, err)
	}

	_, edPriv, _ := ed25519.GenerateKey(rand.Reader)
	proof, _ := authgo.CreateProof(edPriv, http.MethodGet, "https://api.example.com/a", "tok", "", now)
	req := httptest.NewRequest(http.MethodGet, "https://api.example.com/a", nil)

	for _, tc := range []struct {
		store   authgo.ReplayStore
		wantErr error
	}{
		{store: stubReplayStore{outcome: authgo.ReplayCapacityExceeded}, wantErr: authgo.ErrDPoPReplayCapacityExceeded},
		{store: stubReplayStore{outcome: authgo.ReplayUnavailable}, wantErr: authgo.ErrDPoPReplayUnavailable},
		{store: stubReplayStore{outcome: authgo.ReplayFresh, err: errors.New("boom")}, wantErr: authgo.ErrDPoPReplayUnavailable},
		{store: stubReplayStore{outcome: authgo.ReplayUnavailable, err: authgo.ErrInvalidDPoPProof}, wantErr: authgo.ErrInvalidDPoPProof},
	} {
		v, _ := authgo.NewDPoPVerifier(authgo.DPoPVerifierConfig{ReplayStore: tc.store, Now: func() time.Time { return now }})
		if err := v.VerifyProof(req, proof, "tok", ""); !errors.Is(err, tc.wantErr) {
			t.Fatalf("expected %v, got %v", tc.wantErr, err)
		}
	}

	// Malformed header & claims encodings.
	v, _ := authgo.NewDPoPVerifier(authgo.DPoPVerifierConfig{Now: func() time.Time { return now }})
	badEnc := base64.RawURLEncoding.EncodeToString([]byte(`{"typ":"dpop+jwt","alg":"EdDSA","jwk":{"kty":"OKP","crv":"Ed25519","x":"bad"}}`))
	for _, p := range []string{"not-a-jws", "!!!.bbb.ccc", badEnc + ".bbb.ccc"} {
		if err := v.VerifyProof(req, p, "tok", ""); !errors.Is(err, authgo.ErrInvalidDPoPProof) {
			t.Fatalf("expected ErrInvalidDPoPProof for %q, got %v", p, err)
		}
	}
}

func TestAuthGoExchangeDelegatedToken(t *testing.T) {
	t.Parallel()

	_, edPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	now := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)

	attempts := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts++
		if err := r.ParseForm(); err != nil {
			http.Error(w, "bad form", http.StatusBadRequest)
			return
		}
		if attempts == 1 && r.Header.Get("DPoP") != "" {
			w.Header().Set("DPoP-Nonce", "server-nonce-1")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"use_dpop_nonce"}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"delegated-tok","token_type":"DPoP","expires_in":300,"scope":"read"}`))
	}))
	defer srv.Close()

	res, err := authgo.ExchangeDelegatedToken(context.Background(), authgo.TokenExchangeRequest{
		TokenURL:     srv.URL,
		ClientID:     "cid",
		ClientSecret: "csecret",
		SubjectToken: "subj-tok",
		ActorToken:   "act-tok",
		Resource:     "https://api.example.com",
		Audience:     "aud-1",
		Scope:        "read",
		DPoPSigner:   edPriv,
		Now:          func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("ExchangeDelegatedToken with nonce retry failed: %v", err)
	}
	if res.AccessToken != "delegated-tok" || res.ExpiresIn != 300*time.Second || attempts != 2 {
		t.Fatalf("unexpected result: %+v attempts=%d", res, attempts)
	}

	// client_secret_post and private_key_jwt modes.
	for _, req := range []authgo.TokenExchangeRequest{
		{TokenURL: srv.URL, ClientID: "cid", ClientSecret: "sec", AuthMethod: "client_secret_post", SubjectToken: "subj"},
		{TokenURL: srv.URL, ClientID: "cid", ClientAssertion: "assert-val", SubjectToken: "subj"},
		{TokenURL: srv.URL, SubjectToken: "subj"},
	} {
		if _, err := authgo.ExchangeDelegatedToken(context.Background(), req); err != nil {
			t.Fatalf("ExchangeDelegatedToken mode %q failed: %v", req.AuthMethod, err)
		}
	}

	// Validation & error branches.
	for _, req := range []authgo.TokenExchangeRequest{
		{SubjectToken: "s"},
		{TokenURL: srv.URL},
		{TokenURL: srv.URL, SubjectToken: "s", AuthMethod: "private_key_jwt"},
		{TokenURL: srv.URL, SubjectToken: "s", AuthMethod: "unknown"},
	} {
		if _, err := authgo.ExchangeDelegatedToken(context.Background(), req); err == nil {
			t.Fatalf("expected error for request %+v", req)
		}
	}

	// Error response & malformed body cases.
	for _, tc := range []struct {
		status int
		body   string
	}{
		{status: http.StatusFound, body: ""},
		{status: http.StatusBadRequest, body: `{"error":"invalid_grant subj-secret"}`},
		{status: http.StatusInternalServerError, body: `not-json`},
		{status: http.StatusOK, body: `not-json`},
		{status: http.StatusOK, body: `{"access_token":""}`},
		{status: http.StatusOK, body: `{"access_token":"ok","expires_in":null}`},
		{status: http.StatusOK, body: `{"access_token":"ok","expires_in":"bad"}`},
		{status: http.StatusOK, body: `{"access_token":"ok","expires_in":0}`},
		{status: http.StatusOK, body: `{"access_token":"` + strings.Repeat("x", 128) + `"}`},
	} {
		errSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			if tc.status == http.StatusFound {
				w.Header().Set("Location", "https://evil.example.com")
			}
			w.WriteHeader(tc.status)
			_, _ = w.Write([]byte(tc.body))
		}))
		_, err := authgo.ExchangeDelegatedToken(context.Background(), authgo.TokenExchangeRequest{
			TokenURL:     errSrv.URL,
			SubjectToken: "subj-secret",
			MaxBodyBytes: 64,
		})
		errSrv.Close()
		if err == nil {
			t.Fatalf("expected error for status=%d body=%s", tc.status, tc.body)
		}
		if strings.Contains(err.Error(), "subj-secret") {
			t.Fatalf("error leaked secret: %v", err)
		}
	}
}
