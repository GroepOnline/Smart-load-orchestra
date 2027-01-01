package auth

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/hmac"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lestrrat-go/jwx/v4/jwa"
	"github.com/lestrrat-go/jwx/v4/jwk"
	"github.com/lestrrat-go/jwx/v4/jws"
	"github.com/lestrrat-go/jwx/v4/jwt"

	pkgauth "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
)

func generateTestDPoPKeys(t *testing.T) (*ecdsa.PrivateKey, ed25519.PrivateKey) {
	t.Helper()
	ecKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate P-256 key: %v", err)
	}
	_, edKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate Ed25519 key: %v", err)
	}
	return ecKey, edKey
}

func TestDPoPReplayCache(t *testing.T) {
	if _, err := NewDPoPReplayCache(0, time.Minute, nil); err == nil {
		t.Fatal("accepted zero maxEntries")
	}
	if _, err := NewDPoPReplayCache(10, 0, nil); err == nil {
		t.Fatal("accepted zero ttl")
	}

	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	cache, err := NewDPoPReplayCache(2, 30*time.Second, func() time.Time { return now })
	if err != nil {
		t.Fatalf("NewDPoPReplayCache: %v", err)
	}
	ctx := context.Background()
	if _, err := cache.CheckAndRecord(ctx, "", "jkt-1"); !errors.Is(err, ErrInvalidDPoPProof) {
		t.Fatalf("empty jti err = %v; want ErrInvalidDPoPProof", err)
	}
	if _, err := cache.CheckAndRecord(ctx, "jti-1", ""); !errors.Is(err, ErrInvalidDPoPProof) {
		t.Fatalf("empty thumbprint err = %v; want ErrInvalidDPoPProof", err)
	}
	if outcome, err := cache.CheckAndRecord(ctx, "jti-1", "jkt-1"); err != nil || outcome != DPoPReplayFresh {
		t.Fatalf("fresh tuple = (%v, %v); want (DPoPReplayFresh, nil)", outcome, err)
	}
	if outcome, err := cache.CheckAndRecord(ctx, "jti-1", "jkt-1"); err != nil || outcome != DPoPReplayDuplicate {
		t.Fatalf("replayed tuple = (%v, %v); want (DPoPReplayDuplicate, nil)", outcome, err)
	}
	if outcome, err := cache.CheckAndRecord(ctx, "jti-1", "jkt-2"); err != nil || outcome != DPoPReplayFresh {
		t.Fatalf("different thumbprint = (%v, %v); want (DPoPReplayFresh, nil)", outcome, err)
	}
	if cache.Len() != 2 {
		t.Fatalf("Len() = %d; want 2", cache.Len())
	}

	// At capacity with no expired entries, fail closed with DPoPReplayCapacityExceeded
	// so active proofs are never evicted or forgotten within their TTL window.
	now = now.Add(5 * time.Second)
	if outcome, err := cache.CheckAndRecord(ctx, "jti-2", "jkt-1"); err != nil || outcome != DPoPReplayCapacityExceeded {
		t.Fatalf("at capacity = (%v, %v); want (DPoPReplayCapacityExceeded, nil)", outcome, err)
	}
	if cache.Len() != 2 {
		t.Fatalf("Len() at capacity = %d; want 2", cache.Len())
	}
	if o1, _ := cache.CheckAndRecord(ctx, "jti-1", "jkt-1"); o1 != DPoPReplayDuplicate {
		t.Fatalf("active proof jti-1/jkt-1 outcome = %v; want DPoPReplayDuplicate", o1)
	}
	if o2, _ := cache.CheckAndRecord(ctx, "jti-1", "jkt-2"); o2 != DPoPReplayDuplicate {
		t.Fatalf("active proof jti-1/jkt-2 outcome = %v; want DPoPReplayDuplicate", o2)
	}

	// Expiry allows pruning only expired entries and reusing keys after TTL.
	now = now.Add(26 * time.Second) // t+31s: initial entries expired
	if outcome, err := cache.CheckAndRecord(ctx, "jti-2", "jkt-1"); err != nil || outcome != DPoPReplayFresh {
		t.Fatalf("after expiry = (%v, %v); want (DPoPReplayFresh, nil)", outcome, err)
	}
	now = now.Add(10 * time.Second) // t+41s: jti-2 expires at t+61s
	if outcome, err := cache.CheckAndRecord(ctx, "jti-3", "jkt-1"); err != nil || outcome != DPoPReplayFresh {
		t.Fatalf("second fresh entry = (%v, %v); want (DPoPReplayFresh, nil)", outcome, err)
	}
	// Advance past jti-2 expiry (t+61s) but before jti-3 expiry (t+71s):
	// heap pruning removes only jti-2 and preserves jti-3.
	now = now.Add(21 * time.Second) // t+62s
	if outcome, err := cache.CheckAndRecord(ctx, "jti-4", "jkt-1"); err != nil || outcome != DPoPReplayFresh {
		t.Fatalf("after staggered expiry = (%v, %v); want (DPoPReplayFresh, nil)", outcome, err)
	}
	if outcome, _ := cache.CheckAndRecord(ctx, "jti-3", "jkt-1"); outcome != DPoPReplayDuplicate {
		t.Fatalf("still-active jti-3 outcome = %v; want DPoPReplayDuplicate", outcome)
	}
	// Re-inserting an expired key updates its expiry in-place even when full.
	now = now.Add(10 * time.Second) // t+72s: jti-3 expired, jti-4 active (expires t+92s)
	if outcome, err := cache.CheckAndRecord(ctx, "jti-3", "jkt-1"); err != nil || outcome != DPoPReplayFresh {
		t.Fatalf("in-place reuse = (%v, %v); want (DPoPReplayFresh, nil)", outcome, err)
	}
	if outcome, _ := cache.CheckAndRecord(ctx, "jti-4", "jkt-1"); outcome != DPoPReplayDuplicate {
		t.Fatalf("active jti-4 outcome = %v; want DPoPReplayDuplicate", outcome)
	}

	// Concurrent replay race: only one goroutine wins.
	raceCache, err := NewDPoPReplayCache(64, time.Minute, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	var wins atomic.Int32
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			if outcome, err := raceCache.CheckAndRecord(ctx, "same-jti", "same-jkt"); err == nil && outcome == DPoPReplayFresh {
				wins.Add(1)
			}
		})
	}
	wg.Wait()
	if got := wins.Load(); got != 1 {
		t.Fatalf("concurrent CheckAndRecord wins = %d; want 1", got)
	}
}

func TestDPoPVerifierAcceptsES256AndEdDSA(t *testing.T) {
	ecKey, edKey := generateTestDPoPKeys(t)
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	cache, err := NewDPoPReplayCache(32, 5*time.Minute, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := NewDPoPVerifier(DPoPVerifierConfig{
		ClockSkew:   time.Minute,
		ReplayStore: cache,
		Now:         func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	for name, signer := range map[string]crypto.Signer{
		"ES256": ecKey,
		"EdDSA": edKey,
	} {
		t.Run(name, func(t *testing.T) {
			jkt, err := pkgauth.JWKThumbprint(signer.Public())
			if err != nil {
				t.Fatal(err)
			}
			const accessTok = "access-token-value-123"
			req := httptest.NewRequest(http.MethodPost, "https://orchestra.chefgroep.online/v1/control/pools?limit=10", nil)
			proof, err := pkgauth.SignDPoPProof(signer, http.MethodPost, "https://orchestra.chefgroep.online:443/v1/control/pools?limit=10", accessTok, "", now, rand.Reader)
			if err != nil {
				t.Fatal(err)
			}
			if err := verifier.VerifyProof(req, proof, accessTok, jkt); err != nil {
				t.Fatalf("VerifyProof(%s): %v", name, err)
			}
			// Replaying the exact proof fails with ErrDPoPProofReplayed.
			if err := verifier.VerifyProof(req, proof, accessTok, jkt); !errors.Is(err, ErrDPoPProofReplayed) {
				t.Fatalf("replay err = %v; want ErrDPoPProofReplayed", err)
			}
		})
	}
}

func TestDPoPVerifierRejectsInvalidAlgorithmsAndPrivateJWK(t *testing.T) {
	ecKey, edKey := generateTestDPoPKeys(t)
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	verifier, err := NewDPoPVerifier(DPoPVerifierConfig{
		ClockSkew: time.Minute,
		Now:       func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	const accessTok = "tok-1"
	req := httptest.NewRequest(http.MethodGet, "https://orchestra.chefgroep.online/v1/control/pools", nil)
	basePayload, _ := json.Marshal(map[string]any{
		"jti": "jti-1",
		"htm": "GET",
		"htu": "https://orchestra.chefgroep.online/v1/control/pools",
		"ath": pkgauth.AccessTokenHash(accessTok),
		"iat": now.Unix(),
	})

	// 1. alg: none
	noneHdr, _ := json.Marshal(map[string]any{"typ": "dpop+jwt", "alg": "none", "jwk": map[string]any{"kty": "OKP", "crv": "Ed25519", "x": base64.RawURLEncoding.EncodeToString(edKey.Public().(ed25519.PublicKey))}})
	noneProof := base64.RawURLEncoding.EncodeToString(noneHdr) + "." + base64.RawURLEncoding.EncodeToString(basePayload) + ".sig"
	if err := verifier.VerifyProof(req, noneProof, accessTok, ""); !errors.Is(err, ErrInvalidDPoPProof) {
		t.Fatalf("alg:none err = %v; want ErrInvalidDPoPProof", err)
	}

	// 2. Symmetric HS256 / oct key
	symSecret := []byte("super-secret-symmetric-key-32bytes!")
	symHdr, _ := json.Marshal(map[string]any{"typ": "dpop+jwt", "alg": "HS256", "jwk": map[string]any{"kty": "oct", "k": base64.RawURLEncoding.EncodeToString(symSecret)}})
	signingInput := base64.RawURLEncoding.EncodeToString(symHdr) + "." + base64.RawURLEncoding.EncodeToString(basePayload)
	mac := hmac.New(sha256.New, symSecret)
	_, _ = mac.Write([]byte(signingInput))
	hsProof := signingInput + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	if err := verifier.VerifyProof(req, hsProof, accessTok, ""); !errors.Is(err, ErrInvalidDPoPProof) {
		t.Fatalf("HS256 err = %v; want ErrInvalidDPoPProof", err)
	}

	// 3. Embedded private JWK field ("d")
	privJWK, err := jwk.Import[jwk.Key](ecKey)
	if err != nil {
		t.Fatal(err)
	}
	privHdrs := jws.NewHeaders()
	_ = privHdrs.Set(jws.TypeKey, dpopJWTType)
	_ = privHdrs.Set(jws.JWKKey, privJWK)
	tok, _ := jwt.NewBuilder().JwtID("jti-priv").IssuedAt(now).Claim("htm", "GET").Claim("htu", "https://orchestra.chefgroep.online/v1/control/pools").Claim("ath", pkgauth.AccessTokenHash(accessTok)).Build()
	privSigned, err := jwt.Sign(tok, jwt.WithKey(jwa.ES256(), ecKey, jws.WithProtectedHeaders(privHdrs)))
	if err != nil {
		t.Fatal(err)
	}
	if err := verifier.VerifyProof(req, string(privSigned), accessTok, ""); !errors.Is(err, ErrInvalidDPoPProof) {
		t.Fatalf("private JWK err = %v; want ErrInvalidDPoPProof", err)
	}

	// 4. Unsupported asymmetric algorithm (RS256)
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	rsaPubJWK, err := jwk.Import[jwk.Key](&rsaKey.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	rsaHdrs := jws.NewHeaders()
	_ = rsaHdrs.Set(jws.TypeKey, dpopJWTType)
	_ = rsaHdrs.Set(jws.JWKKey, rsaPubJWK)
	rsaSigned, err := jwt.Sign(tok, jwt.WithKey(jwa.RS256(), rsaKey, jws.WithProtectedHeaders(rsaHdrs)))
	if err != nil {
		t.Fatal(err)
	}
	if err := verifier.VerifyProof(req, string(rsaSigned), accessTok, ""); !errors.Is(err, ErrInvalidDPoPProof) {
		t.Fatalf("RS256 err = %v; want ErrInvalidDPoPProof", err)
	}
}

func TestDPoPVerifierClaimAndThumbprintChecks(t *testing.T) {
	ecKey, edKey := generateTestDPoPKeys(t)
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	cache, err := NewDPoPReplayCache(32, 5*time.Minute, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := NewDPoPVerifier(DPoPVerifierConfig{
		ClockSkew:   60 * time.Second,
		ReplayStore: cache,
		Now:         func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	const accessTok = "bound-token"
	ecJKT, _ := pkgauth.JWKThumbprint(ecKey.Public())
	edJKT, _ := pkgauth.JWKThumbprint(edKey.Public())
	req := httptest.NewRequest(http.MethodPost, "https://orchestra.chefgroep.online/v1/control/pools", nil)

	// Wrong htm
	pMethod, _ := pkgauth.SignDPoPProof(ecKey, http.MethodGet, "https://orchestra.chefgroep.online/v1/control/pools", accessTok, "", now, rand.Reader)
	if err := verifier.VerifyProof(req, pMethod, accessTok, ecJKT); !errors.Is(err, ErrInvalidDPoPProof) {
		t.Fatalf("wrong htm err = %v; want ErrInvalidDPoPProof", err)
	}

	// Wrong htu
	pURL, _ := pkgauth.SignDPoPProof(ecKey, http.MethodPost, "https://orchestra.chefgroep.online/v1/control/other", accessTok, "", now, rand.Reader)
	if err := verifier.VerifyProof(req, pURL, accessTok, ecJKT); !errors.Is(err, ErrInvalidDPoPProof) {
		t.Fatalf("wrong htu err = %v; want ErrInvalidDPoPProof", err)
	}

	// Wrong ath
	pATH, _ := pkgauth.SignDPoPProof(ecKey, http.MethodPost, "https://orchestra.chefgroep.online/v1/control/pools", "different-token", "", now, rand.Reader)
	if err := verifier.VerifyProof(req, pATH, accessTok, ecJKT); !errors.Is(err, ErrInvalidDPoPProof) {
		t.Fatalf("wrong ath err = %v; want ErrInvalidDPoPProof", err)
	}

	// Out-of-window iat (past and future)
	pOld, _ := pkgauth.SignDPoPProof(ecKey, http.MethodPost, "https://orchestra.chefgroep.online/v1/control/pools", accessTok, "", now.Add(-61*time.Second), rand.Reader)
	if err := verifier.VerifyProof(req, pOld, accessTok, ecJKT); !errors.Is(err, ErrInvalidDPoPProof) {
		t.Fatalf("old iat err = %v; want ErrInvalidDPoPProof", err)
	}
	pFuture, _ := pkgauth.SignDPoPProof(ecKey, http.MethodPost, "https://orchestra.chefgroep.online/v1/control/pools", accessTok, "", now.Add(61*time.Second), rand.Reader)
	if err := verifier.VerifyProof(req, pFuture, accessTok, ecJKT); !errors.Is(err, ErrInvalidDPoPProof) {
		t.Fatalf("future iat err = %v; want ErrInvalidDPoPProof", err)
	}

	// Wrong cnf.jkt thumbprint -> ErrDPoPBindingMismatch, does NOT pollute replay cache
	pMismatch, _ := pkgauth.SignDPoPProof(ecKey, http.MethodPost, "https://orchestra.chefgroep.online/v1/control/pools", accessTok, "", now, rand.Reader)
	if err := verifier.VerifyProof(req, pMismatch, accessTok, edJKT); !errors.Is(err, ErrDPoPBindingMismatch) {
		t.Fatalf("thumbprint mismatch err = %v; want ErrDPoPBindingMismatch", err)
	}
	if cache.Len() != 0 {
		t.Fatalf("replay cache polluted by rejected proofs: Len() = %d; want 0", cache.Len())
	}
}

func TestDPoPVerifierReverseProxyHTUNormalization(t *testing.T) {
	_, edKey := generateTestDPoPKeys(t)
	jkt, _ := pkgauth.JWKThumbprint(edKey.Public())
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	const accessTok = "proxied-token"

	// 1. PublicBaseURL overrides internal host/scheme (with optional base prefix).
	vBase, err := NewDPoPVerifier(DPoPVerifierConfig{
		ClockSkew:     time.Minute,
		PublicBaseURL: "https://orchestra.chefgroep.online/api",
		Now:           func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	reqInternal := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8080/v1/control/pools", nil)
	proofBase, _ := pkgauth.SignDPoPProof(edKey, http.MethodGet, "https://orchestra.chefgroep.online/api/v1/control/pools", accessTok, "", now, rand.Reader)
	if err := vBase.VerifyProof(reqInternal, proofBase, accessTok, jkt); err != nil {
		t.Fatalf("PublicBaseURL VerifyProof: %v", err)
	}

	// 2. TrustProxyHeaders honors rightmost X-Forwarded-Proto and X-Forwarded-Host from loopback by default.
	vProxy, err := NewDPoPVerifier(DPoPVerifierConfig{
		ClockSkew:         time.Minute,
		TrustProxyHeaders: true,
		Now:               func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	reqProxied := httptest.NewRequest(http.MethodGet, "http://10.0.0.5:8080/v1/telemetry/events?limit=5", nil)
	reqProxied.RemoteAddr = "127.0.0.1:54321"
	reqProxied.Header.Set("X-Forwarded-Proto", "http, https")
	reqProxied.Header.Set("X-Forwarded-Host", "internal.local, orchestra.chefgroep.online")
	proofProxied, _ := pkgauth.SignDPoPProof(edKey, http.MethodGet, "https://orchestra.chefgroep.online/v1/telemetry/events", accessTok, "", now, rand.Reader)
	if err := vProxy.VerifyProof(reqProxied, proofProxied, accessTok, jkt); err != nil {
		t.Fatalf("TrustProxyHeaders VerifyProof: %v", err)
	}

	// 2b. Non-loopback peer fails closed unless explicitly included in TrustedProxyCIDRs.
	reqSpoofed := httptest.NewRequest(http.MethodGet, "http://10.0.0.5:8080/v1/telemetry/events?limit=5", nil)
	reqSpoofed.RemoteAddr = "198.51.100.25:43210"
	reqSpoofed.Header.Set("X-Forwarded-Proto", "https")
	reqSpoofed.Header.Set("X-Forwarded-Host", "orchestra.chefgroep.online")
	if err := vProxy.VerifyProof(reqSpoofed, proofProxied, accessTok, jkt); !errors.Is(err, ErrInvalidDPoPProof) {
		t.Fatalf("untrusted peer with TrustProxyHeaders err = %v; want ErrInvalidDPoPProof", err)
	}

	// 2c. Explicit TrustedProxyCIDRs allows matching peer and rejects invalid CIDRs.
	vCIDR, err := NewDPoPVerifier(DPoPVerifierConfig{
		ClockSkew:         time.Minute,
		TrustProxyHeaders: true,
		TrustedProxyCIDRs: []string{"198.51.100.0/24"},
		Now:               func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := vCIDR.VerifyProof(reqSpoofed, proofProxied, accessTok, jkt); err != nil {
		t.Fatalf("explicit TrustedProxyCIDRs VerifyProof: %v", err)
	}
	if _, err := NewDPoPVerifier(DPoPVerifierConfig{
		ClockSkew:         time.Minute,
		TrustProxyHeaders: true,
		TrustedProxyCIDRs: []string{"not-a-cidr"},
	}); err == nil {
		t.Fatal("expected error for invalid TrustedProxyCIDRs")
	}

	// 3. Untrusted proxy headers are ignored (fail closed).
	vUntrusted, err := NewDPoPVerifier(DPoPVerifierConfig{
		ClockSkew: time.Minute,
		Now:       func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := vUntrusted.VerifyProof(reqProxied, proofProxied, accessTok, jkt); !errors.Is(err, ErrInvalidDPoPProof) {
		t.Fatalf("untrusted proxy headers err = %v; want ErrInvalidDPoPProof", err)
	}
}

func TestTokenConfirmationJKTRejectsExplicitNull(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	parsePayload := func(t *testing.T, payload string) jwt.Token {
		t.Helper()
		tok, err := jwt.Parse([]byte(payload), jwt.WithVerify(false), jwt.WithValidate(false))
		if err != nil {
			t.Fatalf("jwt.Parse(%s): %v", payload, err)
		}
		return tok
	}

	// Only omitted cnf is treated as unbound.
	jkt, err := tokenConfirmationJKT(parsePayload(t, `{"sub":"sys_1","iat":`+jsonNumber(now.Unix())+`}`))
	if err != nil || jkt != "" {
		t.Fatalf("omitted cnf => (%q, %v); want (\"\", nil)", jkt, err)
	}

	// Valid cnf.jkt is preserved.
	jkt, err = tokenConfirmationJKT(parsePayload(t, `{"sub":"sys_1","cnf":{"jkt":"valid-thumbprint"}}`))
	if err != nil || jkt != "valid-thumbprint" {
		t.Fatalf("valid cnf.jkt => (%q, %v); want (\"valid-thumbprint\", nil)", jkt, err)
	}

	// Explicit null, empty {}, malformed types, invalid jkt, and unsupported
	// RFC 7800/8705 confirmation members must fail closed with ErrToken.
	for _, payload := range []string{
		`{"sub":"sys_1","cnf":null}`,
		`{"sub":"sys_1","cnf":{}}`,
		`{"sub":"sys_1","cnf":{"jkt":null}}`,
		`{"sub":"sys_1","cnf":"not-an-object"}`,
		`{"sub":"sys_1","cnf":[]}`,
		`{"sub":"sys_1","cnf":{"jkt":123}}`,
		`{"sub":"sys_1","cnf":{"jkt":""}}`,
		`{"sub":"sys_1","cnf":{"jkt":"   "}}`,
		`{"sub":"sys_1","cnf":{"jkt":"abc def"}}`,
		`{"sub":"sys_1","cnf":{"jkt":" abc"}}`,
		`{"sub":"sys_1","cnf":{"x5t#S256":"abc"}}`,
		`{"sub":"sys_1","cnf":{"jkt":"abc","x5t#S256":"def"}}`,
		`{"sub":"sys_1","cnf":{"jwk":{"kty":"OKP"}}}`,
		`{"sub":"sys_1","cnf":{"jwe":"enc"}}`,
		`{"sub":"sys_1","cnf":{"kid":"k1"}}`,
		`{"sub":"sys_1","cnf":{"jku":"https://auth.example/jwks"}}`,
	} {
		jkt, err := tokenConfirmationJKT(parsePayload(t, payload))
		if !errors.Is(err, ErrToken) || jkt != "" {
			t.Fatalf("payload %s => (%q, %v); want (\"\", ErrToken)", payload, jkt, err)
		}
	}
}

func jsonNumber(v int64) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func TestBearerAndDPoPChallengeConsistency(t *testing.T) {
	proofErrors := []struct {
		err      error
		wantDPoP string
	}{
		{ErrMissingDPoPProof, `DPoP algs="ES256 EdDSA", error="invalid_request"`},
		{ErrDuplicateDPoPProof, `DPoP algs="ES256 EdDSA", error="invalid_request"`},
		{ErrInvalidDPoPProof, `DPoP algs="ES256 EdDSA", error="invalid_dpop_proof"`},
		{ErrDPoPProofReplayed, `DPoP algs="ES256 EdDSA", error="invalid_dpop_proof"`},
	}
	for _, tc := range proofErrors {
		if got := BearerChallenge(tc.err); got != ` error="invalid_request"` {
			t.Errorf("BearerChallenge(%v) = %q; want invalid_request", tc.err, got)
		}
		if got := DPoPChallenge(tc.err); got != tc.wantDPoP {
			t.Errorf("DPoPChallenge(%v) = %q; want %q", tc.err, got, tc.wantDPoP)
		}
	}
	for _, err := range []error{ErrToken, ErrDPoPBindingMismatch, ErrDPoPRequired, ErrDPoPUnboundToken} {
		if got := BearerChallenge(err); got != ` error="invalid_token"` {
			t.Errorf("BearerChallenge(%v) = %q; want invalid_token", err, got)
		}
		if got := DPoPChallenge(err); got != `DPoP algs="ES256 EdDSA", error="invalid_token"` {
			t.Errorf("DPoPChallenge(%v) = %q; want invalid_token", err, got)
		}
	}
}
