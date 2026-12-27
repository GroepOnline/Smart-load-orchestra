package auth

import (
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
	if cache.CheckAndRecord("", "jkt-1") || cache.CheckAndRecord("jti-1", "") {
		t.Fatal("empty jti or thumbprint accepted")
	}
	if !cache.CheckAndRecord("jti-1", "jkt-1") {
		t.Fatal("fresh tuple rejected")
	}
	if cache.CheckAndRecord("jti-1", "jkt-1") {
		t.Fatal("replayed tuple accepted")
	}
	if !cache.CheckAndRecord("jti-1", "jkt-2") {
		t.Fatal("different thumbprint with same jti rejected")
	}
	if cache.Len() != 2 {
		t.Fatalf("Len() = %d; want 2", cache.Len())
	}

	// Capacity eviction keeps cache bounded at maxEntries.
	now = now.Add(5 * time.Second)
	if !cache.CheckAndRecord("jti-2", "jkt-1") {
		t.Fatal("third entry rejected")
	}
	if cache.Len() != 2 {
		t.Fatalf("Len() after eviction = %d; want 2", cache.Len())
	}

	// Expiry allows reuse after TTL elapses.
	now = now.Add(31 * time.Second)
	if !cache.CheckAndRecord("jti-2", "jkt-1") {
		t.Fatal("expired tuple was not accepted again")
	}

	// Concurrent replay race: only one goroutine wins.
	raceCache, err := NewDPoPReplayCache(64, time.Minute, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	var wins atomic.Int32
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if raceCache.CheckAndRecord("same-jti", "same-jkt") {
				wins.Add(1)
			}
		}()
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
		ReplayCache: cache,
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
			jkt, err := JWKThumbprint(signer.Public())
			if err != nil {
				t.Fatal(err)
			}
			const accessTok = "access-token-value-123"
			req := httptest.NewRequest(http.MethodPost, "https://orchestra.chefgroep.online/v1/control/pools?limit=10", nil)
			proof, err := SignDPoPProof(signer, http.MethodPost, "https://orchestra.chefgroep.online:443/v1/control/pools?limit=10", accessTok, "", now, rand.Reader)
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
		"ath": AccessTokenHash(accessTok),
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
	tok, _ := jwt.NewBuilder().JwtID("jti-priv").IssuedAt(now).Claim("htm", "GET").Claim("htu", "https://orchestra.chefgroep.online/v1/control/pools").Claim("ath", AccessTokenHash(accessTok)).Build()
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
		ReplayCache: cache,
		Now:         func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	const accessTok = "bound-token"
	ecJKT, _ := JWKThumbprint(ecKey.Public())
	edJKT, _ := JWKThumbprint(edKey.Public())
	req := httptest.NewRequest(http.MethodPost, "https://orchestra.chefgroep.online/v1/control/pools", nil)

	// Wrong htm
	pMethod, _ := SignDPoPProof(ecKey, http.MethodGet, "https://orchestra.chefgroep.online/v1/control/pools", accessTok, "", now, rand.Reader)
	if err := verifier.VerifyProof(req, pMethod, accessTok, ecJKT); !errors.Is(err, ErrInvalidDPoPProof) {
		t.Fatalf("wrong htm err = %v; want ErrInvalidDPoPProof", err)
	}

	// Wrong htu
	pURL, _ := SignDPoPProof(ecKey, http.MethodPost, "https://orchestra.chefgroep.online/v1/control/other", accessTok, "", now, rand.Reader)
	if err := verifier.VerifyProof(req, pURL, accessTok, ecJKT); !errors.Is(err, ErrInvalidDPoPProof) {
		t.Fatalf("wrong htu err = %v; want ErrInvalidDPoPProof", err)
	}

	// Wrong ath
	pATH, _ := SignDPoPProof(ecKey, http.MethodPost, "https://orchestra.chefgroep.online/v1/control/pools", "different-token", "", now, rand.Reader)
	if err := verifier.VerifyProof(req, pATH, accessTok, ecJKT); !errors.Is(err, ErrInvalidDPoPProof) {
		t.Fatalf("wrong ath err = %v; want ErrInvalidDPoPProof", err)
	}

	// Out-of-window iat (past and future)
	pOld, _ := SignDPoPProof(ecKey, http.MethodPost, "https://orchestra.chefgroep.online/v1/control/pools", accessTok, "", now.Add(-61*time.Second), rand.Reader)
	if err := verifier.VerifyProof(req, pOld, accessTok, ecJKT); !errors.Is(err, ErrInvalidDPoPProof) {
		t.Fatalf("old iat err = %v; want ErrInvalidDPoPProof", err)
	}
	pFuture, _ := SignDPoPProof(ecKey, http.MethodPost, "https://orchestra.chefgroep.online/v1/control/pools", accessTok, "", now.Add(61*time.Second), rand.Reader)
	if err := verifier.VerifyProof(req, pFuture, accessTok, ecJKT); !errors.Is(err, ErrInvalidDPoPProof) {
		t.Fatalf("future iat err = %v; want ErrInvalidDPoPProof", err)
	}

	// Wrong cnf.jkt thumbprint -> ErrDPoPBindingMismatch, does NOT pollute replay cache
	pMismatch, _ := SignDPoPProof(ecKey, http.MethodPost, "https://orchestra.chefgroep.online/v1/control/pools", accessTok, "", now, rand.Reader)
	if err := verifier.VerifyProof(req, pMismatch, accessTok, edJKT); !errors.Is(err, ErrDPoPBindingMismatch) {
		t.Fatalf("thumbprint mismatch err = %v; want ErrDPoPBindingMismatch", err)
	}
	if cache.Len() != 0 {
		t.Fatalf("replay cache polluted by rejected proofs: Len() = %d; want 0", cache.Len())
	}
}

func TestDPoPVerifierReverseProxyHTUNormalization(t *testing.T) {
	_, edKey := generateTestDPoPKeys(t)
	jkt, _ := JWKThumbprint(edKey.Public())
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
	proofBase, _ := SignDPoPProof(edKey, http.MethodGet, "https://orchestra.chefgroep.online/api/v1/control/pools", accessTok, "", now, rand.Reader)
	if err := vBase.VerifyProof(reqInternal, proofBase, accessTok, jkt); err != nil {
		t.Fatalf("PublicBaseURL VerifyProof: %v", err)
	}

	// 2. TrustProxyHeaders honors X-Forwarded-Proto and X-Forwarded-Host.
	vProxy, err := NewDPoPVerifier(DPoPVerifierConfig{
		ClockSkew:         time.Minute,
		TrustProxyHeaders: true,
		Now:               func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	reqProxied := httptest.NewRequest(http.MethodGet, "http://10.0.0.5:8080/v1/telemetry/events?limit=5", nil)
	reqProxied.Header.Set("X-Forwarded-Proto", "https, http")
	reqProxied.Header.Set("X-Forwarded-Host", "orchestra.chefgroep.online, internal.local")
	proofProxied, _ := SignDPoPProof(edKey, http.MethodGet, "https://orchestra.chefgroep.online/v1/telemetry/events", accessTok, "", now, rand.Reader)
	if err := vProxy.VerifyProof(reqProxied, proofProxied, accessTok, jkt); err != nil {
		t.Fatalf("TrustProxyHeaders VerifyProof: %v", err)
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
