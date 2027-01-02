package auth

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/lestrrat-go/jwx/v4/jwa"
	"github.com/lestrrat-go/jwx/v4/jwk"
	"github.com/lestrrat-go/jwx/v4/jws"
	"github.com/lestrrat-go/jwx/v4/jwt"

	pkgauth "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
)

func mustGenerateBenchKeys(b *testing.B) (*ecdsa.PrivateKey, ed25519.PrivateKey) {
	b.Helper()
	ecKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		b.Fatalf("generate P-256 key: %v", err)
	}
	_, edKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		b.Fatalf("generate Ed25519 key: %v", err)
	}
	return ecKey, edKey
}

func benchDPoPVerifyProof(b *testing.B, signer crypto.Signer, accessTok string) {
	b.Helper()
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	verifier, err := NewDPoPVerifier(DPoPVerifierConfig{
		ClockSkew: time.Minute,
		Now:       func() time.Time { return now },
	})
	if err != nil {
		b.Fatal(err)
	}
	jkt, err := pkgauth.JWKThumbprint(signer.Public())
	if err != nil {
		b.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "https://orchestra.chefgroep.online/v1/control/pools?limit=10", nil)
	proof, err := pkgauth.SignDPoPProof(signer, http.MethodPost, "https://orchestra.chefgroep.online/v1/control/pools", accessTok, "", now, rand.Reader)
	if err != nil {
		b.Fatal(err)
	}
	if err := verifier.VerifyProof(req, proof, accessTok, jkt); err != nil {
		b.Fatalf("warmup VerifyProof: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := verifier.VerifyProof(req, proof, accessTok, jkt); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDPoPVerifyProofEdDSA(b *testing.B) {
	_, edKey := mustGenerateBenchKeys(b)
	benchDPoPVerifyProof(b, edKey, "bench-access-token-eddsa-123")
}

func BenchmarkDPoPVerifyProofES256(b *testing.B) {
	ecKey, _ := mustGenerateBenchKeys(b)
	benchDPoPVerifyProof(b, ecKey, "bench-access-token-es256-123")
}

func BenchmarkDPoPVerifyProofPublicBaseURL(b *testing.B) {
	_, edKey := mustGenerateBenchKeys(b)
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	verifier, err := NewDPoPVerifier(DPoPVerifierConfig{
		ClockSkew:     time.Minute,
		PublicBaseURL: "https://orchestra.chefgroep.online/api",
		Now:           func() time.Time { return now },
	})
	if err != nil {
		b.Fatal(err)
	}
	jkt, err := pkgauth.JWKThumbprint(edKey.Public())
	if err != nil {
		b.Fatal(err)
	}
	const accessTok = "bench-access-token-publicbase-123"
	req := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8080/v1/control/pools", nil)
	proof, err := pkgauth.SignDPoPProof(edKey, http.MethodGet, "https://orchestra.chefgroep.online/api/v1/control/pools", accessTok, "", now, rand.Reader)
	if err != nil {
		b.Fatal(err)
	}
	if err := verifier.VerifyProof(req, proof, accessTok, jkt); err != nil {
		b.Fatalf("warmup VerifyProof: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := verifier.VerifyProof(req, proof, accessTok, jkt); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDPoPReplayCacheSteadyState(b *testing.B) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	cache, err := NewDPoPReplayCache(256, 30*time.Second, func() time.Time { return now })
	if err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()
	const jkt = "NzbLsXh8uDCcd-6MNwXF4W_7noWXFZAfHkxZsRGC9Xs"
	jtis := make([]string, 512)
	for i := range jtis {
		jtis[i] = "jti-" + strconv.Itoa(i)
	}

	b.ReportAllocs()
	b.ResetTimer()
	i := 0
	for b.Loop() {
		now = now.Add(200 * time.Millisecond)
		outcome, err := cache.CheckAndRecord(ctx, jtis[i&511], jkt)
		if err != nil || outcome != DPoPReplayFresh {
			b.Fatalf("CheckAndRecord: outcome=%v err=%v", outcome, err)
		}
		i++
	}
}

func BenchmarkDPoPReplayCacheDuplicate(b *testing.B) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	cache, err := NewDPoPReplayCache(256, 5*time.Minute, func() time.Time { return now })
	if err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()
	const jkt = "NzbLsXh8uDCcd-6MNwXF4W_7noWXFZAfHkxZsRGC9Xs"
	if _, err := cache.CheckAndRecord(ctx, "jti-hot", jkt); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		outcome, err := cache.CheckAndRecord(ctx, "jti-hot", jkt)
		if err != nil || outcome != DPoPReplayDuplicate {
			b.Fatalf("CheckAndRecord: outcome=%v err=%v", outcome, err)
		}
	}
}

func BenchmarkJWTVerifierLocalEdDSA(b *testing.B) {
	_, edKey := mustGenerateBenchKeys(b)
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

	pubJWK, err := jwk.Import[jwk.Key](edKey.Public())
	if err != nil {
		b.Fatal(err)
	}
	_ = pubJWK.Set(jwk.KeyIDKey, "kid-bench-1")
	_ = pubJWK.Set(jwk.AlgorithmKey, jwa.EdDSA())
	set := jwk.NewSet()
	if err := set.AddKey(pubJWK); err != nil {
		b.Fatal(err)
	}

	verifier, err := NewVerifier(
		KeySetSourceFunc(func(_ context.Context) (jwk.Set, error) {
			return set, nil
		}),
		VerifierConfig{
			Audience:           "https://orchestra.chefgroep.online",
			Issuer:             "https://auth.chefgroep.online",
			MaxTokenTTL:        15 * time.Minute,
			KeyRefresh:         5 * time.Minute,
			MinRefreshInterval: time.Second,
			Now:                func() time.Time { return now },
		},
	)
	if err != nil {
		b.Fatal(err)
	}

	tok, err := jwt.NewBuilder().
		Issuer("https://auth.chefgroep.online").
		Audience([]string{"https://orchestra.chefgroep.online"}).
		Subject("sys_01J9Z000000000000000000001").
		IssuedAt(now.Add(-time.Minute)).
		Expiration(now.Add(10*time.Minute)).
		Claim("scope", "control:read control:write").
		Build()
	if err != nil {
		b.Fatal(err)
	}
	hdrs := jws.NewHeaders()
	_ = hdrs.Set(jws.KeyIDKey, "kid-bench-1")
	rawBytes, err := jwt.Sign(tok, jwt.WithKey(jwa.EdDSA(), edKey, jws.WithProtectedHeaders(hdrs)))
	if err != nil {
		b.Fatal(err)
	}
	raw := string(rawBytes)

	ctx := context.Background()
	if _, err := verifier.Verify(ctx, raw, "sys_01J9Z000000000000000000001"); err != nil {
		b.Fatalf("warmup Verify: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := verifier.Verify(ctx, raw, "sys_01J9Z000000000000000000001"); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRequireAuthenticationBearer(b *testing.B) {
	p := &Principal{
		Subject: "sys_01J9Z000000000000000000001",
		Method:  MethodNodeJWT,
	}
	auth := AuthenticatorFunc(func(_ context.Context, _ *http.Request, _ string) (*Principal, error) {
		return p, nil
	})
	handler := RequireAuthentication(auth, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	req := httptest.NewRequest(http.MethodGet, "https://orchestra.chefgroep.online/v1/control/pools", nil)
	req.Header.Set("Authorization", "Bearer header.payload.signature")

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusNoContent {
			b.Fatalf("status = %d; want 204", rec.Code)
		}
	}
}

func BenchmarkRequireAuthenticationDPoPNode(b *testing.B) {
	_, edKey := mustGenerateBenchKeys(b)
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

	pubJWK, err := jwk.Import[jwk.Key](edKey.Public())
	if err != nil {
		b.Fatal(err)
	}
	_ = pubJWK.Set(jwk.KeyIDKey, "kid-node-1")
	_ = pubJWK.Set(jwk.AlgorithmKey, jwa.EdDSA())
	set := jwk.NewSet()
	if err := set.AddKey(pubJWK); err != nil {
		b.Fatal(err)
	}
	jkt, err := pkgauth.JWKThumbprint(edKey.Public())
	if err != nil {
		b.Fatal(err)
	}

	jwtVerifier, err := NewVerifier(
		KeySetSourceFunc(func(_ context.Context) (jwk.Set, error) {
			return set, nil
		}),
		VerifierConfig{
			Audience:           "https://orchestra.chefgroep.online",
			Issuer:             "https://auth.chefgroep.online",
			MaxTokenTTL:        15 * time.Minute,
			KeyRefresh:         5 * time.Minute,
			MinRefreshInterval: time.Second,
			Now:                func() time.Time { return now },
		},
	)
	if err != nil {
		b.Fatal(err)
	}
	dpopVerifier, err := NewDPoPVerifier(DPoPVerifierConfig{
		ClockSkew: time.Minute,
		Now:       func() time.Time { return now },
	})
	if err != nil {
		b.Fatal(err)
	}
	nodeAuth, err := NewNodeAuthenticator(jwtVerifier, nil)
	if err != nil {
		b.Fatal(err)
	}
	nodeAuth.DPoP = dpopVerifier

	tok, err := jwt.NewBuilder().
		Issuer("https://auth.chefgroep.online").
		Audience([]string{"https://orchestra.chefgroep.online"}).
		Subject("sys_01J9Z000000000000000000001").
		IssuedAt(now.Add(-time.Minute)).
		Expiration(now.Add(10*time.Minute)).
		Claim("cnf", map[string]any{"jkt": jkt}).
		Build()
	if err != nil {
		b.Fatal(err)
	}
	hdrs := jws.NewHeaders()
	_ = hdrs.Set(jws.KeyIDKey, "kid-node-1")
	rawBytes, err := jwt.Sign(tok, jwt.WithKey(jwa.EdDSA(), edKey, jws.WithProtectedHeaders(hdrs)))
	if err != nil {
		b.Fatal(err)
	}
	accessTok := string(rawBytes)
	proof, err := pkgauth.SignDPoPProof(edKey, http.MethodPost, "https://orchestra.chefgroep.online/v1/node/heartbeat", accessTok, "", now, rand.Reader)
	if err != nil {
		b.Fatal(err)
	}

	handler := RequireAuthentication(nodeAuth, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	req := httptest.NewRequest(http.MethodPost, "https://orchestra.chefgroep.online/v1/node/heartbeat", nil)
	req.Header.Set("Authorization", fmt.Sprintf("DPoP %s", accessTok))
	req.Header.Set("DPoP", proof)

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusNoContent {
		b.Fatalf("warmup status = %d; want 204", rec.Code)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		r := httptest.NewRecorder()
		handler.ServeHTTP(r, req)
		if r.Code != http.StatusNoContent {
			b.Fatalf("status = %d; want 204", r.Code)
		}
	}
}
