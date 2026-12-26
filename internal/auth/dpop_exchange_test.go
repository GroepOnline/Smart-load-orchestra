package auth

import (
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lestrrat-go/jwx/v4/jwa"
	"github.com/lestrrat-go/jwx/v4/jws"
	"github.com/lestrrat-go/jwx/v4/jwt"
)

func TestSignDPoPProofAndThumbprint(t *testing.T) {
	ecKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate ec key: %v", err)
	}
	_, edPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate ed25519 key: %v", err)
	}

	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	t.Run("ES256 proof with ath and nonce", func(t *testing.T) {
		proof, err := SignDPoPProof(ecKey, "post", "https://api.example.com/v1/items?page=2#frag", "tok-123", "nonce-abc", now, rand.Reader)
		if err != nil {
			t.Fatalf("SignDPoPProof: %v", err)
		}
		msg, err := jws.ParseString(proof)
		if err != nil {
			t.Fatalf("parse jws: %v", err)
		}
		hdr := msg.Signatures()[0].ProtectedHeaders()
		typ, ok := hdr.Type()
		if !ok || typ != "dpop+jwt" {
			t.Fatalf("expected typ=dpop+jwt, got %q", typ)
		}
		parsed, err := jwt.ParseString(proof, jwt.WithKey(jwa.ES256(), &ecKey.PublicKey), jwt.WithValidate(false))
		if err != nil {
			t.Fatalf("verify ES256 proof: %v", err)
		}
		htm, _ := jwt.Get[string](parsed, "htm")
		htu, _ := jwt.Get[string](parsed, "htu")
		ath, _ := jwt.Get[string](parsed, "ath")
		nonce, _ := jwt.Get[string](parsed, "nonce")
		if htm != "POST" || htu != "https://api.example.com/v1/items" || ath != AccessTokenHash("tok-123") || nonce != "nonce-abc" {
			t.Fatalf("unexpected dpop claims: htm=%q htu=%q ath=%q nonce=%q", htm, htu, ath, nonce)
		}
		jkt, err := JWKThumbprint(&ecKey.PublicKey)
		if err != nil || len(jkt) < 40 {
			t.Fatalf("unexpected thumbprint: %q err=%v", jkt, err)
		}
	})

	t.Run("EdDSA proof", func(t *testing.T) {
		proof, err := SignDPoPProof(edPriv, "GET", "https://api.example.com/v1/status", "", "", now, rand.Reader)
		if err != nil {
			t.Fatalf("SignDPoPProof EdDSA: %v", err)
		}
		if _, err := jwt.ParseString(proof, jwt.WithKey(jwa.EdDSA(), edPriv.Public()), jwt.WithValidate(false)); err != nil {
			t.Fatalf("verify EdDSA proof: %v", err)
		}
		jkt, err := JWKThumbprint(edPriv.Public())
		if err != nil || len(jkt) < 40 {
			t.Fatalf("unexpected EdDSA thumbprint: %q err=%v", jkt, err)
		}
	})
}

func TestOAuthTokenSource_DPoPNonceRetryAndExchangeToken(t *testing.T) {
	clientKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate client key: %v", err)
	}
	dpopKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate dpop key: %v", err)
	}

	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			http.Error(w, "bad form", http.StatusBadRequest)
			return
		}
		dpopHdr := r.Header.Get("DPoP")
		if dpopHdr == "" {
			http.Error(w, "missing dpop", http.StatusBadRequest)
			return
		}
		parsedProof, err := jwt.ParseString(dpopHdr, jwt.WithKey(jwa.ES256(), &dpopKey.PublicKey), jwt.WithValidate(false))
		if err != nil {
			http.Error(w, "invalid dpop", http.StatusBadRequest)
			return
		}
		nonce, _ := jwt.Get[string](parsedProof, "nonce")
		n := calls.Add(1)
		if nonce == "" {
			w.Header().Set("DPoP-Nonce", "server-nonce-1")
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": "use_dpop_nonce"})
			return
		}
		if nonce != "server-nonce-1" {
			http.Error(w, "wrong nonce", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.Form.Get("grant_type") {
		case "client_credentials":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token": "dpop-cc-token",
				"token_type":   "DPoP",
				"expires_in":   300,
			})
		case TokenExchangeGrantType:
			if r.Form.Get("subject_token") != "user-subject-tok" || r.Form.Get("resource") != "https://downstream.example.com" || r.Form.Get("scope") != "items:read" {
				http.Error(w, "unexpected exchange params", http.StatusBadRequest)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token":      "delegated-tok-xyz",
				"token_type":        "DPoP",
				"issued_token_type": AccessTokenType,
				"expires_in":        180,
				"scope":             "items:read",
			})
		default:
			t.Errorf("unexpected grant_type on call %d: %s", n, r.Form.Get("grant_type"))
			http.Error(w, "bad grant", http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	src, err := NewOAuthTokenSource(OAuthTokenSourceConfig{
		TokenURL:   srv.URL + "/oauth/token",
		ClientID:   "svc-orchestra",
		PrivateKey: clientKey,
		KeyID:      "kid-1",
		DPoPKey:    dpopKey,
		Resource:   "https://api.example.com",
		Scope:      "api:read",
	})
	if err != nil {
		t.Fatalf("NewOAuthTokenSource: %v", err)
	}

	tok, err := src.Token(context.Background())
	if err != nil {
		t.Fatalf("Token: %v", err)
	}
	if tok != "dpop-cc-token" || src.TokenType() != "DPoP" {
		t.Fatalf("expected dpop-cc-token/DPoP, got %q/%q", tok, src.TokenType())
	}

	exRes, err := src.ExchangeToken(context.Background(), TokenExchangeRequest{
		SubjectToken: "user-subject-tok",
		Resource:     "https://downstream.example.com",
		Scope:        "items:read",
	})
	if err != nil {
		t.Fatalf("ExchangeToken: %v", err)
	}
	if exRes.AccessToken != "delegated-tok-xyz" || exRes.TokenType != "DPoP" || exRes.Scope != "items:read" || exRes.ExpiresIn != 180*time.Second {
		t.Fatalf("unexpected exchange result: %+v", exRes)
	}
	if strings.Contains(src.Redact("leaked delegated-tok-xyz"), "delegated-tok-xyz") {
		t.Fatal("expected exchanged token to be redacted")
	}
	proof, err := src.DPoPProof("GET", "https://downstream.example.com/v1/items", exRes.AccessToken, "")
	if err != nil || proof == "" {
		t.Fatalf("DPoPProof failed: %v", err)
	}
}

func TestNormalizeDPoPHTUStripsUserinfo(t *testing.T) {
	got, err := NormalizeDPoPHTU("https://alice:secret@api.example.com/v1/items?page=1#frag")
	if err != nil {
		t.Fatalf("NormalizeDPoPHTU: %v", err)
	}
	if got != "https://api.example.com/v1/items" {
		t.Fatalf("expected userinfo stripped, got %q", got)
	}
}

func TestExchangeTokenHonorsTimeoutOnHangingServer(t *testing.T) {
	unblock := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-unblock:
		}
	}))
	defer srv.Close()
	defer close(unblock)

	src, err := NewOAuthTokenSource(OAuthTokenSourceConfig{
		TokenURL:     srv.URL + "/oauth/token",
		ClientID:     "svc-orchestra",
		ClientSecret: "secret-123",
		Timeout:      50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewOAuthTokenSource: %v", err)
	}
	start := time.Now()
	_, err = src.ExchangeToken(context.Background(), TokenExchangeRequest{SubjectToken: "sub-tok"})
	if err == nil {
		t.Fatal("expected timeout error from hanging token endpoint, got nil")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected errors.Is(err, context.DeadlineExceeded), got %v", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("ExchangeToken did not honor configured timeout: took %v", elapsed)
	}
}

func TestExchangeTokenRejectsOverflowExpiresIn(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token": "tok-overflow",
			"token_type":   "Bearer",
			"expires_in":   int64(1<<62 - 1),
		})
	}))
	defer srv.Close()

	src, err := NewOAuthTokenSource(OAuthTokenSourceConfig{
		TokenURL:     srv.URL + "/oauth/token",
		ClientID:     "svc-orchestra",
		ClientSecret: "secret-123",
	})
	if err != nil {
		t.Fatalf("NewOAuthTokenSource: %v", err)
	}
	if _, err := src.ExchangeToken(context.Background(), TokenExchangeRequest{SubjectToken: "sub-tok"}); err == nil {
		t.Fatal("expected error for overflowing expires_in, got nil")
	}
}

func TestNormalizeDPoPHTUNormalizesSchemeAndHostCase(t *testing.T) {
	got, err := NormalizeDPoPHTU("HTTPS://API.EXAMPLE.COM:8443/v1/Items?page=1#frag")
	if err != nil {
		t.Fatalf("NormalizeDPoPHTU: %v", err)
	}
	if got != "https://api.example.com:8443/v1/Items" {
		t.Fatalf("expected lowercase scheme and host, got %q", got)
	}
}

func TestJWKThumbprintRejectsNilECPublicKey(t *testing.T) {
	var nilEC *ecdsa.PublicKey
	if _, err := JWKThumbprint(nilEC); err == nil {
		t.Fatal("expected error for nil *ecdsa.PublicKey, got nil")
	}
}

type failingRandReader struct {
	err error
}

func (f failingRandReader) Read(_ []byte) (int, error) {
	return 0, f.err
}

func TestAttachTokenDPoPHeaderPreservesWrappedCauseAndPrefix(t *testing.T) {
	ecKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate ec key: %v", err)
	}
	errSentinel := errors.New("entropy unavailable: secret-assertion-xyz")
	src, err := NewOAuthTokenSource(OAuthTokenSourceConfig{
		TokenURL:     "https://auth.example.com/oauth/token",
		ClientID:     "svc-orchestra",
		ClientSecret: "secret-123",
		DPoPKey:      ecKey,
		Rand:         failingRandReader{err: errSentinel},
	})
	if err != nil {
		t.Fatalf("NewOAuthTokenSource: %v", err)
	}
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, "https://auth.example.com/oauth/token", http.NoBody)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	err = src.attachTokenDPoPHeader(req, "", "secret-assertion-xyz")
	if err == nil {
		t.Fatal("expected signing error, got nil")
	}
	if !errors.Is(err, errSentinel) {
		t.Fatalf("expected errors.Is(err, errSentinel) to be true, got %v", err)
	}
	if strings.Count(err.Error(), "auth:") != 1 {
		t.Fatalf("expected single auth: prefix, got %q", err.Error())
	}
	if strings.Contains(err.Error(), "secret-assertion-xyz") {
		t.Fatalf("expected assertion redacted from error message, got %q", err.Error())
	}

	// Also verify errors already carrying an "auth: " prefix are not double-prefixed.
	src.tokenURL = "ftp://invalid.example.com/oauth/token"
	err = src.attachTokenDPoPHeader(req, "", "secret-assertion-xyz")
	if err == nil {
		t.Fatal("expected invalid tokenURL error, got nil")
	}
	if strings.Count(err.Error(), "auth:") != 1 {
		t.Fatalf("expected single auth: prefix for auth-prefixed cause, got %q", err.Error())
	}
}

func TestExchangeTokenAllowsMissingExpiresInAndRejectsNonPositive(t *testing.T) {
	t.Run("missing expires_in succeeds", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token":      "delegated-no-exp",
				"token_type":        "Bearer",
				"issued_token_type": AccessTokenType,
			})
		}))
		defer srv.Close()

		src, err := NewOAuthTokenSource(OAuthTokenSourceConfig{
			TokenURL:     srv.URL + "/oauth/token",
			ClientID:     "svc-orchestra",
			ClientSecret: "secret-123",
		})
		if err != nil {
			t.Fatalf("NewOAuthTokenSource: %v", err)
		}
		res, err := src.ExchangeToken(context.Background(), TokenExchangeRequest{SubjectToken: "sub-tok"})
		if err != nil {
			t.Fatalf("ExchangeToken: %v", err)
		}
		if res.AccessToken != "delegated-no-exp" || res.ExpiresIn != 0 {
			t.Fatalf("unexpected exchange result: %+v", res)
		}
	})

	t.Run("explicit zero, negative, or null expires_in rejected", func(t *testing.T) {
		for _, badVal := range []any{int64(0), int64(-10), nil} {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]any{
					"access_token": "delegated-bad-exp",
					"token_type":   "Bearer",
					"expires_in":   badVal,
				})
			}))
			src, err := NewOAuthTokenSource(OAuthTokenSourceConfig{
				TokenURL:     srv.URL + "/oauth/token",
				ClientID:     "svc-orchestra",
				ClientSecret: "secret-123",
			})
			if err != nil {
				srv.Close()
				t.Fatalf("NewOAuthTokenSource: %v", err)
			}
			_, exErr := src.ExchangeToken(context.Background(), TokenExchangeRequest{SubjectToken: "sub-tok"})
			srv.Close()
			if exErr == nil {
				t.Fatalf("expected error for expires_in=%v, got nil", badVal)
			}
		}
	})
}

func TestExchangeTokenTrimsFieldsAndRedactsWhitespacePaddedTokens(t *testing.T) {
	var gotSubType, gotActorType, gotResource, gotSub, gotActor string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			http.Error(w, "bad form", http.StatusBadRequest)
			return
		}
		gotSub = r.Form.Get("subject_token")
		gotSubType = r.Form.Get("subject_token_type")
		gotActor = r.Form.Get("actor_token")
		gotActorType = r.Form.Get("actor_token_type")
		gotResource = r.Form.Get("resource")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(map[string]string{
			"error":        "rejected sub-secret-val actor-secret-val echoed-access-val",
			"access_token": "  echoed-access-val  ",
		})
	}))
	defer srv.Close()

	src, err := NewOAuthTokenSource(OAuthTokenSourceConfig{
		TokenURL:     srv.URL + "/oauth/token",
		ClientID:     "svc-orchestra",
		ClientSecret: "secret-123",
		Resource:     "https://default-resource.example.com",
	})
	if err != nil {
		t.Fatalf("NewOAuthTokenSource: %v", err)
	}
	_, exErr := src.ExchangeToken(context.Background(), TokenExchangeRequest{
		SubjectToken:     "  sub-secret-val \n",
		SubjectTokenType: "   ",
		ActorToken:       "\t actor-secret-val  ",
		ActorTokenType:   "  \t ",
		Resource:         "   ",
	})
	if exErr == nil {
		t.Fatal("expected HTTP 400 error, got nil")
	}
	if gotSub != "sub-secret-val" || gotActor != "actor-secret-val" {
		t.Fatalf("expected trimmed tokens in form, got sub=%q actor=%q", gotSub, gotActor)
	}
	if gotSubType != AccessTokenType || gotActorType != AccessTokenType {
		t.Fatalf("expected default token types for whitespace-only inputs, got subType=%q actorType=%q", gotSubType, gotActorType)
	}
	if gotResource != "https://default-resource.example.com" {
		t.Fatalf("expected fallback s.resource for whitespace-only Resource, got %q", gotResource)
	}
	for _, secret := range []string{"sub-secret-val", "actor-secret-val", "echoed-access-val"} {
		if strings.Contains(exErr.Error(), secret) {
			t.Fatalf("expected %q redacted from error %q", secret, exErr.Error())
		}
	}
}

func TestTokenExchangeAndClientCredentialsPreserveWrappedCauses(t *testing.T) {
	t.Run("ExchangeToken preserves context.Canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		src, err := NewOAuthTokenSource(OAuthTokenSourceConfig{
			TokenURL:     "https://auth.example.com/oauth/token",
			ClientID:     "svc-orchestra",
			ClientSecret: "secret-123",
		})
		if err != nil {
			t.Fatalf("NewOAuthTokenSource: %v", err)
		}
		_, exErr := src.ExchangeToken(ctx, TokenExchangeRequest{SubjectToken: "sub-tok"})
		if !errors.Is(exErr, context.Canceled) {
			t.Fatalf("expected errors.Is(err, context.Canceled), got %v", exErr)
		}
	})

	t.Run("client_credentials preserves signing cause", func(t *testing.T) {
		ecKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatalf("generate ec key: %v", err)
		}
		errEntropy := errors.New("rng down")
		src, err := NewOAuthTokenSource(OAuthTokenSourceConfig{
			TokenURL:   "https://auth.example.com/oauth/token",
			ClientID:   "svc-orchestra",
			PrivateKey: ecKey,
			Rand:       failingRandReader{err: errEntropy},
		})
		if err != nil {
			t.Fatalf("NewOAuthTokenSource: %v", err)
		}
		_, tokErr := src.Token(context.Background())
		if !errors.Is(tokErr, errEntropy) {
			t.Fatalf("expected errors.Is(err, errEntropy), got %v", tokErr)
		}
	})
}
