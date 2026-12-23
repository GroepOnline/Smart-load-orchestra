package auth

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lestrrat-go/jwx/v4/jwa"
	"github.com/lestrrat-go/jwx/v4/jwk"
	"github.com/lestrrat-go/jwx/v4/jws"
	"github.com/lestrrat-go/jwx/v4/jwt"
)

func signSLOStandardWebhook(t *testing.T, id string, ts int64, body []byte, secrets ...string) http.Header {
	t.Helper()
	tsStr := fmt.Sprintf("%d", ts)
	payload := id + "." + tsStr + "." + string(body)
	var sigs []string
	for _, s := range secrets {
		key, err := decodeWebhookSecret(s)
		if err != nil {
			t.Fatalf("decode secret: %v", err)
		}
		mac := hmac.New(sha256.New, key)
		_, _ = mac.Write([]byte(payload))
		sigs = append(sigs, "v1,"+base64.StdEncoding.EncodeToString(mac.Sum(nil)))
	}
	h := http.Header{}
	h.Set("webhook-id", id)
	h.Set("webhook-timestamp", tsStr)
	h.Set("webhook-signature", strings.Join(sigs, " "))
	return h
}

func TestOfflineJWTRejectedAfterAccountSuspendedWebhook(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }

	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate ecdsa key: %v", err)
	}
	privKey, err := jwk.Import[jwk.Key](priv)
	if err != nil {
		t.Fatalf("import priv key: %v", err)
	}
	_ = privKey.Set(jwk.KeyIDKey, "slo-k1")
	_ = privKey.Set(jwk.AlgorithmKey, jwa.ES256())

	pubKey, err := privKey.PublicKey()
	if err != nil {
		t.Fatalf("public key: %v", err)
	}
	set := jwk.NewSet()
	if err := set.AddKey(pubKey); err != nil {
		t.Fatalf("add pub key: %v", err)
	}

	denylist := NewRevocationDenylist(128, nowFn)
	verifier, err := NewVerifier(
		KeySetSourceFunc(func(ctx context.Context) (jwk.Set, error) { return set, nil }),
		VerifierConfig{
			Issuer:             "https://auth.chefgroep.online",
			Audience:           "https://slo.chefgroep.online",
			MaxTokenTTL:        10 * time.Minute,
			KeyRefresh:         5 * time.Minute,
			MinRefreshInterval: time.Second,
			Denylist:           denylist,
			Now:                nowFn,
		},
	)
	if err != nil {
		t.Fatalf("NewVerifier: %v", err)
	}

	tok, err := jwt.NewBuilder().
		Issuer("https://auth.chefgroep.online").
		Audience([]string{"https://slo.chefgroep.online"}).
		Subject("acct_suspended_1").
		JwtID("jti_slo_1").
		IssuedAt(now).
		Expiration(now.Add(5 * time.Minute)).
		Build()
	if err != nil {
		t.Fatalf("build token: %v", err)
	}
	hdrs := jws.NewHeaders()
	_ = hdrs.Set(jws.KeyIDKey, "slo-k1")
	signed, err := jwt.Sign(tok, jwt.WithKey(jwa.ES256(), privKey, jws.WithProtectedHeaders(hdrs)))
	if err != nil {
		t.Fatalf("sign token: %v", err)
	}

	// Before suspension webhook, offline JWT verification succeeds.
	principal, err := verifier.Verify(context.Background(), string(signed), "acct_suspended_1")
	if err != nil {
		t.Fatalf("expected initial Verify to succeed, got %v", err)
	}
	if principal.Subject != "acct_suspended_1" {
		t.Fatalf("unexpected subject %q", principal.Subject)
	}

	oldSecret := "whsec_" + base64.StdEncoding.EncodeToString([]byte("slo-old-signing-secret-32-bytes!"))
	newSecret := "whsec_" + base64.StdEncoding.EncodeToString([]byte("slo-new-signing-secret-32-bytes!"))
	whHandler, err := NewLifecycleWebhookHandler(LifecycleWebhookConfig{
		Secrets:       []string{newSecret, oldSecret},
		Denylist:      denylist,
		RevocationTTL: 10 * time.Minute,
		Now:           nowFn,
	})
	if err != nil {
		t.Fatalf("NewLifecycleWebhookHandler: %v", err)
	}

	// Deliver account.suspended signed with oldSecret (dual-secret rotation).
	body := []byte(`{"type":"account.suspended","data":{"accountId":"acct_suspended_1"}}`)
	req := httptest.NewRequest(http.MethodPost, "/webhooks/auth-lifecycle", bytes.NewReader(body))
	req.Header = signSLOStandardWebhook(t, "msg_slo_1", now.Unix(), body, oldSecret)
	rec := httptest.NewRecorder()
	whHandler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on webhook, got %d: %s", rec.Code, rec.Body.String())
	}

	// Offline JWT verification must now fail immediately with ErrTokenRevoked before MaxTokenTTL.
	_, err = verifier.Verify(context.Background(), string(signed), "acct_suspended_1")
	if !errors.Is(err, ErrTokenRevoked) {
		t.Fatalf("expected ErrTokenRevoked after suspension webhook, got %v", err)
	}
	if StatusCode(err) != http.StatusUnauthorized || ProblemCode(err) != "token_revoked" {
		t.Fatalf("unexpected error mapping: status=%d code=%s", StatusCode(err), ProblemCode(err))
	}

	// Replaying the same webhook-id must be rejected with 401.
	replayReq := httptest.NewRequest(http.MethodPost, "/webhooks/auth-lifecycle", bytes.NewReader(body))
	replayReq.Header = signSLOStandardWebhook(t, "msg_slo_1", now.Unix(), body, oldSecret)
	replayRec := httptest.NewRecorder()
	whHandler.ServeHTTP(replayRec, replayReq)
	if replayRec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 on replayed webhook-id, got %d", replayRec.Code)
	}

	// Invalid signature must be rejected with 401 and must not mutate denylist.
	badBody := []byte(`{"type":"account.suspended","data":{"accountId":"acct_innocent"}}`)
	badReq := httptest.NewRequest(http.MethodPost, "/webhooks/auth-lifecycle", bytes.NewReader(badBody))
	badReq.Header = signSLOStandardWebhook(t, "msg_slo_bad", now.Unix(), badBody, "whsec_d3Jvbmctc2VjcmV0")
	badRec := httptest.NewRecorder()
	whHandler.ServeHTTP(badRec, badReq)
	if badRec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 on invalid signature, got %d", badRec.Code)
	}
	if denylist.IsRevoked("acct_innocent", "") {
		t.Fatal("invalid webhook must not mutate denylist")
	}
}

func TestRevocationDenylistBoundedCapacity(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	d := NewRevocationDenylist(3, func() time.Time { return now })

	d.RevokeSubject("sub_1", 1*time.Minute)
	d.RevokeSubject("sub_2", 5*time.Minute)
	d.RevokeJTI("jti_3", 10*time.Minute)
	d.RevokeSubject("sub_4", 15*time.Minute)

	if d.Len() > 3 {
		t.Fatalf("expected denylist len <= 3, got %d", d.Len())
	}
	if d.IsRevoked("sub_1", "") {
		t.Fatal("expected shortest-lived entry sub_1 to be evicted first")
	}
	if !d.IsRevoked("sub_4", "") || !d.IsRevoked("", "jti_3") {
		t.Fatal("expected newer entries to remain revoked")
	}

	// Re-revoking an existing entry at capacity must extend its expiry without evicting others.
	d.RevokeSubject("sub_2", 20*time.Minute)
	if d.Len() != 3 {
		t.Fatalf("expected denylist len == 3 after re-revoke, got %d", d.Len())
	}
	if !d.IsRevoked("sub_2", "") || !d.IsRevoked("sub_4", "") || !d.IsRevoked("", "jti_3") {
		t.Fatal("expected all 3 active entries to remain revoked when re-revoking at capacity")
	}
	d.RevokeJTI("jti_3", 25*time.Minute)
	if d.Len() != 3 || !d.IsRevoked("sub_2", "") || !d.IsRevoked("sub_4", "") || !d.IsRevoked("", "jti_3") {
		t.Fatal("expected all 3 active entries to remain revoked when re-revoking jti at capacity")
	}
}
