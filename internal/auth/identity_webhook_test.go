package auth_test

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
	"github.com/lestrrat-go/jwx/v4/jwa"
	"github.com/lestrrat-go/jwx/v4/jwk"
	"github.com/lestrrat-go/jwx/v4/jws"
	"github.com/lestrrat-go/jwx/v4/jwt"
)

func mintSignedTestJWT(t *testing.T, priv ed25519.PrivateKey, sub string, iat, exp time.Time) string {
	t.Helper()
	tok, err := jwt.NewBuilder().
		Issuer("chef-test-issuer").
		Audience([]string{"plane-control-test"}).
		Subject(sub).
		IssuedAt(iat).
		Expiration(exp).
		Claim("scope", "control:read").
		Build()
	if err != nil {
		t.Fatal(err)
	}
	hdr := jws.NewHeaders()
	if err := hdr.Set("kid", "test-key-1"); err != nil {
		t.Fatal(err)
	}
	raw, err := jwt.Sign(tok, jwt.WithKey(jwa.EdDSA(), priv, jws.WithProtectedHeaders(hdr)))
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func TestIdentityWebhookRevokesOfflineJWTs(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	jwkKey, err := jwk.Import[jwk.Key](pub)
	if err != nil {
		t.Fatal(err)
	}
	if err := jwkKey.Set(jwk.KeyIDKey, "test-key-1"); err != nil {
		t.Fatal(err)
	}
	if err := jwkKey.Set(jwk.AlgorithmKey, jwa.EdDSA()); err != nil {
		t.Fatal(err)
	}
	set := jwk.NewSet()
	if err := set.AddKey(jwkKey); err != nil {
		t.Fatal(err)
	}

	now := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }

	verifier, err := auth.NewVerifier(auth.KeySetSourceFunc(func(context.Context) (jwk.Set, error) {
		return set, nil
	}), auth.VerifierConfig{
		Audience:           "plane-control-test",
		Issuer:             "chef-test-issuer",
		MaxTokenTTL:        10 * time.Minute,
		MinRefreshInterval: time.Second,
		Now:                clock,
	})
	if err != nil {
		t.Fatal(err)
	}

	primarySecret := "whsec_" + base64.StdEncoding.EncodeToString([]byte("slo-primary-webhook-secret-32byt"))
	secondarySecret := "whsec_" + base64.StdEncoding.EncodeToString([]byte("slo-secondary-webhook-secret-32b"))
	primarySigner, err := webhook.NewSigner([]string{primarySecret})
	if err != nil {
		t.Fatal(err)
	}
	dualSigner, err := webhook.NewSigner([]string{
		"whsec_" + base64.StdEncoding.EncodeToString([]byte("retired-webhook-secret-32-bytes!")),
		secondarySecret,
	})
	if err != nil {
		t.Fatal(err)
	}
	receiverVerifier, err := webhook.NewSigner([]string{primarySecret, secondarySecret})
	if err != nil {
		t.Fatal(err)
	}

	handler, err := auth.NewIdentityWebhookHandler(auth.IdentityWebhookConfig{
		Verifier:         receiverVerifier,
		Revocations:      verifier.Revocations(),
		MaxBodyBytes:     16 * 1024,
		DedupeTTL:        10 * time.Minute,
		DedupeMaxEntries: 128,
		Now:              clock,
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	tokA := mintSignedTestJWT(t, priv, "user-a", now.Add(-time.Minute), now.Add(5*time.Minute))
	tokB := mintSignedTestJWT(t, priv, "user-b", now.Add(-time.Minute), now.Add(5*time.Minute))

	// Both tokens verify before any webhook arrives.
	if _, err := verifier.Verify(ctx, tokA, ""); err != nil {
		t.Fatalf("tokA initial verify failed: %v", err)
	}
	if _, err := verifier.Verify(ctx, tokB, ""); err != nil {
		t.Fatalf("tokB initial verify failed: %v", err)
	}

	// Reject stale timestamp (>5m).
	suspendBody := []byte(`{"event_type":"account.suspended","subject_id":"user-a"}`)
	staleReq := httptest.NewRequest(http.MethodPost, "/v1/webhooks/identity", bytes.NewReader(suspendBody))
	if err := primarySigner.ApplyHeaders(staleReq.Header, "msg_stale", now.Add(-6*time.Minute), suspendBody); err != nil {
		t.Fatal(err)
	}
	staleRec := httptest.NewRecorder()
	handler.ServeHTTP(staleRec, staleReq)
	if staleRec.Code != http.StatusUnauthorized {
		t.Fatalf("stale webhook status = %d, want 401", staleRec.Code)
	}

	// Deliver account.suspended signed with rotated secondary secret.
	req := httptest.NewRequest(http.MethodPost, "/v1/webhooks/identity", bytes.NewReader(suspendBody))
	if err := dualSigner.ApplyHeaders(req.Header, "msg_suspend_1", now, suspendBody); err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("account.suspended webhook status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}

	// user-a's offline JWT is immediately rejected with ErrTokenInactive; user-b still works.
	if _, err := verifier.Verify(ctx, tokA, ""); !errors.Is(err, auth.ErrTokenInactive) {
		t.Fatalf("tokA after suspension err = %v, want ErrTokenInactive", err)
	}
	if _, err := verifier.Verify(ctx, tokB, ""); err != nil {
		t.Fatalf("tokB should remain valid, got %v", err)
	}

	// Even a newly minted token for user-a is rejected while suspended.
	now = now.Add(10 * time.Second)
	tokAFreshWhileSuspended := mintSignedTestJWT(t, priv, "user-a", now, now.Add(5*time.Minute))
	if _, err := verifier.Verify(ctx, tokAFreshWhileSuspended, ""); !errors.Is(err, auth.ErrTokenInactive) {
		t.Fatalf("fresh token while suspended err = %v, want ErrTokenInactive", err)
	}

	// account.resumed allows newly minted tokens (iat > revokedBefore) while keeping old tokA rejected.
	resumeBody := []byte(`{"event_type":"account.resumed","subject_id":"user-a"}`)
	resumeReq := httptest.NewRequest(http.MethodPost, "/v1/webhooks/identity", bytes.NewReader(resumeBody))
	if err := primarySigner.ApplyHeaders(resumeReq.Header, "msg_resume_1", now, resumeBody); err != nil {
		t.Fatal(err)
	}
	resumeRec := httptest.NewRecorder()
	handler.ServeHTTP(resumeRec, resumeReq)
	if resumeRec.Code != http.StatusOK {
		t.Fatalf("account.resumed webhook status = %d, want 200", resumeRec.Code)
	}
	if _, err := verifier.Verify(ctx, tokA, ""); !errors.Is(err, auth.ErrTokenInactive) {
		t.Fatalf("pre-suspension tokA should remain rejected, got %v", err)
	}
	if _, err := verifier.Verify(ctx, tokAFreshWhileSuspended, ""); err != nil {
		t.Fatalf("post-suspension token should verify after account.resumed, got %v", err)
	}

	// Replaying msg_suspend_1 must be deduplicated and NOT re-suspend user-a.
	dupReq := httptest.NewRequest(http.MethodPost, "/v1/webhooks/identity", bytes.NewReader(suspendBody))
	if err := dualSigner.ApplyHeaders(dupReq.Header, "msg_suspend_1", now, suspendBody); err != nil {
		t.Fatal(err)
	}
	dupRec := httptest.NewRecorder()
	handler.ServeHTTP(dupRec, dupReq)
	if dupRec.Code != http.StatusOK {
		t.Fatalf("duplicate webhook status = %d, want 200", dupRec.Code)
	}
	var dupResp map[string]any
	if err := json.Unmarshal(dupRec.Body.Bytes(), &dupResp); err != nil {
		t.Fatal(err)
	}
	if dupResp["deduplicated"] != true {
		t.Fatalf("expected deduplicated=true, got %+v", dupResp)
	}
	if _, err := verifier.Verify(ctx, tokAFreshWhileSuspended, ""); err != nil {
		t.Fatalf("deduplicated replay should not re-suspend user-a, got %v", err)
	}

	// session.revoked / grant.revoked / group.membership_changed immediately reject existing tokens for user-b.
	for _, evType := range []string{"session.revoked", "grant.revoked", "group.membership_changed"} {
		now = now.Add(5 * time.Second)
		subTok := mintSignedTestJWT(t, priv, "user-b", now.Add(-time.Second), now.Add(5*time.Minute))
		if _, err := verifier.Verify(ctx, subTok, ""); err != nil {
			t.Fatalf("%s: pre-event verify failed: %v", evType, err)
		}
		evBody := []byte(`{"event_type":"` + evType + `","subject_id":"user-b"}`)
		evReq := httptest.NewRequest(http.MethodPost, "/v1/webhooks/identity", bytes.NewReader(evBody))
		if err := primarySigner.ApplyHeaders(evReq.Header, "msg_"+evType, now, evBody); err != nil {
			t.Fatal(err)
		}
		evRec := httptest.NewRecorder()
		handler.ServeHTTP(evRec, evReq)
		if evRec.Code != http.StatusOK {
			t.Fatalf("%s: status = %d, want 200", evType, evRec.Code)
		}
		if _, err := verifier.Verify(ctx, subTok, ""); !errors.Is(err, auth.ErrTokenInactive) {
			t.Fatalf("%s: expected ErrTokenInactive, got %v", evType, err)
		}
	}
}
