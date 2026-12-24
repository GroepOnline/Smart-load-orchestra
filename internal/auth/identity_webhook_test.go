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

func newTestIdentityWebhookFixture(t *testing.T, now *time.Time, dedupeMax int) (ed25519.PrivateKey, *auth.Verifier, *webhook.Signer, http.Handler) {
	t.Helper()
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
	clock := func() time.Time { return *now }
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
	secret := "whsec_" + base64.StdEncoding.EncodeToString([]byte("slo-fixture-webhook-secret-32byt"))
	signer, err := webhook.NewSigner([]string{secret})
	if err != nil {
		t.Fatal(err)
	}
	handler, err := auth.NewIdentityWebhookHandler(auth.IdentityWebhookConfig{
		Verifier:         signer,
		Revocations:      verifier.Revocations(),
		MaxBodyBytes:     16 * 1024,
		DedupeTTL:        10 * time.Minute,
		DedupeMaxEntries: dedupeMax,
		Now:              clock,
	})
	if err != nil {
		t.Fatal(err)
	}
	return priv, verifier, signer, handler
}

func sendSignedWebhook(t *testing.T, handler http.Handler, signer *webhook.Signer, id string, ts time.Time, body []byte) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/v1/webhooks/identity", bytes.NewReader(body))
	if err := signer.ApplyHeaders(req.Header, id, ts, body); err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

func TestIdentityWebhookDedupeCapacityFailClosedAndExpiry(t *testing.T) {
	now := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)
	_, _, signer, handler := newTestIdentityWebhookFixture(t, &now, 2)

	body1 := []byte(`{"event_type":"session.revoked","subject_id":"user-1"}`)
	body2 := []byte(`{"event_type":"session.revoked","subject_id":"user-2"}`)
	body3 := []byte(`{"event_type":"session.revoked","subject_id":"user-3"}`)

	if rec := sendSignedWebhook(t, handler, signer, "msg_1", now, body1); rec.Code != http.StatusOK {
		t.Fatalf("msg_1 status = %d, want 200", rec.Code)
	}
	if rec := sendSignedWebhook(t, handler, signer, "msg_2", now, body2); rec.Code != http.StatusOK {
		t.Fatalf("msg_2 status = %d, want 200", rec.Code)
	}

	// Cache is full of unexpired IDs: msg_3 must fail closed (503) rather than evicting msg_1.
	if rec := sendSignedWebhook(t, handler, signer, "msg_3", now, body3); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("msg_3 when dedupe full status = %d, want 503; body=%s", rec.Code, rec.Body.String())
	}

	// Replaying msg_1 within the replay window must still be deduplicated.
	dupRec := sendSignedWebhook(t, handler, signer, "msg_1", now, body1)
	if dupRec.Code != http.StatusOK {
		t.Fatalf("msg_1 replay status = %d, want 200", dupRec.Code)
	}
	var dupResp map[string]any
	if err := json.Unmarshal(dupRec.Body.Bytes(), &dupResp); err != nil {
		t.Fatal(err)
	}
	if dupResp["deduplicated"] != true {
		t.Fatalf("msg_1 replay must be deduplicated, got %+v", dupResp)
	}

	// Once TTL elapses, expired entries are popped from the expiry heap and msg_3 succeeds.
	now = now.Add(11 * time.Minute)
	if rec := sendSignedWebhook(t, handler, signer, "msg_3", now, body3); rec.Code != http.StatusOK {
		t.Fatalf("msg_3 after TTL expiry status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
}

func TestIdentityWebhookValidationBeforeDedupeAndWhitespaceEventType(t *testing.T) {
	now := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)
	priv, verifier, signer, handler := newTestIdentityWebhookFixture(t, &now, 16)

	// Invalid JSON must return 400 and MUST NOT be recorded in the dedupe cache.
	badJSON := []byte(`{not-json`)
	if rec := sendSignedWebhook(t, handler, signer, "msg_bad_json", now, badJSON); rec.Code != http.StatusBadRequest {
		t.Fatalf("bad JSON first attempt status = %d, want 400", rec.Code)
	}
	if rec := sendSignedWebhook(t, handler, signer, "msg_bad_json", now, badJSON); rec.Code != http.StatusBadRequest {
		t.Fatalf("bad JSON retry status = %d, want 400 (must not be deduplicated)", rec.Code)
	}

	// Subject-scoped events without subject_id must be rejected with 400 and not deduplicated.
	for _, tc := range []struct {
		id   string
		body string
	}{
		{"msg_no_sub_suspend", `{"event_type":"account.suspended"}`},
		{"msg_blank_sub_resume", `{"event_type":"account.resumed","subject_id":"   "}`},
		{"msg_session_only", `{"event_type":"session.revoked","session_id":"sess_123"}`},
		{"msg_grant_only", `{"event_type":"grant.revoked","grant_id":"grant_123"}`},
		{"msg_group_member_only", `{"event_type":"group.membership_changed","group_id":"grp_123"}`},
	} {
		rec1 := sendSignedWebhook(t, handler, signer, tc.id, now, []byte(tc.body))
		if rec1.Code != http.StatusBadRequest {
			t.Fatalf("%s first attempt status = %d, want 400; body=%s", tc.id, rec1.Code, rec1.Body.String())
		}
		rec2 := sendSignedWebhook(t, handler, signer, tc.id, now, []byte(tc.body))
		if rec2.Code != http.StatusBadRequest {
			t.Fatalf("%s retry status = %d, want 400; body=%s", tc.id, rec2.Code, rec2.Body.String())
		}
	}

	// Event type with stray whitespace must be trimmed and applied.
	tokWS := mintSignedTestJWT(t, priv, "user-ws", now.Add(-time.Minute), now.Add(5*time.Minute))
	if _, err := verifier.Verify(context.Background(), tokWS, ""); err != nil {
		t.Fatalf("initial verify failed: %v", err)
	}
	wsBody := []byte("{\"event_type\":\"account.suspended\\n\",\"subject_id\":\" user-ws \"}")
	wsRec := sendSignedWebhook(t, handler, signer, "msg_ws_suspend", now, wsBody)
	if wsRec.Code != http.StatusOK {
		t.Fatalf("whitespace event_type status = %d, want 200; body=%s", wsRec.Code, wsRec.Body.String())
	}
	if _, err := verifier.Verify(context.Background(), tokWS, ""); !errors.Is(err, auth.ErrTokenInactive) {
		t.Fatalf("user-ws token after whitespace-padded suspension err = %v, want ErrTokenInactive", err)
	}
}

func TestRevocationSameSecondFailClosedAndNextSecondResumeAccepts(t *testing.T) {
	now := time.Date(2026, 11, 24, 12, 0, 10, 700_000_000, time.UTC)
	priv, verifier, _, _ := newTestIdentityWebhookFixture(t, &now, 16)

	// Token minted earlier in the same second as Revoke (iat = 12:00:10, revoke at 12:00:10.7)
	// MUST be rejected (fail closed).
	sameSecRevokeTok := mintSignedTestJWT(t, priv, "dave", time.Date(2026, 11, 24, 12, 0, 10, 0, time.UTC), now.Add(5*time.Minute))
	if _, err := verifier.Verify(context.Background(), sameSecRevokeTok, ""); err != nil {
		t.Fatalf("pre-revoke token should verify, got %v", err)
	}
	verifier.RevokeSubject("dave")
	if _, err := verifier.Verify(context.Background(), sameSecRevokeTok, ""); !errors.Is(err, auth.ErrTokenInactive) {
		t.Fatalf("token issued in the same second as Revoke must be rejected, got %v", err)
	}

	// Suspend at 12:00:10.5 and Resume at 12:00:10.6: pre-suspension tokens (including same-second iat=10)
	// remain rejected, while a fresh token minted in the next second (iat=11) is accepted.
	now = time.Date(2026, 11, 24, 12, 0, 10, 500_000_000, time.UTC)
	sameSecPreSuspendTok := mintSignedTestJWT(t, priv, "carol", time.Date(2026, 11, 24, 12, 0, 10, 0, time.UTC), now.Add(5*time.Minute))
	verifier.SuspendSubject("carol")

	now = time.Date(2026, 11, 24, 12, 0, 10, 600_000_000, time.UTC)
	verifier.ResumeSubject("carol")

	if _, err := verifier.Verify(context.Background(), sameSecPreSuspendTok, ""); !errors.Is(err, auth.ErrTokenInactive) {
		t.Fatalf("same-second pre-suspension token must remain rejected after resume, got %v", err)
	}

	now = time.Date(2026, 11, 24, 12, 0, 11, 0, time.UTC)
	freshTok := mintSignedTestJWT(t, priv, "carol", now, now.Add(5*time.Minute))
	if _, err := verifier.Verify(context.Background(), freshTok, ""); err != nil {
		t.Fatalf("post-resume token minted in next second should be accepted, got %v", err)
	}
}
