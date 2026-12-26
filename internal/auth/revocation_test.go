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
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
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
	body := []byte(`{"event_type":"account.suspended","event_id":"id_1","subject_id":"acct_suspended_1"}`)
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
	badBody := []byte(`{"event_type":"account.suspended","event_id":"id_bad","subject_id":"acct_innocent"}`)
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

func TestRevocationDenylistPreservesLongerLivedAtCapacity(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	d := NewRevocationDenylist(2, func() time.Time { return now })

	d.RevokeSubject("sub_1h", 1*time.Hour)
	d.RevokeJTI("jti_2h", 2*time.Hour)

	// Incoming revocations that expire sooner (or no later) than existing entries
	// must be dropped rather than displacing longer-lived active revocations.
	if d.RevokeSubject("sub_short", 5*time.Minute) {
		t.Fatal("expected shorter incoming subject revocation to return false")
	}
	if d.RevokeJTI("jti_short", 10*time.Minute) {
		t.Fatal("expected shorter incoming jti revocation to return false")
	}
	if d.RevokeSubject("sub_tie", 1*time.Hour) {
		t.Fatal("expected equal-expiry incoming subject revocation to return false")
	}

	if d.Len() != 2 {
		t.Fatalf("expected denylist len == 2, got %d", d.Len())
	}
	if !d.IsRevoked("sub_1h", "") || !d.IsRevoked("", "jti_2h") {
		t.Fatal("expected existing longer-lived revocations to remain active")
	}
	if d.IsRevoked("sub_short", "") || d.IsRevoked("", "jti_short") || d.IsRevoked("sub_tie", "") {
		t.Fatal("expected shorter-or-equal incoming revocations to be dropped at capacity")
	}

	// A strictly longer-lived incoming revocation evicts the earliest-expiring entry (sub_1h).
	if !d.RevokeSubject("sub_3h", 3*time.Hour) {
		t.Fatal("expected strictly longer-lived subject revocation to be admitted")
	}
	if d.Len() != 2 {
		t.Fatalf("expected denylist len == 2 after longer-lived admission, got %d", d.Len())
	}
	if d.IsRevoked("sub_1h", "") {
		t.Fatal("expected earliest-expiring entry sub_1h to be evicted")
	}
	if !d.IsRevoked("", "jti_2h") || !d.IsRevoked("sub_3h", "") {
		t.Fatal("expected longest-lived entries jti_2h and sub_3h to remain revoked")
	}
}

func TestRevocationDenylistJTICannotEvictSubject(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	// When all slots are held by active subject revocations, RevokeJTI must fail
	// without evicting any subject even if the incoming JTI has a longer TTL.
	d1 := NewRevocationDenylist(2, func() time.Time { return now })
	if !d1.RevokeSubject("alice", 1*time.Hour) || !d1.RevokeSubject("bob", 2*time.Hour) {
		t.Fatal("expected initial subject revocations to succeed")
	}
	if d1.RevokeJTI("jti_longer", 5*time.Hour) {
		t.Fatal("expected RevokeJTI to fail when all slots are held by active subjects")
	}
	if !d1.IsRevoked("alice", "") || !d1.IsRevoked("bob", "") {
		t.Fatal("expected active subject revocations to remain intact after RevokeJTI")
	}
	if d1.IsRevoked("", "jti_longer") {
		t.Fatal("expected rejected JTI not to be marked revoked")
	}

	// When both a subject and a JTI are present and the subject expires sooner,
	// a longer-lived JTI must evict the existing JTI rather than the subject.
	d2 := NewRevocationDenylist(2, func() time.Time { return now })
	if !d2.RevokeSubject("alice", 1*time.Hour) || !d2.RevokeJTI("jti_2h", 2*time.Hour) {
		t.Fatal("expected initial revocations to succeed")
	}
	if !d2.RevokeJTI("jti_3h", 3*time.Hour) {
		t.Fatal("expected longer-lived JTI to evict shorter-lived JTI")
	}
	if !d2.IsRevoked("alice", "") {
		t.Fatal("expected active subject revocation alice to remain intact")
	}
	if d2.IsRevoked("", "jti_2h") || !d2.IsRevoked("", "jti_3h") {
		t.Fatal("expected jti_2h to be replaced by jti_3h")
	}
}

func TestLifecycleWebhookRejectsWhenDenylistFullAndAllowsRetry(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }
	secret := "whsec_" + base64.StdEncoding.EncodeToString([]byte("slo-denylist-cap-secret-32-bytes"))

	denylist := NewRevocationDenylist(1, nowFn)
	whHandler, err := NewLifecycleWebhookHandler(LifecycleWebhookConfig{
		Secrets:       []string{secret},
		Denylist:      denylist,
		RevocationTTL: 10 * time.Minute,
		Now:           nowFn,
	})
	if err != nil {
		t.Fatalf("NewLifecycleWebhookHandler: %v", err)
	}

	deliver := func(id string, body []byte) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/webhooks/auth-lifecycle", bytes.NewReader(body))
		req.Header = signSLOStandardWebhook(t, id, now.Unix(), body, secret)
		rec := httptest.NewRecorder()
		whHandler.ServeHTTP(rec, req)
		return rec
	}

	// Fill the 1-entry denylist with an active subject revocation.
	body1 := []byte(`{"event_type":"account.suspended","event_id":"id_full_1","subject_id":"acct_1"}`)
	if rec := deliver("msg_full_1", body1); rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for msg_full_1, got %d: %s", rec.Code, rec.Body.String())
	}

	// A second subject revocation with equal TTL cannot be admitted: the handler
	// must fail closed with 503 instead of returning 200 with revoked=true.
	body2 := []byte(`{"event_type":"account.suspended","event_id":"id_full_2","subject_id":"acct_2"}`)
	if rec := deliver("msg_full_2", body2); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when denylist is full, got %d: %s", rec.Code, rec.Body.String())
	}
	if !denylist.IsRevoked("acct_1", "") || denylist.IsRevoked("acct_2", "") {
		t.Fatal("expected acct_1 to remain revoked and acct_2 not revoked on 503")
	}

	// A JTI/session revocation must also return 503 rather than evicting acct_1.
	bodyJTI := []byte(`{"event_type":"session.revoked","event_id":"id_full_jti","session_id":"jti_blocked"}`)
	if rec := deliver("msg_full_jti", bodyJTI); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 for JTI when denylist is full of subjects, got %d", rec.Code)
	}
	if !denylist.IsRevoked("acct_1", "") || denylist.IsRevoked("", "jti_blocked") {
		t.Fatal("expected acct_1 to remain revoked and jti_blocked rejected")
	}

	// Once acct_1 expires, retrying msg_full_2 with the same webhook-id must
	// succeed (replay cache rolled back on 503) and revoke acct_2.
	now = now.Add(11 * time.Minute)
	if rec := deliver("msg_full_2", body2); rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on retry of msg_full_2 after expiry, got %d: %s", rec.Code, rec.Body.String())
	}
	if !denylist.IsRevoked("acct_2", "") {
		t.Fatal("expected acct_2 to be revoked after successful retry")
	}
	// Replaying msg_full_2 after it succeeded must be rejected with 401.
	if rec := deliver("msg_full_2", body2); rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 on replay of msg_full_2 after success, got %d", rec.Code)
	}
}

func TestLifecycleWebhookReplayCacheFailClosedAtCapacity(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }
	secret := "whsec_" + base64.StdEncoding.EncodeToString([]byte("slo-replay-cap-secret-32-bytes!!"))

	denylist := NewRevocationDenylist(16, nowFn)
	whHandler, err := NewLifecycleWebhookHandler(LifecycleWebhookConfig{
		Secrets:               []string{secret},
		Denylist:              denylist,
		RevocationTTL:         10 * time.Minute,
		ReplayCacheMaxEntries: 2,
		Now:                   nowFn,
	})
	if err != nil {
		t.Fatalf("NewLifecycleWebhookHandler: %v", err)
	}

	deliver := func(id, acct string) *httptest.ResponseRecorder {
		body := []byte(fmt.Sprintf(`{"event_type":"account.suspended","event_id":"id_%s","subject_id":%q}`, id, acct))
		req := httptest.NewRequest(http.MethodPost, "/webhooks/auth-lifecycle", bytes.NewReader(body))
		req.Header = signSLOStandardWebhook(t, id, now.Unix(), body, secret)
		rec := httptest.NewRecorder()
		whHandler.ServeHTTP(rec, req)
		return rec
	}

	if rec := deliver("msg_cap_1", "acct_1"); rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for msg_cap_1, got %d", rec.Code)
	}
	if rec := deliver("msg_cap_2", "acct_2"); rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for msg_cap_2, got %d", rec.Code)
	}

	// Cache is now full of unexpired IDs: a third distinct ID must fail closed
	// without clearing previously recorded IDs.
	if rec := deliver("msg_cap_3", "acct_3"); rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 when replay cache is saturated, got %d", rec.Code)
	}
	if denylist.IsRevoked("acct_3", "") {
		t.Fatal("saturated replay cache must reject before mutating denylist")
	}
	if rec := deliver("msg_cap_1", "acct_1"); rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 on replay of msg_cap_1 after saturation, got %d", rec.Code)
	}

	// Once recorded replay IDs expire, pruning frees capacity and new IDs succeed.
	now = now.Add(defaultWebhookReplayTTL + time.Second)
	if rec := deliver("msg_cap_3", "acct_3"); rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for msg_cap_3 after replay TTL expiry, got %d", rec.Code)
	}
	if !denylist.IsRevoked("acct_3", "") {
		t.Fatal("expected acct_3 to be revoked once replay cache pruned expired entries")
	}
}

func TestLifecycleWebhookGoldenFixturesAllEightEvents(t *testing.T) {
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
	_ = privKey.Set(jwk.KeyIDKey, "slo-golden-k1")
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
		KeySetSourceFunc(func(context.Context) (jwk.Set, error) { return set, nil }),
		VerifierConfig{
			Issuer:             "https://auth.chefgroep.online",
			Audience:           "https://orchestra.chefgroep.online",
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

	mintToken := func(sub, jti, sid string) string {
		t.Helper()
		b := jwt.NewBuilder().
			Issuer("https://auth.chefgroep.online").
			Audience([]string{"https://orchestra.chefgroep.online"}).
			Subject(sub).
			JwtID(jti).
			IssuedAt(now).
			Expiration(now.Add(5 * time.Minute))
		if sid != "" {
			b = b.Claim("sid", sid)
		}
		tok, err := b.Build()
		if err != nil {
			t.Fatalf("build token: %v", err)
		}
		hdrs := jws.NewHeaders()
		_ = hdrs.Set(jws.KeyIDKey, "slo-golden-k1")
		signed, err := jwt.Sign(tok, jwt.WithKey(jwa.ES256(), privKey, jws.WithProtectedHeaders(hdrs)))
		if err != nil {
			t.Fatalf("sign token: %v", err)
		}
		return string(signed)
	}

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelInfo}))
	secret := "whsec_" + base64.StdEncoding.EncodeToString([]byte("slo-golden-webhook-secret-32byte"))
	whHandler, err := NewLifecycleWebhookHandler(LifecycleWebhookConfig{
		Secrets:       []string{secret},
		Denylist:      denylist,
		RevocationTTL: 10 * time.Minute,
		Logger:        logger,
		Now:           nowFn,
	})
	if err != nil {
		t.Fatalf("NewLifecycleWebhookHandler: %v", err)
	}

	deliverFixture := func(eventType, msgID string) map[string]any {
		t.Helper()
		fixturePath := filepath.Join("testdata", "lifecycle_webhooks", eventType+".json")
		body, err := os.ReadFile(fixturePath)
		if err != nil {
			t.Fatalf("read fixture %s: %v", fixturePath, err)
		}
		req := httptest.NewRequest(http.MethodPost, "/v1/control/webhooks/auth-lifecycle", bytes.NewReader(body))
		req.Header = signSLOStandardWebhook(t, msgID, now.Unix(), body, secret)
		rec := httptest.NewRecorder()
		whHandler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s: expected 200, got %d: %s", eventType, rec.Code, rec.Body.String())
		}
		var resp map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("%s: decode response: %v", eventType, err)
		}
		if resp["event_type"] != eventType {
			t.Fatalf("%s: response event_type = %v", eventType, resp["event_type"])
		}
		return resp
	}

	// 1. account.suspended -> rejects subject JWT immediately.
	suspendedTok := mintToken("acct_lifecycle_1", "jti_susp_1", "")
	if _, err := verifier.Verify(context.Background(), suspendedTok, "acct_lifecycle_1"); err != nil {
		t.Fatalf("initial verify failed: %v", err)
	}
	resp := deliverFixture("account.suspended", "msg_golden_1")
	if resp["revoked"] != true || resp["action"] != "revoked" {
		t.Fatalf("account.suspended response = %v", resp)
	}
	if _, err := verifier.Verify(context.Background(), suspendedTok, "acct_lifecycle_1"); !errors.Is(err, ErrTokenRevoked) {
		t.Fatalf("expected ErrTokenRevoked after account.suspended, got %v", err)
	}

	// 2. account.resumed -> clears subject revocation so fresh tokens pass.
	resp = deliverFixture("account.resumed", "msg_golden_2")
	if resp["cleared"] != true || resp["action"] != "resumed" || resp["revoked"] != false {
		t.Fatalf("account.resumed response = %v", resp)
	}
	resumedTok := mintToken("acct_lifecycle_1", "jti_resumed_1", "")
	if _, err := verifier.Verify(context.Background(), resumedTok, "acct_lifecycle_1"); err != nil {
		t.Fatalf("expected resumed account token to pass, got %v", err)
	}

	// 3. session.revoked -> rejects subject and tokens carrying revoked sid/jti.
	resp = deliverFixture("session.revoked", "msg_golden_3")
	if resp["revoked"] != true || resp["action"] != "revoked" {
		t.Fatalf("session.revoked response = %v", resp)
	}
	sessionSubTok := mintToken("acct_session_1", "jti_other", "")
	if _, err := verifier.Verify(context.Background(), sessionSubTok, "acct_session_1"); !errors.Is(err, ErrTokenRevoked) {
		t.Fatalf("expected ErrTokenRevoked for session.revoked subject, got %v", err)
	}
	sessionSIDTok := mintToken("acct_other_user", "jti_other_2", "sess_lifecycle_1")
	if _, err := verifier.Verify(context.Background(), sessionSIDTok, "acct_other_user"); !errors.Is(err, ErrTokenRevoked) {
		t.Fatalf("expected ErrTokenRevoked for token with revoked sid, got %v", err)
	}

	// 4. grant.revoked -> rejects subject and grant_id token.
	resp = deliverFixture("grant.revoked", "msg_golden_4")
	if resp["revoked"] != true || resp["action"] != "revoked" {
		t.Fatalf("grant.revoked response = %v", resp)
	}
	grantSubTok := mintToken("acct_grant_1", "jti_grant_other", "")
	if _, err := verifier.Verify(context.Background(), grantSubTok, "acct_grant_1"); !errors.Is(err, ErrTokenRevoked) {
		t.Fatalf("expected ErrTokenRevoked for grant.revoked subject, got %v", err)
	}
	grantJTITok := mintToken("acct_other_grant", "grant_lifecycle_1", "")
	if _, err := verifier.Verify(context.Background(), grantJTITok, "acct_other_grant"); !errors.Is(err, ErrTokenRevoked) {
		t.Fatalf("expected ErrTokenRevoked for grant.revoked grant_id, got %v", err)
	}

	// 5. group.membership_changed -> revokes subject_id so stale claims are rejected.
	resp = deliverFixture("group.membership_changed", "msg_golden_5")
	if resp["revoked"] != true || resp["action"] != "revoked" {
		t.Fatalf("group.membership_changed response = %v", resp)
	}
	groupMemberTok := mintToken("acct_group_1", "jti_grp_1", "")
	if _, err := verifier.Verify(context.Background(), groupMemberTok, "acct_group_1"); !errors.Is(err, ErrTokenRevoked) {
		t.Fatalf("expected ErrTokenRevoked for group.membership_changed subject, got %v", err)
	}

	// 6-8. group.created, group.updated, group.removed -> explicitly acknowledged with structured telemetry.
	for i, eventType := range []string{"group.created", "group.updated", "group.removed"} {
		logBuf.Reset()
		resp = deliverFixture(eventType, fmt.Sprintf("msg_golden_grp_%d", i))
		if resp["action"] != "acknowledged" || resp["revoked"] != false {
			t.Fatalf("%s response = %v; want action=acknowledged revoked=false", eventType, resp)
		}
		var entry map[string]any
		if err := json.Unmarshal(bytes.TrimSpace(logBuf.Bytes()), &entry); err != nil {
			t.Fatalf("%s decode structured telemetry log %q: %v", eventType, logBuf.String(), err)
		}
		if entry["event_type"] != eventType || entry["action"] != "acknowledged" {
			t.Fatalf("%s structured telemetry log = %v; want event_type=%q action=acknowledged", eventType, entry, eventType)
		}
	}
}

func TestLifecycleWebhookRejectsEmptyOrLegacyNestedEventType(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }
	secret := "whsec_" + base64.StdEncoding.EncodeToString([]byte("slo-bad-payload-secret-32-bytes!"))
	denylist := NewRevocationDenylist(16, nowFn)
	whHandler, err := NewLifecycleWebhookHandler(LifecycleWebhookConfig{
		Secrets:       []string{secret},
		Denylist:      denylist,
		RevocationTTL: 10 * time.Minute,
		Now:           nowFn,
	})
	if err != nil {
		t.Fatalf("NewLifecycleWebhookHandler: %v", err)
	}

	cases := []struct {
		name string
		body string
	}{
		{name: "legacy nested payload", body: `{"type":"account.suspended","data":{"accountId":"acct_legacy"}}`},
		{name: "hybrid flat event_type with nested data only", body: `{"event_type":"account.suspended","data":{"subject":"acct_legacy"}}`},
		{name: "account.suspended missing subject_id", body: `{"event_type":"account.suspended","event_id":"evt_no_sub"}`},
		{name: "account.resumed missing subject_id", body: `{"event_type":"account.resumed","event_id":"evt_no_sub"}`},
		{name: "session.revoked missing subject_id and session_id", body: `{"event_type":"session.revoked","event_id":"evt_no_sess"}`},
		{name: "grant.revoked missing subject_id and grant_id", body: `{"event_type":"grant.revoked","event_id":"evt_no_grant"}`},
		{name: "missing event_type", body: `{"subject_id":"acct_missing"}`},
		{name: "blank event_type", body: `{"event_type":"   ","subject_id":"acct_blank"}`},
		{name: "malformed json", body: `{not-json`},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw := []byte(tc.body)
			req := httptest.NewRequest(http.MethodPost, "/v1/control/webhooks/auth-lifecycle", bytes.NewReader(raw))
			req.Header = signSLOStandardWebhook(t, fmt.Sprintf("msg_bad_%d", i), now.Unix(), raw, secret)
			rec := httptest.NewRecorder()
			whHandler.ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("%s: expected 400, got %d: %s", tc.name, rec.Code, rec.Body.String())
			}
		})
	}
	if denylist.Len() != 0 {
		t.Fatalf("expected denylist to remain empty, got %d", denylist.Len())
	}
}

func TestNewLifecycleWebhookHandlerRejectsInvalidSecrets(t *testing.T) {
	denylist := NewRevocationDenylist(16, nil)
	for _, tc := range []struct {
		name    string
		secrets []string
	}{
		{name: "empty slice", secrets: nil},
		{name: "blank secret", secrets: []string{"   "}},
		{name: "empty whsec prefix", secrets: []string{"whsec_"}},
		{name: "invalid base64 whsec", secrets: []string{"whsec_not-valid-base64!!!"}},
		{name: "one valid one invalid", secrets: []string{"whsec_" + base64.StdEncoding.EncodeToString([]byte("valid-secret")), "whsec_!!!"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := NewLifecycleWebhookHandler(LifecycleWebhookConfig{
				Secrets:       tc.secrets,
				Denylist:      denylist,
				RevocationTTL: 10 * time.Minute,
			}); err == nil {
				t.Fatalf("%s: expected constructor error, got nil", tc.name)
			}
		})
	}
}

func TestRevocationDenylistUnrevokeSubject(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	var nilDenylist *RevocationDenylist
	if nilDenylist.UnrevokeSubject("acct_1") {
		t.Fatal("nil denylist should return false")
	}
	d := NewRevocationDenylist(8, func() time.Time { return now })
	if d.UnrevokeSubject("") || d.UnrevokeSubject("missing") {
		t.Fatal("expected false for empty or missing subject")
	}
	if !d.RevokeSubject("acct_1", 5*time.Minute) {
		t.Fatal("expected RevokeSubject to succeed")
	}
	if !d.UnrevokeSubject("acct_1") {
		t.Fatal("expected UnrevokeSubject to clear active revocation")
	}
	if d.IsRevoked("acct_1", "") {
		t.Fatal("expected acct_1 to no longer be revoked")
	}
	if d.UnrevokeSubject("acct_1") {
		t.Fatal("expected second UnrevokeSubject to return false")
	}
}

func TestLifecycleWebhookDelayedResumeDoesNotUndoNewerSuspension(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 30, 0, time.UTC)
	nowFn := func() time.Time { return now }
	secret := "whsec_" + base64.StdEncoding.EncodeToString([]byte("slo-order-guard-secret-32-bytes!"))
	denylist := NewRevocationDenylist(16, nowFn)
	whHandler, err := NewLifecycleWebhookHandler(LifecycleWebhookConfig{
		Secrets:       []string{secret},
		Denylist:      denylist,
		RevocationTTL: 10 * time.Minute,
		Now:           nowFn,
	})
	if err != nil {
		t.Fatalf("NewLifecycleWebhookHandler: %v", err)
	}

	deliver := func(msgID, body string) map[string]any {
		t.Helper()
		raw := []byte(body)
		req := httptest.NewRequest(http.MethodPost, "/v1/control/webhooks/auth-lifecycle", bytes.NewReader(raw))
		req.Header = signSLOStandardWebhook(t, msgID, now.Unix(), raw, secret)
		rec := httptest.NewRecorder()
		whHandler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s: expected 200, got %d: %s", msgID, rec.Code, rec.Body.String())
		}
		var resp map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("%s: decode response: %v", msgID, err)
		}
		return resp
	}

	// Newer suspension at T+20s arrives first.
	resp := deliver("msg_susp_new", `{"event_type":"account.suspended","event_id":"evt_susp_2","subject_id":"acct_order_1","dispatched_at":"2026-06-01T12:00:20Z"}`)
	if resp["revoked"] != true {
		t.Fatalf("expected revoked=true, got %v", resp)
	}
	if !denylist.IsRevoked("acct_order_1", "") {
		t.Fatal("expected acct_order_1 to be revoked")
	}

	// Older delayed resume from T+10s arrives later: must NOT clear the newer suspension.
	resp = deliver("msg_resume_stale", `{"event_type":"account.resumed","event_id":"evt_res_1","subject_id":"acct_order_1","dispatched_at":"2026-06-01T12:00:10Z"}`)
	if resp["cleared"] != false {
		t.Fatalf("expected delayed resume cleared=false, got %v", resp)
	}
	if !denylist.IsRevoked("acct_order_1", "") {
		t.Fatal("delayed account.resumed must not undo a newer suspension")
	}

	// Newer resume at T+25s arrives: MUST clear the suspension.
	resp = deliver("msg_resume_new", `{"event_type":"account.resumed","event_id":"evt_res_2","subject_id":"acct_order_1","dispatched_at":"2026-06-01T12:00:25Z"}`)
	if resp["cleared"] != true {
		t.Fatalf("expected newer resume cleared=true, got %v", resp)
	}
	if denylist.IsRevoked("acct_order_1", "") {
		t.Fatal("expected newer account.resumed to clear suspension")
	}

	// Late/redelivered older suspension at T+15s arrives after T+25s resume: MUST be ignored (200 OK, not re-suspended).
	resp = deliver("msg_susp_stale", `{"event_type":"account.suspended","event_id":"evt_susp_1","subject_id":"acct_order_1","dispatched_at":"2026-06-01T12:00:15Z"}`)
	if resp["revoked"] != false || resp["action"] != "ignored" {
		t.Fatalf("expected stale suspension revoked=false action=ignored, got %v", resp)
	}
	if denylist.IsRevoked("acct_order_1", "") {
		t.Fatal("late older account.suspended must not re-suspend an account after a newer resume")
	}

	// Newer suspension at T+30s arrives after T+25s resume: MUST revoke the account again.
	resp = deliver("msg_susp_newer", `{"event_type":"account.suspended","event_id":"evt_susp_3","subject_id":"acct_order_1","dispatched_at":"2026-06-01T12:00:30Z"}`)
	if resp["revoked"] != true || resp["action"] != "revoked" {
		t.Fatalf("expected newer suspension revoked=true action=revoked, got %v", resp)
	}
	if !denylist.IsRevoked("acct_order_1", "") {
		t.Fatal("expected newer account.suspended after resume to revoke account")
	}

	// Resume arriving before any suspension still records a watermark so an older delayed suspension is ignored.
	resp = deliver("msg_resume_first", `{"event_type":"account.resumed","event_id":"evt_res_first","subject_id":"acct_order_2","dispatched_at":"2026-06-01T12:00:25Z"}`)
	if resp["cleared"] != false {
		t.Fatalf("expected resume-before-suspend cleared=false, got %v", resp)
	}
	resp = deliver("msg_susp_after_resume", `{"event_type":"account.suspended","event_id":"evt_susp_old_2","subject_id":"acct_order_2","dispatched_at":"2026-06-01T12:00:10Z"}`)
	if resp["revoked"] != false || resp["action"] != "ignored" {
		t.Fatalf("expected delayed suspension after prior resume to be ignored, got %v", resp)
	}
	if denylist.IsRevoked("acct_order_2", "") {
		t.Fatal("expected acct_order_2 to remain unrevoked after older delayed suspension")
	}
}

func TestSanitizeWebhookLogFieldStripsControlChars(t *testing.T) {
	got := sanitizeWebhookLogField("  acct_1\r\nfake=true\x00\x1f\x7f  ")
	if got != "acct_1fake=true" {
		t.Fatalf("sanitizeWebhookLogField = %q; want %q", got, "acct_1fake=true")
	}
}

func TestLifecycleWebhookResumeFailsClosedWhenWatermarkAtCapacity(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }
	denylist := NewRevocationDenylist(1, nowFn)

	secret := "whsec_" + base64.StdEncoding.EncodeToString([]byte("watermark-capacity-secret-32byte"))
	h, err := NewLifecycleWebhookHandler(LifecycleWebhookConfig{
		Secrets:       []string{secret},
		Denylist:      denylist,
		RevocationTTL: 5 * time.Minute,
		Now:           nowFn,
	})
	if err != nil {
		t.Fatalf("NewLifecycleWebhookHandler: %v", err)
	}

	// Fill the 1-entry resume watermark store with a longer-lived watermark.
	if cleared := denylist.UnrevokeSubjectAt("acct_existing", 10*time.Minute, now); cleared {
		t.Fatal("expected cleared=false for non-revoked acct_existing")
	}
	// Suspend acct_target (subjects map has its own 1-entry capacity).
	if !denylist.RevokeSubjectAt("acct_target", 5*time.Minute, now.Add(-time.Minute)) {
		t.Fatal("expected RevokeSubjectAt for acct_target to succeed")
	}

	body := []byte(`{"event_type":"account.resumed","event_id":"evt_cap_1","subject_id":"acct_target","dispatched_at":"2026-06-01T12:00:00Z"}`)
	req := httptest.NewRequest(http.MethodPost, "/v1/control/webhooks/auth-lifecycle", bytes.NewReader(body))
	req.Header = signSLOStandardWebhook(t, "msg_cap_resume_1", now.Unix(), body, secret)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when watermark store is full with longer-lived entry, got %d: %s", rec.Code, rec.Body.String())
	}
	if !denylist.IsRevoked("acct_target", "") {
		t.Fatal("expected acct_target to remain revoked when resume fails closed at watermark capacity")
	}

	// Advance clock past the existing watermark's expiry (10m) and re-suspend acct_target so retry succeeds.
	now = now.Add(11 * time.Minute)
	if !denylist.RevokeSubjectAt("acct_target", 5*time.Minute, now.Add(-time.Minute)) {
		t.Fatal("expected RevokeSubjectAt for acct_target after clock advance")
	}
	bodyRetry := []byte(`{"event_type":"account.resumed","event_id":"evt_cap_1","subject_id":"acct_target","dispatched_at":"2026-06-01T12:11:00Z"}`)
	reqRetry := httptest.NewRequest(http.MethodPost, "/v1/control/webhooks/auth-lifecycle", bytes.NewReader(bodyRetry))
	reqRetry.Header = signSLOStandardWebhook(t, "msg_cap_resume_1", now.Unix(), bodyRetry, secret)
	recRetry := httptest.NewRecorder()
	h.ServeHTTP(recRetry, reqRetry)
	if recRetry.Code != http.StatusOK {
		t.Fatalf("expected 200 on retry after watermark capacity freed, got %d: %s", recRetry.Code, recRetry.Body.String())
	}
	if denylist.IsRevoked("acct_target", "") {
		t.Fatal("expected acct_target to be cleared on retry")
	}
}
