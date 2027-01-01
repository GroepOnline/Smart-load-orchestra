package auth

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestSubjectTokenContextRedactsFormattingAndJSON(t *testing.T) {
	secret := "eyJhbGciOiJFUzI1NiJ9.orchestra-secret-subject.sig"
	actor := "eyJhbGciOiJFUzI1NiJ9.orchestra-secret-actor.sig"
	ctx := WithSubjectTokenContext(context.Background(), SubjectTokenContext{
		Token:      secret,
		ActorToken: actor,
		ExpiresAt:  time.Now().Add(time.Minute),
	})
	got, ok := SubjectTokenFromContext(ctx)
	if !ok {
		t.Fatal("expected subject token in context")
	}
	if got.Token != secret || got.ActorToken != actor {
		t.Fatal("unexpected subject/actor token value")
	}
	if strings.Contains(fmt.Sprintf("%v", got), secret) || strings.Contains(fmt.Sprintf("%#v", got), secret) {
		t.Fatal("SubjectTokenContext leaked raw token in formatted output")
	}
	rawJSON, err := json.Marshal(got)
	if err != nil {
		t.Fatalf("json.Marshal(SubjectTokenContext): %v", err)
	}
	if strings.Contains(string(rawJSON), secret) || strings.Contains(string(rawJSON), actor) {
		t.Fatalf("SubjectTokenContext leaked raw token in JSON output: %s", string(rawJSON))
	}
	if _, ok := SubjectTokenFromContext(WithSubjectToken(context.Background(), "  ", time.Now().Add(time.Minute))); ok {
		t.Fatal("blank token should not attach to context")
	}
	if _, ok := SubjectTokenFromContext(context.Background()); ok {
		t.Fatal("empty context should not contain subject token")
	}
}

func TestDelegatedTokenCacheEvictionAndOverwrite(t *testing.T) {
	now := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	cache := newDelegatedTokenCache(2)
	cache.set("k1", TokenExchangeResult{AccessToken: "tok-1"}, now.Add(time.Minute), now)
	cache.set("k2", TokenExchangeResult{AccessToken: "tok-2"}, now.Add(time.Minute), now.Add(time.Second))

	// Overwriting an existing key at capacity must not evict the other live entry.
	cache.set("k2", TokenExchangeResult{AccessToken: "tok-2b"}, now.Add(2*time.Minute), now.Add(2*time.Second))
	if res, ok := cache.get("k1", now.Add(2*time.Second), time.Time{}); !ok || res.AccessToken != "tok-1" {
		t.Fatalf("expected k1 to survive overwrite of k2, got ok=%v res=%+v", ok, res)
	}
	if res, ok := cache.get("k2", now.Add(2*time.Second), time.Time{}); !ok || res.AccessToken != "tok-2b" {
		t.Fatalf("expected updated k2, got ok=%v res=%+v", ok, res)
	}

	// Inserting a third key evicts the oldest entry (k1).
	cache.set("k3", TokenExchangeResult{AccessToken: "tok-3"}, now.Add(2*time.Minute), now.Add(3*time.Second))
	if _, ok := cache.get("k1", now.Add(3*time.Second), time.Time{}); ok {
		t.Fatal("expected oldest entry k1 to be evicted at capacity")
	}
	if res, ok := cache.get("k3", now.Add(3*time.Second), time.Time{}); !ok || res.AccessToken != "tok-3" {
		t.Fatalf("expected k3 in cache, got ok=%v res=%+v", ok, res)
	}

	// Expired entries are purged on get and set.
	if _, ok := cache.get("k3", now.Add(3*time.Minute), time.Time{}); ok {
		t.Fatal("expected expired entry k3 to miss")
	}
	cache.set("k-expired", TokenExchangeResult{AccessToken: "tok-exp"}, now, now)
	if _, ok := cache.get("k-expired", now, time.Time{}); ok {
		t.Fatal("non-future refreshAt must not be cached")
	}

	// Invalidation checks rejectedToken match.
	cache.set("k4", TokenExchangeResult{AccessToken: "tok-4"}, now.Add(2*time.Minute), now)
	if cache.invalidate("k4", "wrong-token") {
		t.Fatal("mismatched rejectedToken should not invalidate entry")
	}
	if !cache.invalidate("k4", "tok-4") {
		t.Fatal("matching rejectedToken should invalidate entry")
	}
	if cache.invalidate("missing", "") {
		t.Fatal("missing key should return false")
	}

	// Nil cache methods are safe no-ops.
	var nilCache *delegatedTokenCache
	if _, ok := nilCache.get("k", now, time.Time{}); ok {
		t.Fatal("nil cache get should return false")
	}
	nilCache.set("k", TokenExchangeResult{AccessToken: "t"}, now.Add(time.Minute), now)
	if nilCache.invalidate("k", "") {
		t.Fatal("nil cache invalidate should return false")
	}
}

func TestDelegatedTokenCacheKeySeparatesTypesAndScopes(t *testing.T) {
	base := TokenExchangeRequest{
		SubjectToken: "subj-1",
		ActorToken:   "act-1",
		Resource:     "https://orchestra.chefgroep.online",
	}
	kOmittedScope := delegatedTokenCacheKey(base, "https://orchestra.chefgroep.online")
	explicitScope := base
	explicitScope.Scope = "control:write"
	kExplicitScope := delegatedTokenCacheKey(explicitScope, "https://orchestra.chefgroep.online")
	if kOmittedScope == kExplicitScope {
		t.Fatal("omitted scope and explicit scope must not share a cache key")
	}

	idTokenType := base
	idTokenType.SubjectTokenType = "urn:ietf:params:oauth:token-type:id_token"
	if delegatedTokenCacheKey(base, "") == delegatedTokenCacheKey(idTokenType, "") {
		t.Fatal("different subject token types must not share a cache key")
	}

	jwtActorType := base
	jwtActorType.ActorTokenType = "urn:ietf:params:oauth:token-type:jwt"
	if delegatedTokenCacheKey(base, "") == delegatedTokenCacheKey(jwtActorType, "") {
		t.Fatal("different actor token types must not share a cache key")
	}
}

func TestEffectiveDelegatedRefreshAtEdges(t *testing.T) {
	now := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	if got := effectiveDelegatedRefreshAt(now, 0, time.Time{}, 5*time.Second); !got.IsZero() {
		t.Fatalf("expected zero refreshAt for non-positive ttl, got %v", got)
	}
	if got := effectiveDelegatedRefreshAt(now, time.Minute, now, 5*time.Second); !got.IsZero() {
		t.Fatalf("expected zero refreshAt for expired subject, got %v", got)
	}
	capped := effectiveDelegatedRefreshAt(now, time.Hour, time.Time{}, 10*time.Second)
	if capped.IsZero() || !capped.After(now) || capped.After(now.Add(defaultDelegatedTokenMaxTTL)) {
		t.Fatalf("expected non-zero future refreshAt capped by defaultDelegatedTokenMaxTTL, got %v", capped)
	}
}

func TestDelegatedTokenSourceAdapterAndInvalidation(t *testing.T) {
	var (
		mu          sync.Mutex
		issuedCount int
	)
	now := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		mu.Lock()
		issuedCount++
		n := issuedCount
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token": fmt.Sprintf("delegated-tok-%d", n),
			"token_type":   "DPoP",
			"expires_in":   120,
		})
	}))
	defer srv.Close()

	dpopKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("ecdsa.GenerateKey: %v", err)
	}
	ts, err := NewOAuthTokenSource(OAuthTokenSourceConfig{
		TokenURL:     srv.URL + "/oauth/token",
		ClientID:     "svc-orchestra-sdk",
		ClientSecret: "secret-orch-client-123",
		Resource:     "https://orchestra.chefgroep.online",
		Scope:        "control:write",
		Client:       srv.Client(),
		Clock:        func() time.Time { return now },
		DPoPKey:      dpopKey,
	})
	if err != nil {
		t.Fatalf("NewOAuthTokenSource: %v", err)
	}

	subj := SubjectTokenContext{
		Token:      "raw-subject-secret-xyz",
		ActorToken: "raw-actor-secret-xyz",
		ExpiresAt:  now.Add(2 * time.Minute),
	}
	dts := ts.DelegatedTokenSource(subj)

	tok1, err := dts.Token(context.Background())
	if err != nil {
		t.Fatalf("first Token: %v", err)
	}
	if tok1 != "delegated-tok-1" {
		t.Fatalf("unexpected token: %q", tok1)
	}
	if gotType := dts.(interface{ TokenType() string }).TokenType(); gotType != "DPoP" {
		t.Fatalf("expected token type DPoP, got %q", gotType)
	}

	// DPoP proof & resource nonce pass through to parent.
	nonceStore := dts.(DPoPResourceNonceStore)
	nonceStore.RecordResourceDPoPNonce("https://orchestra.chefgroep.online/v1/jobs", "res-nonce-1")
	if got := nonceStore.ResourceDPoPNonce("https://orchestra.chefgroep.online/v1/jobs"); got != "res-nonce-1" {
		t.Fatalf("expected resource nonce res-nonce-1, got %q", got)
	}
	dpopSrc := dts.(interface {
		DPoPProof(method, rawURL, accessToken, nonce string) (string, error)
	})
	if proof, err := dpopSrc.DPoPProof(http.MethodPost, "https://orchestra.chefgroep.online/v1/jobs", tok1, "res-nonce-1"); err != nil || proof == "" {
		t.Fatalf("DPoPProof failed: proof=%q err=%v", proof, err)
	}

	// Redact scrubs subject, actor, and exchanged tokens.
	redactor := dts.(interface {
		Redact(string) string
		RedactWithExtra(string, ...string) string
	})
	scrubbed := redactor.Redact("leaked " + subj.Token + " " + subj.ActorToken + " " + tok1)
	if strings.Contains(scrubbed, subj.Token) || strings.Contains(scrubbed, subj.ActorToken) || strings.Contains(scrubbed, tok1) {
		t.Fatalf("Redact leaked secret material: %q", scrubbed)
	}

	// Invalidate forces a fresh exchange.
	if !dts.Invalidate(tok1) {
		t.Fatal("expected Invalidate to evict cached delegated token")
	}
	tok2, err := dts.Token(context.Background())
	if err != nil {
		t.Fatalf("second Token after Invalidate: %v", err)
	}
	if tok2 != "delegated-tok-2" {
		t.Fatalf("expected fresh token after invalidate, got %q", tok2)
	}

	// Nil OAuthTokenSource fails closed safely.
	var nilTS *OAuthTokenSource
	if _, err := nilTS.ExchangeTokenCached(context.Background(), TokenExchangeRequest{SubjectToken: "s"}, time.Time{}); err == nil {
		t.Fatal("expected nil OAuthTokenSource to fail")
	}
	if nilTS.InvalidateExchangedToken(TokenExchangeRequest{SubjectToken: "s"}, "") {
		t.Fatal("expected nil OAuthTokenSource invalidate to return false")
	}
	if _, err := ts.ExchangeTokenCached(context.Background(), TokenExchangeRequest{}, time.Time{}); err == nil {
		t.Fatal("expected empty subject_token to fail")
	}
}

func TestExchangeTokenCachedTTLAndFailClosed(t *testing.T) {
	var (
		mu           sync.Mutex
		grants       []string
		failExchange bool
		issuedCount  int
	)
	now := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		grant := r.FormValue("grant_type")
		mu.Lock()
		grants = append(grants, grant)
		shouldFail := failExchange
		if grant == TokenExchangeGrantType {
			issuedCount++
		}
		n := issuedCount
		mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		if shouldFail {
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"error":             "invalid_target",
				"error_description": "rejected " + r.FormValue("subject_token"),
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token": fmt.Sprintf("exchanged-orch-%d", n),
			"token_type":   "Bearer",
			"expires_in":   300,
		})
	}))
	defer srv.Close()

	ts, err := NewOAuthTokenSource(OAuthTokenSourceConfig{
		TokenURL:     srv.URL + "/oauth/token",
		ClientID:     "svc-orchestra-sdk",
		ClientSecret: "secret-orch-client-123",
		Resource:     "https://orchestra.chefgroep.online",
		Scope:        "control:write",
		Client:       srv.Client(),
		Clock:        func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewOAuthTokenSource: %v", err)
	}

	subjectToken := "user-subject-jwt-abc"
	subjectExp := now.Add(60 * time.Second)
	req := TokenExchangeRequest{SubjectToken: subjectToken}

	res1, err := ts.ExchangeTokenCached(context.Background(), req, subjectExp)
	if err != nil {
		t.Fatalf("first ExchangeTokenCached: %v", err)
	}
	res2, err := ts.ExchangeTokenCached(context.Background(), req, subjectExp)
	if err != nil {
		t.Fatalf("second ExchangeTokenCached: %v", err)
	}
	if res1.AccessToken != "exchanged-orch-1" || res2.AccessToken != res1.AccessToken {
		t.Fatalf("expected cached token reuse, got %q and %q", res1.AccessToken, res2.AccessToken)
	}

	mu.Lock()
	if len(grants) != 1 || grants[0] != TokenExchangeGrantType {
		t.Fatalf("expected 1 token-exchange call, got %v", grants)
	}
	mu.Unlock()

	// Advance past subject token TTL (60s < 300s issued TTL): fails closed.
	now = now.Add(61 * time.Second)
	if _, err := ts.ExchangeTokenCached(context.Background(), req, subjectExp); err == nil {
		t.Fatal("expected expired subject token to fail closed")
	}

	// Exchange error fails closed and redacts raw subject_token.
	mu.Lock()
	failExchange = true
	mu.Unlock()
	failSubj := "user-subject-jwt-fail-secret"
	_, err = ts.ExchangeTokenCached(context.Background(), TokenExchangeRequest{SubjectToken: failSubj}, now.Add(2*time.Minute))
	if err == nil {
		t.Fatal("expected exchange error")
	}
	if strings.Contains(err.Error(), failSubj) {
		t.Fatalf("error leaked raw subject_token: %v", err)
	}
}

func TestExchangeTokenCachedClampsEarlierSubjectExpiry(t *testing.T) {
	var (
		mu          sync.Mutex
		issuedCount int
	)
	now := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		issuedCount++
		n := issuedCount
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token": fmt.Sprintf("exchanged-clamp-%d", n),
			"token_type":   "Bearer",
			"expires_in":   300,
		})
	}))
	defer srv.Close()

	ts, err := NewOAuthTokenSource(OAuthTokenSourceConfig{
		TokenURL:     srv.URL + "/oauth/token",
		ClientID:     "svc-orchestra-sdk",
		ClientSecret: "secret-orch-client-123",
		Resource:     "https://orchestra.chefgroep.online",
		Client:       srv.Client(),
		Clock:        func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewOAuthTokenSource: %v", err)
	}

	req := TokenExchangeRequest{SubjectToken: "subject-clamp-jwt"}

	// First caller caches with no subject expiry (cached up to 300s minus lead).
	res1, err := ts.ExchangeTokenCached(context.Background(), req, time.Time{})
	if err != nil {
		t.Fatalf("first ExchangeTokenCached: %v", err)
	}
	if res1.AccessToken != "exchanged-clamp-1" {
		t.Fatalf("unexpected first token: %q", res1.AccessToken)
	}

	// Second caller reports an earlier expiry (now+60s): still valid right now,
	// so it hits cache while clamping the entry's refresh deadline.
	earlierExp := now.Add(60 * time.Second)
	res2, err := ts.ExchangeTokenCached(context.Background(), req, earlierExp)
	if err != nil {
		t.Fatalf("second ExchangeTokenCached: %v", err)
	}
	if res2.AccessToken != res1.AccessToken {
		t.Fatalf("expected cache hit while earlier expiry is still valid, got %q", res2.AccessToken)
	}

	// Advance past the clamped refresh deadline (still well before original 300s TTL):
	// cached entry must not outlive the earlier reported subject expiry.
	now = now.Add(55 * time.Second)
	res3, err := ts.ExchangeTokenCached(context.Background(), req, time.Time{})
	if err != nil {
		t.Fatalf("third ExchangeTokenCached after clamped deadline: %v", err)
	}
	if res3.AccessToken != "exchanged-clamp-2" {
		t.Fatalf("expected fresh exchange after clamped deadline, got %q", res3.AccessToken)
	}

	// Reporting an already-expired subject token fails closed and evicts the cache entry.
	if _, err := ts.ExchangeTokenCached(context.Background(), req, now); err == nil {
		t.Fatal("expected expired subject token to fail closed")
	}
	res4, err := ts.ExchangeTokenCached(context.Background(), req, time.Time{})
	if err != nil {
		t.Fatalf("fourth ExchangeTokenCached after expired eviction: %v", err)
	}
	if res4.AccessToken != "exchanged-clamp-3" {
		t.Fatalf("expected evicted cache entry to trigger fresh exchange, got %q", res4.AccessToken)
	}
}
