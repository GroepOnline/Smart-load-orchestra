package auth

import (
	"context"
	"crypto/sha256"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lestrrat-go/jwx/v4/jwa"
)

func TestIntrospectionCacheValidationAndBasics(t *testing.T) {
	if _, err := NewIntrospectionCache(IntrospectionCacheConfig{TTL: 0, MaxEntries: 10}); err == nil {
		t.Fatal("zero TTL accepted")
	}
	if _, err := NewIntrospectionCache(IntrospectionCacheConfig{TTL: time.Second, MaxEntries: 0}); err == nil {
		t.Fatal("zero MaxEntries accepted")
	}

	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	cache, err := NewIntrospectionCache(IntrospectionCacheConfig{
		TTL:        10 * time.Second,
		MaxEntries: 2,
		Now:        func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	// Nil and empty inputs are safe no-ops.
	var nilCache *IntrospectionCache
	if _, ok := nilCache.Get(t.Context(), "tok"); ok || nilCache.Len() != 0 {
		t.Fatal("nil cache must return miss and zero length")
	}
	nilCache.Set("tok", &Principal{Subject: "sys_1"})
	nilCache.Evict("tok")
	nilCache.EvictDigest(TokenDigest("tok"))

	cache.Set("", &Principal{Subject: "sys_1"})
	cache.Set("tok", nil)
	if cache.Len() != 0 {
		t.Fatalf("empty/nil Set populated cache: len=%d", cache.Len())
	}

	// Positive cache hit within TTL + slice isolation.
	orig := &Principal{
		Subject:   "sys_01JTEST",
		Scopes:    []string{"node:run"},
		Audience:  []string{"https://orchestra.chefgroep.online"},
		Method:    MethodIntrospection,
		ExpiresAt: now.Add(5 * time.Minute),
	}
	cache.Set("secret-bearer-token-1", orig)
	if cache.Len() != 1 {
		t.Fatalf("len = %d; want 1", cache.Len())
	}
	got, ok := cache.Get(t.Context(), "secret-bearer-token-1")
	if !ok || got.Subject != "sys_01JTEST" {
		t.Fatalf("Get = (%+v, %v); want hit", got, ok)
	}
	got.Scopes[0] = "mutated"
	got.Audience[0] = "mutated"
	got2, ok := cache.Get(t.Context(), "secret-bearer-token-1")
	if !ok || got2.Scopes[0] != "node:run" || got2.Audience[0] != "https://orchestra.chefgroep.online" {
		t.Fatalf("cached principal was mutated through caller slice: %+v", got2)
	}

	// Expiry after cache TTL.
	now = now.Add(10 * time.Second)
	if _, ok := cache.Get(t.Context(), "secret-bearer-token-1"); ok {
		t.Fatal("expired cache entry returned hit")
	}
	if cache.Len() != 0 {
		t.Fatalf("expired entry not removed on Get: len=%d", cache.Len())
	}
}

func TestIntrospectionCacheCappedByTokenExpAndDeterministicLRU(t *testing.T) {
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	cache, err := NewIntrospectionCache(IntrospectionCacheConfig{
		TTL:        15 * time.Second,
		MaxEntries: 2,
		Now:        func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	// Token with shorter exp than cache TTL expires at token exp.
	cache.Set("short-exp", &Principal{
		Subject:   "sys_short",
		ExpiresAt: now.Add(3 * time.Second),
	})
	// Already-expired token is never stored.
	cache.Set("already-exp", &Principal{
		Subject:   "sys_expired",
		ExpiresAt: now.Add(-time.Second),
	})
	if cache.Len() != 1 {
		t.Fatalf("len = %d; want 1", cache.Len())
	}

	now = now.Add(3 * time.Second)
	if _, ok := cache.Get(t.Context(), "short-exp"); ok {
		t.Fatal("entry survived past token exp")
	}

	// Deterministic LRU eviction: insert A, insert B, touch A, insert C -> B evicted.
	cache.Set("tok-a", &Principal{Subject: "sys_a", ExpiresAt: now.Add(time.Minute)})
	cache.Set("tok-b", &Principal{Subject: "sys_b", ExpiresAt: now.Add(time.Minute)})
	if _, ok := cache.Get(t.Context(), "tok-a"); !ok {
		t.Fatal("tok-a missing before touch")
	}
	cache.Set("tok-c", &Principal{Subject: "sys_c", ExpiresAt: now.Add(time.Minute)})
	if cache.Len() != 2 {
		t.Fatalf("len = %d; want 2", cache.Len())
	}
	if _, ok := cache.Get(t.Context(), "tok-b"); ok {
		t.Fatal("expected least-recently-used tok-b to be evicted")
	}
	if _, ok := cache.Get(t.Context(), "tok-a"); !ok {
		t.Fatal("expected recently-used tok-a to remain")
	}
	if _, ok := cache.Get(t.Context(), "tok-c"); !ok {
		t.Fatal("expected newly-inserted tok-c to remain")
	}

	// Updating existing entry in place preserves cap and refreshes value.
	cache.Set("tok-a", &Principal{Subject: "sys_a_updated", ExpiresAt: now.Add(time.Minute)})
	if got, ok := cache.Get(t.Context(), "tok-a"); !ok || got.Subject != "sys_a_updated" {
		t.Fatalf("updated tok-a = (%+v, %v)", got, ok)
	}
	cache.Evict("tok-a")
	if _, ok := cache.Get(t.Context(), "tok-a"); ok {
		t.Fatal("evicted tok-a still returned hit")
	}
}

func TestIntrospectionCacheRevocationChecker(t *testing.T) {
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	var revoked atomic.Bool
	var checkErr atomic.Bool
	var lastDigest [sha256.Size]byte

	cache, err := NewIntrospectionCache(IntrospectionCacheConfig{
		TTL:        15 * time.Second,
		MaxEntries: 16,
		Now:        func() time.Time { return now },
		Revocations: TokenRevocationCheckerFunc(func(_ context.Context, digest [sha256.Size]byte) (bool, error) {
			lastDigest = digest
			if checkErr.Load() {
				return false, errors.New("valkey unavailable")
			}
			return revoked.Load(), nil
		}),
	})
	if err != nil {
		t.Fatal(err)
	}

	const rawToken = "runner-jwt-raw-value"
	wantDigest := TokenDigest(rawToken)
	cache.Set(rawToken, &Principal{Subject: "sys_1", ExpiresAt: now.Add(time.Minute)})

	if p, ok := cache.Get(t.Context(), rawToken); !ok || p.Subject != "sys_1" {
		t.Fatalf("active Get = (%+v, %v); want hit", p, ok)
	}
	if lastDigest != wantDigest || len(TokenDigestHex(wantDigest)) != 64 {
		t.Fatalf("revocation checker received unexpected digest")
	}

	// Revocation signal immediately evicts before TTL expires.
	revoked.Store(true)
	if _, ok := cache.Get(t.Context(), rawToken); ok {
		t.Fatal("revoked token returned cache hit")
	}
	if cache.Len() != 0 {
		t.Fatalf("revoked token was not evicted: len=%d", cache.Len())
	}

	// Revocation lookup error fails safe by evicting and returning miss.
	revoked.Store(false)
	cache.Set(rawToken, &Principal{Subject: "sys_1", ExpiresAt: now.Add(time.Minute)})
	checkErr.Store(true)
	if _, ok := cache.Get(t.Context(), rawToken); ok {
		t.Fatal("revocation lookup error must return cache miss")
	}
	if cache.Len() != 0 {
		t.Fatalf("entry must be evicted on revocation lookup error: len=%d", cache.Len())
	}
}

func TestIsHighImpactNodeRoute(t *testing.T) {
	cases := []struct {
		name   string
		method string
		path   string
		want   bool
	}{
		{"credentials", http.MethodPost, "/v1/node/attempts/att_01JTEST/credentials", true},
		{"credentials trailing slash", http.MethodPost, "/v1/node/attempts/att_01JTEST/credentials/", true},
		{"credentials dotdot", http.MethodPost, "/v1/node/attempts/att_01JTEST/logs/../credentials", true},
		{"presign", http.MethodPost, "/v1/node/attempts/att_01JTEST/artifacts/presign", true},
		{"ws-ticket", http.MethodPost, "/v1/node/sys_01JTEST/ws-ticket", true},
		{"ticket alias", http.MethodPost, "/v1/node/sys_01JTEST/ticket", true},
		{"heartbeat", http.MethodPost, "/v1/node/sys_01JTEST/heartbeat", false},
		{"lease claim", http.MethodPost, "/v1/node/sys_01JTEST/leases/claim", false},
		{"lease renew", http.MethodPost, "/v1/node/attempts/att_01JTEST/lease/renew", false},
		{"logs", http.MethodPost, "/v1/node/attempts/att_01JTEST/logs", false},
		{"complete", http.MethodPost, "/v1/node/attempts/att_01JTEST/complete", false},
		{"get credentials", http.MethodGet, "/v1/node/attempts/att_01JTEST/credentials", false},
		{"get job", http.MethodGet, "/v1/node/attempts/att_01JTEST/job", false},
		{"control route", http.MethodPost, "/v1/control/pools", false},
	}
	for _, tc := range cases {
		req := httptest.NewRequest(tc.method, tc.path, nil)
		if got := IsHighImpactNodeRoute(req); got != tc.want {
			t.Errorf("%s (%s %s): got %v; want %v", tc.name, tc.method, tc.path, got, tc.want)
		}
	}
	if !IsHighImpactNodeRoute(nil) {
		t.Error("nil request must fail safe and bypass cache")
	}
}

func TestNodeAuthenticatorIntrospectionCacheAndBypass(t *testing.T) {
	jwks := newJWKS(t, makeSet(t, testPublic, jwa.EdDSA(), testKID))
	v := newTestVerifier(t, newSource(t, jwks.URL))
	token := signToken(t, validClaims())

	var calls atomic.Int32
	var active atomic.Bool
	var unavailable atomic.Bool
	var introSub atomic.Value
	active.Store(true)
	introSub.Store("sys_01JTEST")

	introSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		if unavailable.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if !active.Load() {
			_, _ = w.Write([]byte(`{"active":false}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"active":true,"sub":"` + introSub.Load().(string) + `","exp":1893456000,"aud":["orchestrator"]}`))
	}))
	t.Cleanup(introSrv.Close)
	intro := newIntrospector(t, introSrv.URL, time.Second)
	now := testNow
	cache, err := NewIntrospectionCache(IntrospectionCacheConfig{
		TTL:        10 * time.Second,
		MaxEntries: 16,
		Now:        func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	nodeAuth, err := NewNodeAuthenticatorWithIntrospection(v, nil, intro, cache, IsHighImpactNodeRoute)
	if err != nil {
		t.Fatal(err)
	}

	// 1. First routine heartbeat hits introspection and populates positive cache.
	hbReq := httptest.NewRequest(http.MethodPost, "/v1/node/sys_01JTEST/heartbeat", nil)
	p, err := nodeAuth.Authenticate(t.Context(), hbReq, token)
	if err != nil || p.Subject != "sys_01JTEST" {
		t.Fatalf("first heartbeat = (%+v, %v)", p, err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("introspect calls = %d; want 1", got)
	}

	// 2. Second routine heartbeat within TTL reuses cache without hitting auth server.
	if _, err := nodeAuth.Authenticate(t.Context(), hbReq, token); err != nil {
		t.Fatalf("cached heartbeat failed: %v", err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("introspect calls after cached heartbeat = %d; want 1", got)
	}

	// 3. Revoke token: high-impact routes MUST bypass cache and fail immediately with 401 token_inactive.
	active.Store(false)
	for _, path := range []string{
		"/v1/node/attempts/att_1/credentials",
		"/v1/node/attempts/att_1/artifacts/presign",
		"/v1/node/sys_01JTEST/ws-ticket",
		"/v1/node/sys_01JTEST/ticket",
	} {
		// Re-seed cache before each sensitive route to prove bypass happens every time.
		cache.Set(token, &Principal{Subject: "sys_01JTEST", Method: MethodIntrospection, ExpiresAt: now.Add(time.Minute)})
		before := calls.Load()
		req := httptest.NewRequest(http.MethodPost, path, nil)
		_, authErr := nodeAuth.Authenticate(t.Context(), req, token)
		if !errors.Is(authErr, ErrTokenInactive) {
			t.Fatalf("%s: err = %v; want ErrTokenInactive", path, authErr)
		}
		if calls.Load() <= before {
			t.Fatalf("%s: did not perform live introspection", path)
		}
		if cache.Len() != 0 {
			t.Fatalf("%s: inactive result did not evict cached token", path)
		}
	}

	// 4. Negative result is never cached: subsequent heartbeat also sees ErrTokenInactive.
	if _, err := nodeAuth.Authenticate(t.Context(), hbReq, token); !errors.Is(err, ErrTokenInactive) {
		t.Fatalf("post-revocation heartbeat err = %v; want ErrTokenInactive", err)
	}

	// 5. Introspection unavailable: mutating request fails closed (503), read-only falls back to local JWT.
	unavailable.Store(true)
	if _, err := nodeAuth.Authenticate(t.Context(), hbReq, token); !errors.Is(err, ErrIntrospectionUnavailable) {
		t.Fatalf("mutating unavailable err = %v; want ErrIntrospectionUnavailable", err)
	}
	getReq := httptest.NewRequest(http.MethodGet, "/v1/node/attempts/att_1/job", nil)
	if p, err := nodeAuth.Authenticate(t.Context(), getReq, token); err != nil || p.Method != MethodNodeJWT {
		t.Fatalf("read-only unavailable = (%+v, %v); want local fallback", p, err)
	}

	// 6. Subject mismatch between JWT and introspection fails closed with ErrSubjectMismatch.
	unavailable.Store(false)
	active.Store(true)
	introSub.Store("sys_OTHER")
	if _, err := nodeAuth.Authenticate(t.Context(), hbReq, token); !errors.Is(err, ErrSubjectMismatch) {
		t.Fatalf("subject mismatch err = %v; want ErrSubjectMismatch", err)
	}
}
