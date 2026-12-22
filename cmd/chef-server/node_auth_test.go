package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lestrrat-go/jwx/v4/jwt"
	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type revocationFakeCmdable struct {
	redis.Cmdable
	mu   sync.RWMutex
	keys map[string]struct{}
}

func (f *revocationFakeCmdable) SetRevoked(key string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.keys == nil {
		f.keys = make(map[string]struct{})
	}
	f.keys[key] = struct{}{}
}

func (f *revocationFakeCmdable) Exists(ctx context.Context, keys ...string) *redis.IntCmd {
	f.mu.RLock()
	defer f.mu.RUnlock()
	var count int64
	for _, k := range keys {
		if _, ok := f.keys[k]; ok {
			count++
		}
	}
	return redis.NewIntResult(count, nil)
}

type revocationSlotPin struct {
	failingControlSlotPin
	cmd redis.Cmdable
}

func (p revocationSlotPin) Cmdable(context.Context, string) (redis.Cmdable, error) {
	return p.cmd, nil
}

func TestNodePlaneIntrospectionRevocationAndCacheBypass(t *testing.T) {
	jwksSrv, priv := controlTestJWKS(t)

	var introspectCalls atomic.Int32
	var active atomic.Bool
	var unavailable atomic.Bool
	active.Store(true)

	introSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		introspectCalls.Add(1)
		if unavailable.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if !active.Load() {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"active":false}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"active":true,"sub":"sys_01JTEST","aud":["https://orchestra.chefgroep.online"],"exp":1893456000}`))
	}))
	t.Cleanup(introSrv.Close)

	t.Setenv("CHEF_BOOTSTRAP_OIDC_ISSUER", "https://issuer.example.test")
	t.Setenv("CHEF_BOOTSTRAP_OIDC_JWKS_URL", jwksSrv.URL)
	t.Setenv("CHEF_AUTH_INTROSPECT_URL", introSrv.URL)
	t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_ID", "")
	t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET", "")
	t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET_FILE", "")
	t.Setenv("CHEF_AUTH_INTROSPECT_AUTH_METHOD", "")
	t.Setenv("CHEF_AUTH_REVOCATION_KEY_PREFIX", "auth:revoked:sha256:")

	fakeValkey := &revocationFakeCmdable{}
	pin := revocationSlotPin{cmd: fakeValkey}

	cfg, err := loadControlPlaneFile(filepath.Join("..", "..", "configs", "control-plane.json"))
	if err != nil {
		t.Fatal(err)
	}
	contract := validTestContract()
	authn, err := nodePlaneAuthenticatorWithPin(cfg, contract, pin)
	if err != nil {
		t.Fatalf("nodePlaneAuthenticatorWithPin: %v", err)
	}
	handler := auth.RequireAuthentication(authn, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	now := time.Now().UTC()
	runnerJWT := signedControlJWT(t, priv, func(b *jwt.Builder) *jwt.Builder {
		return b.Subject("sys_01JTEST").
			Issuer("https://issuer.example.test").
			Audience([]string{"https://orchestra.chefgroep.online"}).
			IssuedAt(now).
			Expiration(now.Add(5 * time.Minute))
	})

	doReq := func(method, path string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, nil)
		req.Header.Set("Authorization", "Bearer "+runnerJWT)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec
	}

	// 1. Routine heartbeat populates positive cache; second heartbeat reuses it.
	if rec := doReq(http.MethodPost, "/v1/node/sys_01JTEST/heartbeat"); rec.Code != http.StatusOK {
		t.Fatalf("heartbeat 1 status=%d body=%s", rec.Code, rec.Body.String())
	}
	if rec := doReq(http.MethodPost, "/v1/node/sys_01JTEST/heartbeat"); rec.Code != http.StatusOK {
		t.Fatalf("heartbeat 2 status=%d body=%s", rec.Code, rec.Body.String())
	}
	if got := introspectCalls.Load(); got != 1 {
		t.Fatalf("introspect calls after 2 heartbeats = %d; want 1", got)
	}

	// 2. Valkey revocation key evicts cached positive entry before TTL expires.
	fakeValkey.SetRevoked("auth:revoked:sha256:" + auth.TokenDigestHex(auth.TokenDigest(runnerJWT)))
	active.Store(false)
	rec := doReq(http.MethodPost, "/v1/node/sys_01JTEST/heartbeat")
	if rec.Code != http.StatusUnauthorized || !strings.Contains(rec.Body.String(), "token_inactive") {
		t.Fatalf("valkey-revoked heartbeat status=%d body=%s; want 401 token_inactive", rec.Code, rec.Body.String())
	}
	if got := introspectCalls.Load(); got != 2 {
		t.Fatalf("introspect calls after valkey eviction = %d; want 2", got)
	}

	// 3. Re-enable token with clean Valkey, warm cache, then revoke and verify
	// high-impact routes fail immediately with 401 token_inactive.
	fakeValkey.mu.Lock()
	fakeValkey.keys = nil
	fakeValkey.mu.Unlock()
	active.Store(true)
	if rec := doReq(http.MethodPost, "/v1/node/sys_01JTEST/heartbeat"); rec.Code != http.StatusOK {
		t.Fatalf("rewarm heartbeat status=%d body=%s", rec.Code, rec.Body.String())
	}
	callsBeforeRevoke := introspectCalls.Load()
	active.Store(false)

	for _, sensitivePath := range []string{
		"/v1/node/attempts/01ARZ3NDEKTSV4RRFFQ69G5FAV/credentials",
		"/v1/node/attempts/01ARZ3NDEKTSV4RRFFQ69G5FAV/artifacts/presign",
		"/v1/node/sys_01JTEST/ws-ticket",
	} {
		r := doReq(http.MethodPost, sensitivePath)
		if r.Code != http.StatusUnauthorized || !strings.Contains(r.Body.String(), "token_inactive") {
			t.Fatalf("%s status=%d body=%s; want 401 token_inactive", sensitivePath, r.Code, r.Body.String())
		}
	}
	if introspectCalls.Load() <= callsBeforeRevoke {
		t.Fatalf("sensitive routes did not increment introspect_calls")
	}

	// 4. Introspection unavailable fails closed with HTTP 503 on mutating node routes.
	unavailable.Store(true)
	rec503 := doReq(http.MethodPost, "/v1/node/attempts/01ARZ3NDEKTSV4RRFFQ69G5FAV/credentials")
	if rec503.Code != http.StatusServiceUnavailable || !strings.Contains(rec503.Body.String(), "introspection_unavailable") {
		t.Fatalf("unavailable credentials status=%d body=%s; want 503 introspection_unavailable", rec503.Code, rec503.Body.String())
	}

	// 5. NodeJWTMaxTTLSec is still enforced even when CHEF_AUTH_INTROSPECT_URL is set.
	unavailable.Store(false)
	active.Store(true)
	overTTLJWT := signedControlJWT(t, priv, func(b *jwt.Builder) *jwt.Builder {
		return b.Subject("sys_01JTEST").
			Issuer("https://issuer.example.test").
			Audience([]string{"https://orchestra.chefgroep.online"}).
			IssuedAt(now).
			Expiration(now.Add(time.Duration(contract.NodeJWTMaxTTLSec+60) * time.Second))
	})
	reqOver := httptest.NewRequest(http.MethodPost, "/v1/node/sys_01JTEST/heartbeat", nil)
	reqOver.Header.Set("Authorization", "Bearer "+overTTLJWT)
	recOver := httptest.NewRecorder()
	handler.ServeHTTP(recOver, reqOver)
	if recOver.Code != http.StatusUnauthorized || !strings.Contains(recOver.Body.String(), "token_ttl_exceeded") {
		t.Fatalf("over-TTL JWT status=%d body=%s; want 401 token_ttl_exceeded", recOver.Code, recOver.Body.String())
	}
}

func TestNodePlaneOfflineModeAndAuthCacheConfigValidation(t *testing.T) {
	jwksSrv, priv := controlTestJWKS(t)
	t.Setenv("CHEF_BOOTSTRAP_OIDC_ISSUER", "https://issuer.example.test")
	t.Setenv("CHEF_BOOTSTRAP_OIDC_JWKS_URL", jwksSrv.URL)
	t.Setenv("CHEF_AUTH_INTROSPECT_URL", "")
	t.Setenv("CHEF_AUTH_REVOCATION_KEY_PREFIX", "")

	cfg, err := loadControlPlaneFile(filepath.Join("..", "..", "configs", "control-plane.json"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Auth.IntrospectionCacheTTLMS <= 0 || cfg.Auth.IntrospectionCacheMaxEntries <= 0 {
		t.Fatalf("canonical auth cache config not populated: %+v", cfg.Auth)
	}

	// Offline mode works without CHEF_AUTH_INTROSPECT_URL.
	authn, err := nodePlaneAuthenticator(cfg, validTestContract())
	if err != nil {
		t.Fatalf("offline nodePlaneAuthenticator: %v", err)
	}
	now := time.Now().UTC()
	runnerJWT := signedControlJWT(t, priv, func(b *jwt.Builder) *jwt.Builder {
		return b.Subject("sys_01JTEST").
			Issuer("https://issuer.example.test").
			Audience([]string{"https://orchestra.chefgroep.online"}).
			IssuedAt(now).
			Expiration(now.Add(5 * time.Minute))
	})
	req := httptest.NewRequest(http.MethodPost, "/v1/node/attempts/att_1/credentials", nil)
	p, err := authn.Authenticate(t.Context(), req, runnerJWT)
	if err != nil || p.Method != auth.MethodNodeJWT {
		t.Fatalf("offline auth = (%+v, %v); want MethodNodeJWT", p, err)
	}

	// Config validation rejects invalid cache settings.
	raw, err := os.ReadFile(filepath.Join("..", "..", "configs", "control-plane.json"))
	if err != nil {
		t.Fatal(err)
	}
	writeAuthVariant := func(mutate func(map[string]any)) string {
		t.Helper()
		var doc map[string]any
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatal(err)
		}
		mutate(doc["auth"].(map[string]any))
		data, err := json.Marshal(doc)
		if err != nil {
			t.Fatal(err)
		}
		p := filepath.Join(t.TempDir(), "control-plane.json")
		if err := os.WriteFile(p, data, 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	if _, err := loadControlPlaneFile(writeAuthVariant(func(a map[string]any) {
		a["introspection_cache_ttl_ms"] = -1
	})); err == nil {
		t.Fatal("negative introspection_cache_ttl_ms accepted")
	}
	if _, err := loadControlPlaneFile(writeAuthVariant(func(a map[string]any) {
		a["introspection_cache_max_entries"] = -1
	})); err == nil {
		t.Fatal("negative introspection_cache_max_entries accepted")
	}
	if _, err := loadControlPlaneFile(writeAuthVariant(func(a map[string]any) {
		a["introspection_cache_ttl_ms"] = 5000
		a["introspection_cache_max_entries"] = 0
	})); err == nil {
		t.Fatal("positive introspection_cache_ttl_ms with zero max_entries accepted")
	}
	// Zero TTL disables cache cleanly.
	var zeroPin redisstore.SlotClientProvider
	zeroCfg, err := loadControlPlaneFile(writeAuthVariant(func(a map[string]any) {
		a["introspection_cache_ttl_ms"] = 0
		a["introspection_cache_max_entries"] = 0
	}))
	if err != nil {
		t.Fatalf("zero TTL config rejected: %v", err)
	}
	if cache, err := buildNodeIntrospectionCache(zeroCfg, zeroPin); err != nil || cache != nil {
		t.Fatalf("zero TTL cache = (%v, %v); want (nil, nil)", cache, err)
	}
}

func TestControlAndNodePlanesRevokedTokenProof(t *testing.T) {
	jwksSrv, priv := controlTestJWKS(t)
	var introCalls atomic.Int32
	introSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		introCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"active":false}`))
	}))
	t.Cleanup(introSrv.Close)

	t.Setenv("CHEF_BOOTSTRAP_OIDC_ISSUER", "https://issuer.example.test")
	t.Setenv("CHEF_BOOTSTRAP_OIDC_JWKS_URL", jwksSrv.URL)
	t.Setenv("CHEF_AUTH_INTROSPECT_URL", introSrv.URL)
	t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_ID", "")
	t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET", "")
	t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET_FILE", "")
	t.Setenv("CHEF_AUTH_INTROSPECT_AUTH_METHOD", "")
	t.Setenv("CHEF_AUTH_REVOCATION_KEY_PREFIX", "")

	handlers, err := buildPlaneHandlers(
		[]string{"control", "node"},
		filepath.Join("..", "..", "configs", "control-plane.json"),
		filepath.Join("..", "..", "schemas"),
		failingControlSlotPin{},
		nil,
		validTestContract(),
	)
	if err != nil {
		t.Fatalf("buildPlaneHandlers: %v", err)
	}
	t.Cleanup(handlers.Close)

	now := time.Now().UTC()
	revokedJWT := signedControlJWT(t, priv, func(b *jwt.Builder) *jwt.Builder {
		return b.Subject("sys_01JTEST").
			Issuer("https://issuer.example.test").
			Audience([]string{"https://orchestra.chefgroep.online"}).
			IssuedAt(now).
			Expiration(now.Add(5*time.Minute)).
			Claim("scope", "control:read")
	})

	call := func(h http.Handler, method, target string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, target, nil)
		req.Header.Set("Authorization", "Bearer "+revokedJWT)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	cpRec := call(handlers.control, http.MethodGet, "/v1/control/meta/capabilities")
	callsAfterCP := introCalls.Load()
	if cpRec.Code != http.StatusUnauthorized || !strings.Contains(cpRec.Body.String(), "token_inactive") {
		t.Fatalf("control capabilities status=%d body=%s; want 401 token_inactive", cpRec.Code, cpRec.Body.String())
	}

	credRec := call(handlers.node, http.MethodPost, "/v1/node/attempts/01ARZ3NDEKTSV4RRFFQ69G5FAV/credentials")
	presignRec := call(handlers.node, http.MethodPost, "/v1/node/attempts/01ARZ3NDEKTSV4RRFFQ69G5FAV/artifacts/presign")
	callsAfterPresign := introCalls.Load()
	ticketRec := call(handlers.node, http.MethodPost, "/v1/node/sys_01JTEST/ws-ticket")
	callsAfterTicket := introCalls.Load()

	if credRec.Code != http.StatusUnauthorized || !strings.Contains(credRec.Body.String(), "token_inactive") {
		t.Fatalf("credentials status=%d body=%s; want 401 token_inactive", credRec.Code, credRec.Body.String())
	}
	if presignRec.Code != http.StatusUnauthorized || !strings.Contains(presignRec.Body.String(), "token_inactive") {
		t.Fatalf("presign status=%d body=%s; want 401 token_inactive", presignRec.Code, presignRec.Body.String())
	}
	if ticketRec.Code != http.StatusUnauthorized || !strings.Contains(ticketRec.Body.String(), "token_inactive") {
		t.Fatalf("ws-ticket status=%d body=%s; want 401 token_inactive", ticketRec.Code, ticketRec.Body.String())
	}
	if callsAfterPresign <= callsAfterCP || callsAfterTicket <= callsAfterPresign {
		t.Fatalf("introspect calls did not increment: cp=%d presign=%d ticket=%d", callsAfterCP, callsAfterPresign, callsAfterTicket)
	}
}
