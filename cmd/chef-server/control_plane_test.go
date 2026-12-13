package main

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lestrrat-go/jwx/v4/jwa"
	"github.com/lestrrat-go/jwx/v4/jwk"
	"github.com/lestrrat-go/jwx/v4/jws"
	"github.com/lestrrat-go/jwx/v4/jwt"
)

func TestControlPlaneConfigDecodesCanonicalILBKeys(t *testing.T) {
	cfg, err := loadControlPlaneFile(filepath.Join("..", "..", "configs", "control-plane.json"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ILB.PSILimits.CPUAvg10MicroPct != 50000000 || cfg.ILB.PSILimits.MaxAgeMs != 30000 {
		t.Fatalf("psi limits decoded as %+v", cfg.ILB.PSILimits)
	}
	if cfg.MutationJournalTTLMS <= 0 || cfg.MutationJournalIntervalMS <= 0 || cfg.MutationJournalBatchSize <= 0 {
		t.Fatalf("mutation journal maintenance decoded as %+v", cfg)
	}
	if cfg.WAF.MaxEntries != 10000 {
		t.Fatalf("WAF max entries decoded as %+v", cfg.WAF)
	}
	if len(cfg.Scopes.LeaseWrite) != 1 || cfg.Scopes.LeaseWrite[0] != "control:lease:deploy" ||
		len(cfg.Scopes.WorkerLease) != 1 || cfg.Scopes.WorkerLease[0] != "control:lease:worker" {
		t.Fatalf("lease scopes decoded as %+v", cfg.Scopes)
	}
	policy := controlILBPolicy(cfg)
	if err := policy.Validate(); err != nil {
		t.Fatal(err)
	}
	if policy.PSILimits.CPUAvg10 != cfg.ILB.PSILimits.CPUAvg10MicroPct {
		t.Fatalf("CPUAvg10 mapping = %d", policy.PSILimits.CPUAvg10)
	}
	if policy.ErrorStreakCooldownMs == 0 || policy.LatencySaturationMs == 0 || policy.CostSaturationUnits == 0 ||
		policy.TopKPerBudget == 0 || policy.MaxBurstStartsPerMinute == 0 || len(policy.SourceClassCaps) == 0 {
		t.Fatalf("canonical ILB protections are disabled: %+v", policy)
	}
}

func TestControlPlaneConfigRejectsUnknownFieldsAndBadApprovalAction(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "configs", "control-plane.json"))
	if err != nil {
		t.Fatal(err)
	}
	writeVariant := func(mutate func(map[string]any)) string {
		t.Helper()
		var doc map[string]any
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatal(err)
		}
		mutate(doc)
		data, err := json.Marshal(doc)
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(t.TempDir(), "control-plane.json")
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	if _, err := loadControlPlaneFile(writeVariant(func(doc map[string]any) { doc["typo"] = true })); err == nil {
		t.Fatal("unknown field accepted")
	}
	if _, err := loadControlPlaneFile(writeVariant(func(doc map[string]any) { doc["approval_required_actions"] = []string{"bad"} })); err == nil {
		t.Fatal("invalid approval action accepted")
	}
	if _, err := loadControlPlaneFile(writeVariant(func(doc map[string]any) { doc["waitaof"] = map[string]any{"local": 1, "replicas": 0, "timeout_ms": 0} })); err == nil {
		t.Fatal("invalid waitaof accepted")
	}
	if _, err := loadControlPlaneFile(writeVariant(func(doc map[string]any) {
		doc["waitaof"] = map[string]any{"local": 0, "replicas": 0, "timeout_ms": 1000}
	})); err == nil {
		t.Fatal("waitaof that silently disables WAITAOF accepted")
	}
	if _, err := loadControlPlaneFile(writeVariant(func(doc map[string]any) {
		doc["waitaof"] = map[string]any{"local": 2, "replicas": 0, "timeout_ms": 1000}
	})); err == nil {
		t.Fatal("waitaof numlocal above the Pin cap accepted")
	}
	if _, err := loadControlPlaneFile(writeVariant(func(doc map[string]any) {
		doc["waf"].(map[string]any)["max_entries"] = 0
	})); err == nil {
		t.Fatal("zero WAF max entries accepted")
	}
	if _, err := loadControlPlaneFile(writeVariant(func(doc map[string]any) {
		doc["webhook_delivery_timeout_ms"] = 0
	})); err == nil {
		t.Fatal("zero webhook delivery timeout accepted")
	}
	if _, err := loadControlPlaneFile(writeVariant(func(doc map[string]any) {
		doc["webhook_outbox_poll_interval_ms"] = 0
	})); err == nil {
		t.Fatal("zero webhook outbox poll interval accepted")
	}
	if _, err := loadControlPlaneFile(writeVariant(func(doc map[string]any) {
		doc["webhook_outbox_batch_size"] = 0
	})); err == nil {
		t.Fatal("zero webhook outbox batch size accepted")
	}
	if _, err := loadControlPlaneFile(writeVariant(func(doc map[string]any) {
		doc["webhook_outbox_lease_ttl_ms"] = 500
	})); err == nil {
		t.Fatal("webhook outbox lease ttl <= poll interval accepted")
	}
	if _, err := loadControlPlaneFile(writeVariant(func(doc map[string]any) {
		doc["webhook_outbox_lease_key"] = ""
	})); err == nil {
		t.Fatal("empty webhook outbox lease key accepted")
	}
	if _, err := loadControlPlaneFile(writeVariant(func(doc map[string]any) {
		doc["webhook_signing_binding"] = ""
	})); err == nil {
		t.Fatal("empty webhook signing binding accepted")
	}
	if _, err := loadControlPlaneFile(writeVariant(func(doc map[string]any) {
		doc["secret_file_max_bytes"] = 0
	})); err == nil {
		t.Fatal("zero secret_file_max_bytes accepted")
	}
}

func TestWebhookRuntimeWiringAndSecretFileRoot(t *testing.T) {
	setServingEnv(t)
	t.Setenv("CHEF_SECRET_FILE_ROOT", t.TempDir())
	client, err := valkeyClient()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	handlers, err := buildPlaneHandlers([]string{"control", "telemetry"}, os.Getenv("CHEF_CONTROL_CONFIG"), os.Getenv("CHEF_SCHEMA_DIR"), client.DurabilityPin(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if handlers.webhookOutboxWorker == nil {
		t.Fatal("webhook outbox worker was not wired for control+telemetry")
	}
	if len(handlers.closers) != 1 {
		t.Fatalf("expected 1 shared secret resolver closer, got %d", len(handlers.closers))
	}
	if err := handlers.Close(); err != nil {
		t.Fatalf("handlers.Close(): %v", err)
	}

	// Non-existent secret file root must fail closed at startup.
	t.Setenv("CHEF_SECRET_FILE_ROOT", filepath.Join(t.TempDir(), "does-not-exist"))
	if _, err := buildPlaneHandlers([]string{"telemetry"}, os.Getenv("CHEF_CONTROL_CONFIG"), os.Getenv("CHEF_SCHEMA_DIR"), client.DurabilityPin(), nil); err == nil {
		t.Fatal("non-existent CHEF_SECRET_FILE_ROOT accepted")
	}

	// Nil pin and missing config must fail closed.
	t.Setenv("CHEF_SECRET_FILE_ROOT", "")
	if _, err := buildWebhookRuntime(os.Getenv("CHEF_CONTROL_CONFIG"), nil, nil); err == nil {
		t.Fatal("nil pin accepted by buildWebhookRuntime")
	}
	if _, err := buildWebhookRuntime(filepath.Join(t.TempDir(), "missing.json"), client.DurabilityPin(), nil); err == nil {
		t.Fatal("missing config accepted by buildWebhookRuntime")
	}
	// startWebhookOutboxWorker with nil worker and nil planeHandlers.Close are safe no-ops.
	startWebhookOutboxWorker(t.Context(), nil, planeHandlers{})
	var nilHandlers *planeHandlers
	if err := nilHandlers.Close(); err != nil {
		t.Fatalf("nil planeHandlers.Close(): %v", err)
	}
}

func TestControlPlaneHandlerMountedAndFailsClosedWithoutToken(t *testing.T) {
	setServingEnv(t)
	client, err := valkeyClient()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	handlers, err := buildPlaneHandlers([]string{"control"}, os.Getenv("CHEF_CONTROL_CONFIG"), os.Getenv("CHEF_SCHEMA_DIR"), client.DurabilityPin(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if handlers.control == nil {
		t.Fatal("control handler is nil")
	}
	if handlers.controlService == nil || handlers.controlMaintenanceInterval <= 0 || handlers.controlMaintenanceBatchSize <= 0 {
		t.Fatalf("control maintenance runtime = %+v", handlers)
	}
	mux := http.NewServeMux()
	if err := mountPlanes(mux, []string{"control"}, handlers); err != nil {
		t.Fatal(err)
	}
	res := httptest.NewRecorder()
	mux.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/v1/control/pools", nil))
	if res.Code != http.StatusUnauthorized {
		t.Fatalf("missing token status = %d; want 401", res.Code)
	}
	if !strings.Contains(res.Body.String(), "missing_token") {
		t.Fatalf("missing token body = %s", res.Body.String())
	}
}

func TestControlPlaneHandlerServesCapabilitiesThroughIntrospection(t *testing.T) {
	setServingEnv(t)
	introspection := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil || r.Form.Get("token") != "control-token" {
			t.Errorf("bad introspection request: form=%v err=%v", r.Form, err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		exp := strconv.FormatInt(time.Now().Add(time.Hour).Unix(), 10)
		_, _ = w.Write([]byte(`{"active":true,"sub":"ops-test","scope":"control:read","aud":"chefgroep-orchestrator","exp":` + exp + `}`))
	}))
	t.Cleanup(introspection.Close)
	t.Setenv("CHEF_AUTH_INTROSPECT_URL", introspection.URL)

	client, err := valkeyClient()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	handlers, err := buildPlaneHandlers([]string{"control"}, os.Getenv("CHEF_CONTROL_CONFIG"), os.Getenv("CHEF_SCHEMA_DIR"), client.DurabilityPin(), nil)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	if err := mountPlanes(mux, []string{"control"}, handlers); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodGet, "/v1/control/meta/capabilities", nil)
	req.Header.Set("Authorization", "Bearer control-token")
	res := httptest.NewRecorder()
	mux.ServeHTTP(res, req)
	if res.Code != http.StatusOK {
		t.Fatalf("capabilities status = %d body=%s; want 200", res.Code, res.Body.String())
	}
	for _, fragment := range []string{`"schema_count":20`, `"planes":["control"]`} {
		if !strings.Contains(res.Body.String(), fragment) {
			t.Fatalf("capabilities body %s missing %s", res.Body.String(), fragment)
		}
	}
}

// controlTestJWKS serves one fresh Ed25519 key as a local JWKS document and
// returns the server with the matching private key for token signing.
func controlTestJWKS(t *testing.T) (*httptest.Server, ed25519.PrivateKey) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	jwkKey, err := jwk.Import[jwk.Key](pub)
	if err != nil {
		t.Fatal(err)
	}
	if err := jwkKey.Set(jwk.KeyIDKey, "control-test-key"); err != nil {
		t.Fatal(err)
	}
	if err := jwkKey.Set(jwk.AlgorithmKey, jwa.EdDSA()); err != nil {
		t.Fatal(err)
	}
	set := jwk.NewSet()
	if err := set.AddKey(jwkKey); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		data, err := json.Marshal(set)
		if err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		_, _ = w.Write(data)
	}))
	t.Cleanup(srv.Close)
	return srv, priv
}

// signedControlJWT signs the claims built by buildClaims with the given key
// under the fixed kid the test JWKS serves.
func signedControlJWT(t *testing.T, priv ed25519.PrivateKey, buildClaims func(*jwt.Builder) *jwt.Builder) string {
	t.Helper()
	token, err := buildClaims(jwt.NewBuilder()).Build()
	if err != nil {
		t.Fatal(err)
	}
	headers := jws.NewHeaders()
	if err := headers.Set("kid", "control-test-key"); err != nil {
		t.Fatal(err)
	}
	signed, err := jwt.Sign(token, jwt.WithKey(jwa.EdDSA(), priv, jws.WithProtectedHeaders(headers)))
	if err != nil {
		t.Fatal(err)
	}
	return string(signed)
}

// controlPlaneOnlyLocalJWKS mounts the control plane against the canonical
// config with CHEF_AUTH_INTROSPECT_URL unset, so authentication runs through
// the local JWKS/verifier branch that production uses without introspection.
// It returns the mounted mux with the private key matching the served JWKS.
func controlPlaneOnlyLocalJWKS(t *testing.T) (*http.ServeMux, ed25519.PrivateKey) {
	t.Helper()
	setServingEnv(t)
	jwks, priv := controlTestJWKS(t)
	t.Setenv("CHEF_BOOTSTRAP_OIDC_JWKS_URL", jwks.URL)
	t.Setenv("CHEF_AUTH_INTROSPECT_URL", "")
	client, err := valkeyClient()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	handlers, err := buildPlaneHandlers([]string{"control"}, os.Getenv("CHEF_CONTROL_CONFIG"), os.Getenv("CHEF_SCHEMA_DIR"), client.DurabilityPin(), nil)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	if err := mountPlanes(mux, []string{"control"}, handlers); err != nil {
		t.Fatal(err)
	}
	return mux, priv
}

func TestControlPlaneHandlerServesCapabilitiesThroughLocalJWKS(t *testing.T) {
	mux, priv := controlPlaneOnlyLocalJWKS(t)
	now := time.Now()
	signed := signedControlJWT(t, priv, func(b *jwt.Builder) *jwt.Builder {
		return b.Subject("ops-test").
			Issuer("https://issuer.example.test").
			Audience([]string{"chefgroep-orchestrator"}).
			IssuedAt(now).
			Expiration(now.Add(9*time.Minute)).
			Claim("scope", "control:read")
	})
	req := httptest.NewRequest(http.MethodGet, "/v1/control/meta/capabilities", nil)
	req.Header.Set("Authorization", "Bearer "+signed)
	res := httptest.NewRecorder()
	mux.ServeHTTP(res, req)
	if res.Code != http.StatusOK {
		t.Fatalf("local JWKS capabilities status = %d body=%s; want 200", res.Code, res.Body.String())
	}
}

func TestControlPlaneHandlerRejectsBadLocalJWTTokens(t *testing.T) {
	mux, priv := controlPlaneOnlyLocalJWKS(t)
	now := time.Now()
	cases := []struct {
		name        string
		build       func(*jwt.Builder) *jwt.Builder
		wantCode    int
		wantProblem string
	}{
		{
			name: "wrong audience",
			build: func(b *jwt.Builder) *jwt.Builder {
				return b.Subject("ops-test").
					Issuer("https://issuer.example.test").
					Audience([]string{"other-audience"}).
					IssuedAt(now).
					Expiration(now.Add(5*time.Minute)).
					Claim("scope", "control:read")
			},
			wantCode:    http.StatusUnauthorized,
			wantProblem: "unauthenticated",
		},
		{
			name: "expired token",
			build: func(b *jwt.Builder) *jwt.Builder {
				return b.Subject("ops-test").
					Issuer("https://issuer.example.test").
					Audience([]string{"chefgroep-orchestrator"}).
					IssuedAt(now.Add(-5*time.Minute)).
					Expiration(now.Add(-time.Minute)).
					Claim("scope", "control:read")
			},
			wantCode:    http.StatusUnauthorized,
			wantProblem: "token_expired",
		},
		{
			name: "ttl over policy max",
			build: func(b *jwt.Builder) *jwt.Builder {
				return b.Subject("ops-test").
					Issuer("https://issuer.example.test").
					Audience([]string{"chefgroep-orchestrator"}).
					IssuedAt(now).
					Expiration(now.Add(11*time.Minute)).
					Claim("scope", "control:read")
			},
			wantCode:    http.StatusUnauthorized,
			wantProblem: "token_ttl_exceeded",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			signed := signedControlJWT(t, priv, tc.build)
			req := httptest.NewRequest(http.MethodGet, "/v1/control/meta/capabilities", nil)
			req.Header.Set("Authorization", "Bearer "+signed)
			res := httptest.NewRecorder()
			mux.ServeHTTP(res, req)
			if res.Code != tc.wantCode {
				t.Fatalf("%s: status = %d body=%s; want %d", tc.name, res.Code, res.Body.String(), tc.wantCode)
			}
			if !strings.Contains(res.Body.String(), tc.wantProblem) {
				t.Fatalf("%s: body %s missing problem code %q", tc.name, res.Body.String(), tc.wantProblem)
			}
		})
	}
}
