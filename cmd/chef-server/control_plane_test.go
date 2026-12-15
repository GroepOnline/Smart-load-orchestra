package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"errors"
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
	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/nodeapi"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/storage"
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
	if cfg.WorkflowConcurrencyMigrationScanBatchSize <= 0 || cfg.WorkflowConcurrencyMigrationRetryMS <= 0 {
		t.Fatalf("workflow concurrency migration config decoded as %+v", cfg)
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
	if _, err := loadControlPlaneFile(filepath.Join(t.TempDir(), "missing.json")); err == nil {
		t.Fatal("missing control plane config accepted")
	}
	trailingPath := filepath.Join(t.TempDir(), "control-plane.json")
	if err := os.WriteFile(trailingPath, append(raw, ' ', '{', '}'), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadControlPlaneFile(trailingPath); err == nil {
		t.Fatal("trailing control plane config JSON accepted")
	}
	if _, err := loadControlPlaneFile(writeVariant(func(doc map[string]any) { doc["typo"] = true })); err == nil {
		t.Fatal("unknown field accepted")
	}
	if _, err := loadControlPlaneFile(writeVariant(func(doc map[string]any) { doc["schema_version"] = 0 })); err == nil {
		t.Fatal("invalid schema version accepted")
	}
	if _, err := loadControlPlaneFile(writeVariant(func(doc map[string]any) { doc["mutation_journal_maintenance_interval_ms"] = 0 })); err == nil {
		t.Fatal("zero mutation journal interval accepted")
	}
	if _, err := loadControlPlaneFile(writeVariant(func(doc map[string]any) { doc["node_reaper_batch_size"] = 0 })); err == nil {
		t.Fatal("zero node reaper batch size accepted")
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
		doc["workflow_concurrency_migration_scan_batch_size"] = 0
	})); err == nil {
		t.Fatal("zero workflow concurrency migration scan batch accepted")
	}
	if _, err := loadControlPlaneFile(writeVariant(func(doc map[string]any) {
		doc["workflow_concurrency_migration_retry_ms"] = 0
	})); err == nil {
		t.Fatal("zero workflow concurrency migration retry accepted")
	}
}

func TestMigrateLegacyWorkflowConcurrencyFailsClosedWithoutValkey(t *testing.T) {
	t.Setenv("CHEF_REDIS_ADDR", "127.0.0.1:1")
	t.Setenv("CHEF_REDIS_CLUSTER_ADDRS", "")
	t.Setenv("CHEF_REDIS_TLS_ENABLED", "false")
	client, err := valkeyClient()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := migrateLegacyWorkflowConcurrency(ctx, filepath.Join("..", "..", "configs", "control-plane.json"), client.DurabilityPin()); err == nil {
		t.Fatal("legacy workflow concurrency migration succeeded without Valkey")
	}
}

type failingControlSlotPin struct{}

func (failingControlSlotPin) Run(context.Context, *redisstore.Script, []string, []any, redisstore.Pin) (any, error) {
	return nil, errFailingControlSlotPin
}

func (failingControlSlotPin) RangeByScore(context.Context, string, int64, int) ([]string, error) {
	return nil, errFailingControlSlotPin
}

func (failingControlSlotPin) Cmdable(context.Context, string) (redis.Cmdable, error) {
	return nil, errFailingControlSlotPin
}

var errFailingControlSlotPin = errors.New("injected control slot pin failure")

func TestMigrateLegacyWorkflowConcurrencyInputErrors(t *testing.T) {
	cfg, err := loadControlPlaneFile(filepath.Join("..", "..", "configs", "control-plane.json"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := migrateLegacyWorkflowConcurrencyWithConfig(context.Background(), cfg, nil); err == nil || !strings.Contains(err.Error(), "Valkey durability pin") {
		t.Fatalf("nil pin err=%v, want durability pin failure", err)
	}
	cfg.WaitAOF.TimeoutMS = 0
	if _, err := migrateLegacyWorkflowConcurrencyWithConfig(context.Background(), cfg, failingControlSlotPin{}); err == nil {
		t.Fatal("invalid migration write pin accepted")
	}
	if _, err := migrateLegacyWorkflowConcurrency(context.Background(), filepath.Join(t.TempDir(), "missing.json"), nil); err == nil {
		t.Fatal("missing migration control-plane config accepted")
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

func TestTelemetryPlaneSecretConfigValidation(t *testing.T) {
	cfg, err := loadControlPlaneFile("../../configs/control-plane.json")
	if err != nil {
		t.Fatalf("load canonical control-plane.json: %v", err)
	}
	badMax := cfg
	badMax.SecretMaxBytes = 0
	if err := validateControlPlaneFile(badMax); err == nil {
		t.Fatal("expected error for secret_max_bytes <= 0")
	}
	badBinding := cfg
	badBinding.WebhookSecretBinding = ""
	if err := validateControlPlaneFile(badBinding); err == nil {
		t.Fatal("expected error for empty webhook_secret_binding")
	}
	if _, _, err := buildTelemetryPlaneRuntime("../../configs/control-plane.json", nil); err == nil {
		t.Fatal("expected error for nil Valkey pin in buildTelemetryPlaneRuntime")
	}
	badRegion := cfg
	badRegion.Node.StorageRegion = ""
	if err := validateControlPlaneFile(badRegion); err == nil {
		t.Fatal("expected error for empty node.storage_region")
	}
	badStorageBinding := cfg
	badStorageBinding.Node.StorageSecretBinding = ""
	if err := validateControlPlaneFile(badStorageBinding); err == nil {
		t.Fatal("expected error for empty node.storage_secret_binding")
	}
	badAttemptBinding := cfg
	badAttemptBinding.Node.AttemptSecretBinding = ""
	if err := validateControlPlaneFile(badAttemptBinding); err == nil {
		t.Fatal("expected error for empty node.attempt_secret_binding")
	}
}

func TestTranslateStoragePresignErrAndAdapter(t *testing.T) {
	if !errors.Is(translateStoragePresignErr(storage.ErrPresignForbidden), nodeapi.ErrForbidden) {
		t.Fatal("expected ErrForbidden")
	}
	if !errors.Is(translateStoragePresignErr(storage.ErrCacheStoreNotFound), nodeapi.ErrNotFound) {
		t.Fatal("expected ErrNotFound")
	}
	if !errors.Is(translateStoragePresignErr(storage.ErrPresignInvalid), nodeapi.ErrUnprocessable) {
		t.Fatal("expected ErrUnprocessable")
	}
	other := errors.New("boom")
	if !errors.Is(translateStoragePresignErr(other), other) {
		t.Fatal("expected passthrough error")
	}
	resolver, err := auth.NewResolver(auth.ResolverConfig{})
	if err != nil {
		t.Fatal(err)
	}
	entities, err := redisstore.NewEntityStore(redisstore.NewStandalonePin(redis.NewClient(&redis.Options{Addr: "127.0.0.1:0"})), systemClock{}, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	ep, err := storage.NewEntityPresigner(storage.PresignerConfig{
		Entities:  entities,
		Resolver:  resolver,
		Binding:   "storage",
		Region:    "us-east-1",
		Version:   "1.0.0",
		ScanLimit: 10,
		Clock:     systemClock{},
	})
	if err != nil {
		t.Fatal(err)
	}
	adapter := nodeStoragePresigner{presigner: ep, clock: systemClock{}}
	_, err = adapter.PresignArtifact(t.Context(), nodeapi.ArtifactPresignInput{
		Job: domain.Job{TrustTier: "invalid"},
	})
	if !errors.Is(err, nodeapi.ErrUnprocessable) {
		t.Fatalf("invalid trust tier err = %v, want ErrUnprocessable", err)
	}
	_, err = adapter.PresignArtifact(t.Context(), nodeapi.ArtifactPresignInput{
		Attempt:      nodeapi.Attempt{ID: "att_1"},
		Job:          domain.Job{ID: "job_1", TenantID: "ten_1", TrustTier: "trusted"},
		Profile:      domain.ExecutionProfile{CachePolicy: "none"},
		ArtifactPath: "a.bin",
		Method:       "GET",
		LeaseExpiry:  time.Now().UTC().Add(time.Minute),
	})
	if !errors.Is(err, nodeapi.ErrForbidden) {
		t.Fatalf("cache_policy=none err = %v, want ErrForbidden", err)
	}
}
