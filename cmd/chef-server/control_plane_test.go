package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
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
	controlhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbsim"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/valkeyboot"
)

func TestControlPlaneConfigDecodesCanonicalILBKeys(t *testing.T) {
	cfg, err := loadControlPlaneFile(filepath.Join("..", "..", "configs", "control-plane.json"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ILB.PSILimits.CPUAvg10MicroPct != 80000000 || cfg.ILB.PSILimits.MaxAgeMs != 30000 {
		t.Fatalf("psi limits decoded as %+v", cfg.ILB.PSILimits)
	}
	if cfg.MutationJournalTTLMS <= 0 || cfg.MutationJournalIntervalMS <= 0 || cfg.MutationJournalBatchSize <= 0 {
		t.Fatalf("mutation journal maintenance decoded as %+v", cfg)
	}
	if cfg.BudgetLedgerMaxEntries <= 0 || cfg.BudgetLedgerMinRetentionMS <= 0 {
		t.Fatalf("budget ledger retention decoded as %+v", cfg)
	}
	if cfg.JobCancellationMaxAttempts == nil || *cfg.JobCancellationMaxAttempts <= 0 {
		t.Fatalf("job cancellation max attempts decoded as %v", cfg.JobCancellationMaxAttempts)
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

func TestControlPlaneILBPolicyPassesSimulationAndRejectsInvertedDecay(t *testing.T) {
	cfgPath := filepath.Join("..", "..", "configs", "control-plane.json")
	cfg, err := loadControlPlaneFile(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	suite, err := ilbsim.RunAll(controlILBPolicy(cfg))
	if err != nil {
		t.Fatalf("ilbsim.RunAll failed for production ILB policy: %v", err)
	}
	if violations := ilbsim.CheckSuite(suite); len(violations) != 0 {
		t.Fatalf("production ILB policy failed simulation invariants: %v", violations)
	}

	raw, err := os.ReadFile(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	ilbSection, ok := doc["ilb"].(map[string]any)
	if !ok {
		t.Fatal("expected ilb object in control-plane.json")
	}
	ilbSection["ewma_decay"] = 0.85
	ilbSection["peak_decay"] = 0.50
	data, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	badPath := filepath.Join(t.TempDir(), "control-plane-inverted-decay.json")
	if err := os.WriteFile(badPath, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadControlPlaneFile(badPath); err == nil {
		t.Fatal("loadControlPlaneFile accepted inverted peak_decay < ewma_decay")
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
	if _, err := loadControlPlaneFile(writeVariant(func(doc map[string]any) { doc["budget_ledger_max_entries"] = 0 })); err == nil {
		t.Fatal("zero budget ledger max entries accepted")
	}
	if _, err := loadControlPlaneFile(writeVariant(func(doc map[string]any) { doc["budget_ledger_min_retention_ms"] = 0 })); err == nil {
		t.Fatal("zero budget ledger min retention accepted")
	}
	if _, err := loadControlPlaneFile(writeVariant(func(doc map[string]any) { doc["telemetry_max_filtered_event_scan_batches"] = 0 })); err == nil {
		t.Fatal("zero telemetry max filtered event scan batches accepted")
	}
	if _, err := loadControlPlaneFile(writeVariant(func(doc map[string]any) { doc["telemetry_ring_capacity"] = 0 })); err == nil {
		t.Fatal("zero telemetry ring capacity accepted")
	}
	if _, err := loadControlPlaneFile(writeVariant(func(doc map[string]any) { doc["telemetry_subscriber_queue_size"] = 0 })); err == nil {
		t.Fatal("zero telemetry subscriber queue size accepted")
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
	if _, err := loadControlPlaneFile(writeVariant(func(doc map[string]any) {
		doc["auth"].(map[string]any)["dpop_clock_skew_ms"] = 0
	})); err == nil {
		t.Fatal("zero auth.dpop_clock_skew_ms accepted")
	}
	if _, err := loadControlPlaneFile(writeVariant(func(doc map[string]any) {
		doc["auth"].(map[string]any)["dpop_replay_ttl_ms"] = 0
	})); err == nil {
		t.Fatal("zero auth.dpop_replay_ttl_ms accepted")
	}
	if _, err := loadControlPlaneFile(writeVariant(func(doc map[string]any) {
		doc["auth"].(map[string]any)["dpop_replay_max_entries"] = 0
	})); err == nil {
		t.Fatal("zero auth.dpop_replay_max_entries accepted")
	}
	if _, err := loadControlPlaneFile(writeVariant(func(doc map[string]any) {
		doc["auth"].(map[string]any)["dpop_replay_timeout_ms"] = 0
	})); err == nil {
		t.Fatal("zero auth.dpop_replay_timeout_ms accepted")
	}
	if _, err := loadControlPlaneFile(writeVariant(func(doc map[string]any) {
		doc["auth"].(map[string]any)["dpop_public_base_url"] = "ftp://invalid.example"
	})); err == nil {
		t.Fatal("invalid auth.dpop_public_base_url accepted")
	}
	if _, err := loadControlPlaneFile(writeVariant(func(doc map[string]any) {
		doc["auth"].(map[string]any)["revocation_sync_interval_ms"] = 0
	})); err == nil {
		t.Fatal("zero auth.revocation_sync_interval_ms accepted")
	}
	if _, err := loadControlPlaneFile(writeVariant(func(doc map[string]any) {
		doc["auth"].(map[string]any)["revocation_sync_interval_ms"] = 6000
	})); err == nil {
		t.Fatal("unbounded auth.revocation_sync_interval_ms accepted")
	}
	if _, err := loadControlPlaneFile(writeVariant(func(doc map[string]any) {
		doc["auth"].(map[string]any)["revocation_stale_threshold_ms"] = 500
	})); err == nil {
		t.Fatal("auth.revocation_stale_threshold_ms < sync interval accepted")
	}
	if _, err := loadControlPlaneFile(writeVariant(func(doc map[string]any) {
		doc["auth"].(map[string]any)["revocation_store_timeout_ms"] = 0
	})); err == nil {
		t.Fatal("zero auth.revocation_store_timeout_ms accepted")
	}
}

func TestControlPlaneConfigJobCancellationMaxAttemptsCompat(t *testing.T) {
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

	omittedCfg, err := loadControlPlaneFile(writeVariant(func(doc map[string]any) {
		delete(doc, "job_cancellation_max_attempts")
	}))
	if err != nil {
		t.Fatalf("v1 config omitting job_cancellation_max_attempts failed to load: %v", err)
	}
	if omittedCfg.JobCancellationMaxAttempts == nil || *omittedCfg.JobCancellationMaxAttempts != defaultJobCancellationMaxAttempts || omittedCfg.jobCancellationMaxAttempts() != defaultJobCancellationMaxAttempts {
		t.Fatalf("omitted job_cancellation_max_attempts = %v (%d); want %d", omittedCfg.JobCancellationMaxAttempts, omittedCfg.jobCancellationMaxAttempts(), defaultJobCancellationMaxAttempts)
	}

	explicitCfg, err := loadControlPlaneFile(writeVariant(func(doc map[string]any) {
		doc["job_cancellation_max_attempts"] = 5
	}))
	if err != nil {
		t.Fatalf("config with explicit job_cancellation_max_attempts=5 failed to load: %v", err)
	}
	if explicitCfg.jobCancellationMaxAttempts() != 5 {
		t.Fatalf("explicit job_cancellation_max_attempts = %d; want 5", explicitCfg.jobCancellationMaxAttempts())
	}

	for _, badVal := range []int{0, -1} {
		if _, err := loadControlPlaneFile(writeVariant(func(doc map[string]any) {
			doc["job_cancellation_max_attempts"] = badVal
		})); err == nil || !strings.Contains(err.Error(), "job_cancellation_max_attempts") {
			t.Fatalf("job_cancellation_max_attempts=%d err=%v; want validation error", badVal, err)
		}
	}
}

func TestMigrateLegacyWorkflowConcurrencyFailsClosedWithoutValkey(t *testing.T) {
	t.Setenv("CHEF_REDIS_ADDR", "127.0.0.1:1")
	t.Setenv("CHEF_REDIS_CLUSTER_ADDRS", "")
	t.Setenv("CHEF_REDIS_TLS_ENABLED", "false")
	client, err := valkeyboot.OpenFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	cfg, err := loadControlPlaneFile(filepath.Join("..", "..", "configs", "control-plane.json"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := migrateLegacyWorkflowConcurrencyWithConfig(ctx, cfg, client.DurabilityPin()); err == nil {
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

func (failingControlSlotPin) ScanSlot(context.Context, string, string, int64) ([]string, error) {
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
	if _, err := loadControlPlaneFile(filepath.Join(t.TempDir(), "missing.json")); err == nil {
		t.Fatal("missing migration control-plane config accepted")
	}
}

func TestControlPlaneHandlerMountedAndFailsClosedWithoutToken(t *testing.T) {
	setServingEnv(t)
	client, err := valkeyboot.OpenFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	handlers, err := buildPlaneHandlersWithBootstrap(context.Background(), []string{"control"}, os.Getenv("CHEF_CONTROL_CONFIG"), os.Getenv("CHEF_SCHEMA_DIR"), client.DurabilityPin(), nil, controlPlaneBootstrapOptions{})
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
	const wantClientID = "svc-control+plane"
	const wantClientSecret = "sec%ret:val+1"
	introspection := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rawAuth := r.Header.Get("Authorization")
		if !strings.HasPrefix(rawAuth, "Basic ") {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"invalid_client"}`))
			return
		}
		decoded, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(rawAuth, "Basic "))
		if err != nil {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"invalid_client"}`))
			return
		}
		parts := strings.SplitN(string(decoded), ":", 2)
		gotID, idErr := url.QueryUnescape(parts[0])
		gotSecret := ""
		var secErr error
		if len(parts) == 2 {
			gotSecret, secErr = url.QueryUnescape(parts[1])
		}
		if len(parts) != 2 || idErr != nil || secErr != nil || gotID != wantClientID || gotSecret != wantClientSecret {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"invalid_client"}`))
			return
		}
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
	t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_ID", wantClientID)
	t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET", wantClientSecret)

	client, err := valkeyboot.OpenFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	handlers, err := buildPlaneHandlersWithBootstrap(context.Background(), []string{"control"}, os.Getenv("CHEF_CONTROL_CONFIG"), os.Getenv("CHEF_SCHEMA_DIR"), client.DurabilityPin(), nil, controlPlaneBootstrapOptions{})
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
	for _, fragment := range []string{`"schema_count":22`, `"planes":["control"]`} {
		if !strings.Contains(res.Body.String(), fragment) {
			t.Fatalf("capabilities body %s missing %s", res.Body.String(), fragment)
		}
	}
}

func TestControlAuthenticatorIntrospectSecretFileAndValidation(t *testing.T) {
	setServingEnv(t)
	cfg, err := loadControlPlaneFile(os.Getenv("CHEF_CONTROL_CONFIG"))
	if err != nil {
		t.Fatal(err)
	}

	t.Run("secret file trims trailing whitespace and authenticates via client_secret_post", func(t *testing.T) {
		secretPath := filepath.Join(t.TempDir(), "introspect.secret")
		if err := os.WriteFile(secretPath, []byte("file-sec+ret:1\n\r\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		var sawAuthHeader string
		var gotID, gotSecret string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			sawAuthHeader = r.Header.Get("Authorization")
			if err := r.ParseForm(); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			gotID = r.PostForm.Get("client_id")
			gotSecret = r.PostForm.Get("client_secret")
			if sawAuthHeader != "" || gotID != "svc-file" || gotSecret != "file-sec+ret:1" {
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = w.Write([]byte(`{"error":"invalid_client"}`))
				return
			}
			w.Header().Set("Content-Type", "application/json")
			exp := strconv.FormatInt(time.Now().Add(time.Hour).Unix(), 10)
			_, _ = w.Write([]byte(`{"active":true,"sub":"ops-file","scope":"control:read","aud":"chefgroep-orchestrator","exp":` + exp + `}`))
		}))
		t.Cleanup(srv.Close)

		t.Setenv("CHEF_AUTH_INTROSPECT_URL", srv.URL)
		t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_ID", "svc-file")
		t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET", "")
		t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET_FILE", secretPath)
		t.Setenv("CHEF_AUTH_INTROSPECT_AUTH_METHOD", "client_secret_post")

		authn, err := controlAuthenticator(cfg, nil)
		if err != nil {
			t.Fatalf("controlAuthenticator: %v", err)
		}
		req := httptest.NewRequest(http.MethodPost, "/v1/control/pools", nil)
		principal, err := authn.Authenticate(t.Context(), req, "tok-from-file")
		if err != nil || principal.Subject != "ops-file" {
			t.Fatalf("Authenticate = (%+v, %v); want ops-file", principal, err)
		}
		if sawAuthHeader != "" {
			t.Errorf("client_secret_post sent Authorization header %q", sawAuthHeader)
		}
	})

	t.Run("missing secret file fails closed", func(t *testing.T) {
		t.Setenv("CHEF_AUTH_INTROSPECT_URL", "http://127.0.0.1:1/introspect")
		t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_ID", "svc-file")
		t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET", "")
		t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET_FILE", filepath.Join(t.TempDir(), "does-not-exist"))
		t.Setenv("CHEF_AUTH_INTROSPECT_AUTH_METHOD", "")
		if _, err := controlAuthenticator(cfg, nil); err == nil {
			t.Fatal("expected error for missing CHEF_AUTH_INTROSPECT_CLIENT_SECRET_FILE")
		}
	})

	t.Run("empty secret file fails closed", func(t *testing.T) {
		secretPath := filepath.Join(t.TempDir(), "empty.secret")
		if err := os.WriteFile(secretPath, []byte("  \n\t "), 0o600); err != nil {
			t.Fatal(err)
		}
		t.Setenv("CHEF_AUTH_INTROSPECT_URL", "http://127.0.0.1:1/introspect")
		t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_ID", "svc-file")
		t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET", "")
		t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET_FILE", secretPath)
		t.Setenv("CHEF_AUTH_INTROSPECT_AUTH_METHOD", "")
		if _, err := controlAuthenticator(cfg, nil); err == nil {
			t.Fatal("expected error for empty CHEF_AUTH_INTROSPECT_CLIENT_SECRET_FILE")
		}
	})

	t.Run("partial credentials and invalid auth method fail closed", func(t *testing.T) {
		t.Setenv("CHEF_AUTH_INTROSPECT_URL", "http://127.0.0.1:1/introspect")
		t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_ID", "svc-only")
		t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET", "")
		t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET_FILE", "")
		t.Setenv("CHEF_AUTH_INTROSPECT_AUTH_METHOD", "")
		if _, err := controlAuthenticator(cfg, nil); err == nil {
			t.Fatal("expected error for client_id without secret")
		}

		t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET", "sec")
		t.Setenv("CHEF_AUTH_INTROSPECT_AUTH_METHOD", "private_key_jwt")
		if _, err := controlAuthenticator(cfg, nil); err == nil {
			t.Fatal("expected error for unsupported CHEF_AUTH_INTROSPECT_AUTH_METHOD")
		}
	})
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
	client, err := valkeyboot.OpenFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	handlers, err := buildPlaneHandlersWithBootstrap(context.Background(), []string{"control"}, os.Getenv("CHEF_CONTROL_CONFIG"), os.Getenv("CHEF_SCHEMA_DIR"), client.DurabilityPin(), nil, controlPlaneBootstrapOptions{})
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
	for _, aud := range []string{"https://orchestra.chefgroep.online", "chefgroep-orchestrator"} {
		t.Run("aud="+aud, func(t *testing.T) {
			signed := signedControlJWT(t, priv, func(b *jwt.Builder) *jwt.Builder {
				return b.Subject("ops-test").
					Issuer("https://issuer.example.test").
					Audience([]string{aud}).
					IssuedAt(now).
					Expiration(now.Add(9*time.Minute)).
					Claim("scope", "control:read")
			})
			req := httptest.NewRequest(http.MethodGet, "/v1/control/meta/capabilities", nil)
			req.Header.Set("Authorization", "Bearer "+signed)
			res := httptest.NewRecorder()
			mux.ServeHTTP(res, req)
			if res.Code != http.StatusOK {
				t.Fatalf("local JWKS capabilities (aud=%s) status = %d body=%s; want 200", aud, res.Code, res.Body.String())
			}
		})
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
	if _, err := buildTelemetryPlaneRuntimeWithControl("../../configs/control-plane.json", nil, nil, nil); err == nil {
		t.Fatal("expected error for nil Valkey pin in buildTelemetryPlaneRuntimeWithControl")
	}
}

func TestControlPlaneDualAudienceAndRequireScopeAuthorization(t *testing.T) {
	cfg, err := loadControlPlaneFile("../../configs/control-plane.json")
	if err != nil {
		t.Fatalf("load canonical control-plane.json: %v", err)
	}
	const canonicalAud = "https://orchestra.chefgroep.online"
	const legacyAud = "chefgroep-orchestrator"
	if cfg.Auth.Audience != canonicalAud {
		t.Fatalf("auth.audience = %q; want %q", cfg.Auth.Audience, canonicalAud)
	}
	if len(cfg.Auth.CompatibilityAudiences) != 1 || cfg.Auth.CompatibilityAudiences[0] != legacyAud {
		t.Fatalf("auth.compatibility_audiences = %v; want [%q]", cfg.Auth.CompatibilityAudiences, legacyAud)
	}

	// Wildcard and empty audiences must fail config validation.
	badAud := cfg
	badAud.Auth.Audience = "*"
	if err := validateControlPlaneFile(badAud); err == nil {
		t.Fatal("expected error for wildcard auth.audience")
	}
	badCompat := cfg
	badCompat.Auth.CompatibilityAudiences = []string{"*"}
	if err := validateControlPlaneFile(badCompat); err == nil {
		t.Fatal("expected error for wildcard auth.compatibility_audiences")
	}

	// End-to-end: mint JWTs for canonical HTTPS Orchestra URI with control:read and
	// control:lease:worker, verify through controlAuthenticator, and pass
	// RequireScopeAuthorization at the control HTTP transport boundary.
	jwksSrv, priv := controlTestJWKS(t)

	t.Setenv("CHEF_BOOTSTRAP_OIDC_ISSUER", "https://auth.chefgroep.online")
	t.Setenv("CHEF_BOOTSTRAP_OIDC_JWKS_URL", jwksSrv.URL)
	t.Setenv("CHEF_AUTH_INTROSPECT_URL", "")

	authn, err := controlAuthenticator(cfg, nil)
	if err != nil {
		t.Fatalf("controlAuthenticator: %v", err)
	}

	protected := controlhttp.RequireScopeAuthorization(cfg.Scopes, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	now := time.Now()

	for _, tc := range []struct {
		name     string
		method   string
		path     string
		aud      string
		scope    string
		wantAuth bool
		wantCode int
	}{
		{
			name:     "canonical HTTPS aud with control:read passes GET",
			method:   http.MethodGet,
			path:     "/v1/control/meta/capabilities",
			aud:      canonicalAud,
			scope:    "control:read",
			wantAuth: true,
			wantCode: http.StatusOK,
		},
		{
			name:     "canonical HTTPS aud with control:lease:worker passes worker lease acquire",
			method:   http.MethodPost,
			path:     "/v1/control/exclusive-leases/acquire",
			aud:      canonicalAud,
			scope:    "control:lease:worker",
			wantAuth: true,
			wantCode: http.StatusOK,
		},
		{
			name:     "canonical HTTPS aud with control:read rejected on worker lease acquire",
			method:   http.MethodPost,
			path:     "/v1/control/exclusive-leases/acquire",
			aud:      canonicalAud,
			scope:    "control:read",
			wantAuth: true,
			wantCode: http.StatusForbidden,
		},
		{
			name:     "legacy compatibility aud with control:read passes GET",
			method:   http.MethodGet,
			path:     "/v1/control/meta/capabilities",
			aud:      legacyAud,
			scope:    "control:read",
			wantAuth: true,
			wantCode: http.StatusOK,
		},
		{
			name:     "unrelated aud fails authentication",
			method:   http.MethodGet,
			path:     "/v1/control/meta/capabilities",
			aud:      "https://unrelated.chefgroep.online",
			scope:    "control:read",
			wantAuth: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			signed := signedControlJWT(t, priv, func(b *jwt.Builder) *jwt.Builder {
				return b.Subject("service:chef-runner").
					Issuer("https://auth.chefgroep.online").
					Audience([]string{tc.aud}).
					IssuedAt(now).
					Expiration(now.Add(5*time.Minute)).
					Claim("scope", tc.scope)
			})
			req := httptest.NewRequest(tc.method, tc.path, nil)
			principal, authErr := authn.Authenticate(t.Context(), req, signed)
			if !tc.wantAuth {
				if authErr == nil {
					t.Fatalf("Authenticate succeeded for aud=%q; want error", tc.aud)
				}
				return
			}
			if authErr != nil {
				t.Fatalf("Authenticate failed: %v", authErr)
			}
			rec := httptest.NewRecorder()
			protected.ServeHTTP(rec, req.WithContext(auth.WithPrincipal(req.Context(), principal)))
			if rec.Code != tc.wantCode {
				t.Fatalf("status = %d body=%s; want %d", rec.Code, rec.Body.String(), tc.wantCode)
			}
		})
	}
}

func TestNodeAndTelemetryPlanesEnforceWAFBodyAndRateLimits(t *testing.T) {
	setServingEnv(t)
	raw, err := os.ReadFile(filepath.Join("..", "..", "configs", "control-plane.json"))
	if err != nil {
		t.Fatal(err)
	}
	writeWAFVariant := func(maxBody int64, rateRequests int, windowMS int64) string {
		t.Helper()
		var doc map[string]any
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatal(err)
		}
		waf := doc["waf"].(map[string]any)
		waf["max_body_bytes"] = maxBody
		waf["rate_limit_requests"] = rateRequests
		waf["rate_limit_window_ms"] = windowMS
		waf["max_entries"] = 16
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

	tightCfg := writeWAFVariant(32, 2, 60000)
	nodeRT, err := buildNodePlaneRuntime(tightCfg, failingControlSlotPin{}, validTestContract(), nil, nil)
	if err != nil {
		t.Fatalf("buildNodePlaneRuntime: %v", err)
	}
	if nodeRT.closer != nil {
		t.Cleanup(func() { _ = nodeRT.closer.Close() })
	}
	telemetryRT, err := buildTelemetryPlaneRuntimeWithControl(tightCfg, failingControlSlotPin{}, nil, nil)
	if err != nil {
		t.Fatalf("buildTelemetryPlaneRuntimeWithControl: %v", err)
	}
	if telemetryRT.closer != nil {
		t.Cleanup(func() { _ = telemetryRT.closer.Close() })
	}
	telemetryHandler := telemetryRT.handler

	assertPlaneWAF := func(t *testing.T, h http.Handler, oversizedMethod, oversizedPath, wsPath string, wantWSStatus int) {
		t.Helper()
		// Oversized request body must be rejected with 413 before auth.
		overReq := httptest.NewRequest(oversizedMethod, oversizedPath, strings.NewReader(strings.Repeat("x", 64)))
		overReq.RemoteAddr = "198.51.100.10:4000"
		overRec := httptest.NewRecorder()
		h.ServeHTTP(overRec, overReq)
		if overRec.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("%s oversized status=%d body=%s; want 413", oversizedPath, overRec.Code, overRec.Body.String())
		}

		// Per-client rate limit must protect unauthenticated WebSocket upgrade routes.
		for i := 0; i < 2; i++ {
			wsReq := httptest.NewRequest(http.MethodGet, wsPath, nil)
			wsReq.RemoteAddr = "198.51.100.20:4001"
			wsRec := httptest.NewRecorder()
			h.ServeHTTP(wsRec, wsReq)
			if wsRec.Code != wantWSStatus {
				t.Fatalf("%s attempt %d status=%d body=%s; want %d", wsPath, i+1, wsRec.Code, wsRec.Body.String(), wantWSStatus)
			}
		}
		limitedReq := httptest.NewRequest(http.MethodGet, wsPath, nil)
		limitedReq.RemoteAddr = "198.51.100.20:4002"
		limitedRec := httptest.NewRecorder()
		h.ServeHTTP(limitedRec, limitedReq)
		if limitedRec.Code != http.StatusTooManyRequests || !strings.Contains(limitedRec.Body.String(), "ERR_RATE_LIMITED") {
			t.Fatalf("%s rate-limited status=%d body=%s; want 429 ERR_RATE_LIMITED", wsPath, limitedRec.Code, limitedRec.Body.String())
		}
		if limitedRec.Header().Get("Retry-After") == "" {
			t.Fatalf("%s rate-limited response missing Retry-After header", wsPath)
		}

		// Distinct client IP retains its own bucket.
		otherReq := httptest.NewRequest(http.MethodGet, wsPath, nil)
		otherReq.RemoteAddr = "198.51.100.21:4003"
		otherRec := httptest.NewRecorder()
		h.ServeHTTP(otherRec, otherReq)
		if otherRec.Code != wantWSStatus {
			t.Fatalf("%s other client status=%d body=%s; want %d", wsPath, otherRec.Code, otherRec.Body.String(), wantWSStatus)
		}
	}

	t.Run("plane 2 node WAF", func(t *testing.T) {
		assertPlaneWAF(t, nodeRT.handler, http.MethodPost, "/v1/node/enroll", "/v1/node/sys_1/channel", http.StatusBadRequest)
	})
	t.Run("plane 3 telemetry WAF", func(t *testing.T) {
		assertPlaneWAF(t, telemetryHandler, http.MethodPost, "/v1/telemetry/dlq/sub_1/replay", "/v1/telemetry/ws", http.StatusUnauthorized)
	})

	// Invalid WAF rate limit config must fail closed on both planes.
	badRateCfg := writeWAFVariant(32, 0, 60000)
	if _, err := buildNodePlaneRuntime(badRateCfg, failingControlSlotPin{}, validTestContract(), nil, nil); err == nil {
		t.Fatal("buildNodePlaneRuntime accepted zero WAF rate_limit_requests")
	}
	if _, err := buildTelemetryPlaneRuntimeWithControl(badRateCfg, failingControlSlotPin{}, nil, nil); err == nil {
		t.Fatal("buildTelemetryPlaneRuntimeWithControl accepted zero WAF rate_limit_requests")
	}
}

func signServerWebhook(t *testing.T, id string, ts int64, body []byte, secret string) http.Header {
	t.Helper()
	rawKey, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(secret, "whsec_"))
	if err != nil {
		t.Fatalf("decode test webhook secret: %v", err)
	}
	tsStr := strconv.FormatInt(ts, 10)
	mac := hmac.New(sha256.New, rawKey)
	_, _ = mac.Write([]byte(id + "." + tsStr + "." + string(body)))
	h := http.Header{}
	h.Set("webhook-id", id)
	h.Set("webhook-timestamp", tsStr)
	h.Set("webhook-signature", "v1,"+base64.StdEncoding.EncodeToString(mac.Sum(nil)))
	return h
}

func TestControlAndNodePlanesEnforceSharedDenylistAcrossAllLifecycleEvents(t *testing.T) {
	jwksSrv, priv := controlTestJWKS(t)

	newSecret := "whsec_" + base64.StdEncoding.EncodeToString([]byte("chef-server-new-webhook-secret!!"))
	oldSecret := "whsec_" + base64.StdEncoding.EncodeToString([]byte("chef-server-old-webhook-secret!!"))

	t.Setenv("CHEF_BOOTSTRAP_OIDC_ISSUER", "https://auth.chefgroep.online")
	t.Setenv("CHEF_BOOTSTRAP_OIDC_JWKS_URL", jwksSrv.URL)
	t.Setenv("CHEF_AUTH_INTROSPECT_URL", "")
	t.Setenv("CHEF_AUTH_LIFECYCLE_WEBHOOK_SECRETS", newSecret+","+oldSecret)
	t.Setenv("CHEF_AUTH_LIFECYCLE_WEBHOOK_SECRET", "")
	t.Setenv("CHEF_AUTH_LIFECYCLE_WEBHOOK_SECRETS_FILE", "")

	controlCfgPath := filepath.Join("..", "..", "configs", "control-plane.json")
	schemaDir := filepath.Join("..", "..", "schemas")
	contract := validTestContract()

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelInfo}))

	handlers, err := buildPlaneHandlersWithBootstrap(context.Background(), []string{"control", "node"}, controlCfgPath, schemaDir, newFakeServerRevocationPin(t), logger, controlPlaneBootstrapOptions{}, contract)
	if err != nil {
		t.Fatalf("buildPlaneHandlers: %v", err)
	}
	t.Cleanup(handlers.Close)
	if handlers.denylist == nil {
		t.Fatal("expected buildPlaneHandlers to initialize shared denylist")
	}
	if handlers.lifecycleWebhook == nil {
		t.Fatal("expected buildPlaneHandlers to initialize lifecycleWebhook handler")
	}

	mux := http.NewServeMux()
	mountLifecycleWebhook(mux, handlers)
	if err := mountPlanes(mux, []string{"control", "node"}, handlers); err != nil {
		t.Fatalf("mountPlanes: %v", err)
	}

	// Non-POST requests to the dedicated webhook route return 405 rather than falling through to control plane auth.
	getRec := httptest.NewRecorder()
	mux.ServeHTTP(getRec, httptest.NewRequest(http.MethodGet, lifecycleWebhookRoute, nil))
	if getRec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("GET %s status = %d; want 405", lifecycleWebhookRoute, getRec.Code)
	}

	cfg, err := loadControlPlaneFile(controlCfgPath)
	if err != nil {
		t.Fatalf("loadControlPlaneFile: %v", err)
	}
	nodeAuth, err := nodePlaneAuthenticator(cfg, contract, handlers.denylist)
	if err != nil {
		t.Fatalf("nodePlaneAuthenticator: %v", err)
	}

	now := time.Now().UTC()
	mintToken := func(sub, jti, sid string) string {
		t.Helper()
		return signedControlJWT(t, priv, func(b *jwt.Builder) *jwt.Builder {
			b = b.Subject(sub).
				JwtID(jti).
				Issuer("https://auth.chefgroep.online").
				Audience([]string{"https://orchestra.chefgroep.online"}).
				IssuedAt(now).
				Expiration(now.Add(5*time.Minute)).
				Claim("scope", "control:read")
			if sid != "" {
				b = b.Claim("sid", sid)
			}
			return b
		})
	}

	callControl := func(tok string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, "/v1/control/meta/capabilities", nil)
		req.Header.Set("Authorization", "Bearer "+tok)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec
	}

	verifyNode := func(sub, tok string) error {
		req := httptest.NewRequest(http.MethodPost, "/v1/node/sys/"+sub+"/heartbeat", nil)
		req.SetPathValue("sysId", sub)
		_, err := nodeAuth.Authenticate(t.Context(), req, tok)
		return err
	}

	deliverFixture := func(eventType, msgID, secret string) {
		t.Helper()
		fixturePath := filepath.Join("..", "..", "internal", "auth", "testdata", "lifecycle_webhooks", eventType+".json")
		body, err := os.ReadFile(fixturePath)
		if err != nil {
			t.Fatalf("read golden fixture %s: %v", fixturePath, err)
		}
		req := httptest.NewRequest(http.MethodPost, lifecycleWebhookRoute, bytes.NewReader(body))
		req.Header = signServerWebhook(t, msgID, now.Unix(), body, secret)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s: webhook status = %d body=%s; want 200", eventType, rec.Code, rec.Body.String())
		}
	}

	// 1. account.suspended (signed with oldSecret to verify dual-secret rotation): rejects on both control and node planes.
	acctTok := mintToken("acct_lifecycle_1", "jti_acct_1", "")
	if rec := callControl(acctTok); rec.Code == http.StatusUnauthorized {
		t.Fatalf("expected control plane token to pass before suspension, got 401: %s", rec.Body.String())
	}
	if err := verifyNode("acct_lifecycle_1", acctTok); err != nil {
		t.Fatalf("expected node plane token to pass before suspension, got %v", err)
	}

	deliverFixture("account.suspended", "msg_srv_1", oldSecret)

	if rec := callControl(acctTok); rec.Code != http.StatusUnauthorized || !strings.Contains(rec.Body.String(), "token_revoked") {
		t.Fatalf("control plane after account.suspended: status=%d body=%s; want 401 token_revoked", rec.Code, rec.Body.String())
	}
	if err := verifyNode("acct_lifecycle_1", acctTok); !errors.Is(err, auth.ErrTokenRevoked) {
		t.Fatalf("node plane after account.suspended: err=%v; want ErrTokenRevoked", err)
	}

	// 2. account.resumed (signed with newSecret): clears subject revocation on both planes.
	deliverFixture("account.resumed", "msg_srv_2", newSecret)

	freshAcctTok := mintToken("acct_lifecycle_1", "jti_acct_2", "")
	if rec := callControl(freshAcctTok); rec.Code == http.StatusUnauthorized {
		t.Fatalf("control plane after account.resumed: unexpected 401: %s", rec.Body.String())
	}
	if err := verifyNode("acct_lifecycle_1", freshAcctTok); err != nil {
		t.Fatalf("node plane after account.resumed: err=%v; want nil", err)
	}

	// 3. session.revoked: rejects subject and sid on both planes.
	deliverFixture("session.revoked", "msg_srv_3", newSecret)
	sessionTok := mintToken("acct_session_1", "jti_sess_1", "")
	if rec := callControl(sessionTok); rec.Code != http.StatusUnauthorized || !strings.Contains(rec.Body.String(), "token_revoked") {
		t.Fatalf("control plane after session.revoked: status=%d body=%s; want 401 token_revoked", rec.Code, rec.Body.String())
	}
	if err := verifyNode("acct_session_1", sessionTok); !errors.Is(err, auth.ErrTokenRevoked) {
		t.Fatalf("node plane after session.revoked: err=%v; want ErrTokenRevoked", err)
	}
	sidTok := mintToken("acct_sid_only", "jti_sid_only", "sess_lifecycle_1")
	if err := verifyNode("acct_sid_only", sidTok); !errors.Is(err, auth.ErrTokenRevoked) {
		t.Fatalf("node plane sid after session.revoked: err=%v; want ErrTokenRevoked", err)
	}

	// 4. grant.revoked: rejects subject and grant_id on both planes.
	deliverFixture("grant.revoked", "msg_srv_4", newSecret)
	grantTok := mintToken("acct_grant_1", "jti_grant_1", "")
	if rec := callControl(grantTok); rec.Code != http.StatusUnauthorized || !strings.Contains(rec.Body.String(), "token_revoked") {
		t.Fatalf("control plane after grant.revoked: status=%d body=%s; want 401 token_revoked", rec.Code, rec.Body.String())
	}
	if err := verifyNode("acct_grant_1", grantTok); !errors.Is(err, auth.ErrTokenRevoked) {
		t.Fatalf("node plane after grant.revoked: err=%v; want ErrTokenRevoked", err)
	}

	// 5. group.membership_changed: rejects subject on both planes.
	deliverFixture("group.membership_changed", "msg_srv_5", newSecret)
	groupTok := mintToken("acct_group_1", "jti_grp_1", "")
	if rec := callControl(groupTok); rec.Code != http.StatusUnauthorized || !strings.Contains(rec.Body.String(), "token_revoked") {
		t.Fatalf("control plane after group.membership_changed: status=%d body=%s; want 401 token_revoked", rec.Code, rec.Body.String())
	}
	if err := verifyNode("acct_group_1", groupTok); !errors.Is(err, auth.ErrTokenRevoked) {
		t.Fatalf("node plane after group.membership_changed: err=%v; want ErrTokenRevoked", err)
	}

	// 6-8. group.created, group.updated, group.removed: acknowledged cleanly with telemetry.
	for i, eventType := range []string{"group.created", "group.updated", "group.removed"} {
		deliverFixture(eventType, fmt.Sprintf("msg_srv_grp_%d", i), newSecret)
		if !strings.Contains(logBuf.String(), `"event_type":"`+eventType+`"`) {
			t.Fatalf("missing structured log for %s: %s", eventType, logBuf.String())
		}
	}
}

func TestLifecycleWebhookStartupConfigAndFailClosed(t *testing.T) {
	controlCfgPath := filepath.Join("..", "..", "configs", "control-plane.json")
	cfg, err := loadControlPlaneFile(controlCfgPath)
	if err != nil {
		t.Fatalf("loadControlPlaneFile: %v", err)
	}
	contract := validTestContract()
	contract.NodeJWTMaxTTLSec = 900
	if got := lifecycleWebhookRevocationTTL(cfg, contract); got != 900*time.Second {
		t.Fatalf("lifecycleWebhookRevocationTTL = %s; want 900s", got)
	}

	denylist := auth.NewRevocationDenylist(16, nil)

	// Unset env vars disable the receiver cleanly.
	t.Setenv("CHEF_AUTH_LIFECYCLE_WEBHOOK_SECRETS", "")
	t.Setenv("CHEF_AUTH_LIFECYCLE_WEBHOOK_SECRET", "")
	t.Setenv("CHEF_AUTH_LIFECYCLE_WEBHOOK_SECRETS_FILE", "")
	h, err := buildLifecycleWebhookHandlerFromPath(controlCfgPath, contract, denylist, nil, nil, nil)
	if err != nil || h != nil {
		t.Fatalf("unset webhook env: handler=%v err=%v; want (nil, nil)", h, err)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	attrsDisabled := listeningAttrs(ln, serverConfig{planes: []string{"control"}}, false, false)
	if !hasSlogBoolAttr(attrsDisabled, "lifecycle_webhook", false) {
		t.Fatalf("expected lifecycle_webhook=false in listeningAttrs, got %v", attrsDisabled)
	}

	// Secrets file succeeds and startup attributes report enabled + path.
	secretFile := filepath.Join(t.TempDir(), "webhook.secrets")
	validSecret := "whsec_" + base64.StdEncoding.EncodeToString([]byte("file-loaded-webhook-secret-32byt"))
	if err := os.WriteFile(secretFile, []byte(validSecret+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CHEF_AUTH_LIFECYCLE_WEBHOOK_SECRETS_FILE", secretFile)
	h, err = buildLifecycleWebhookHandlerFromPath(controlCfgPath, contract, denylist, nil, nil, nil)
	if err != nil || h == nil {
		t.Fatalf("valid secrets file: handler=%v err=%v; want non-nil handler", h, err)
	}
	attrsEnabled := listeningAttrs(ln, serverConfig{
		planes:   []string{"control"},
		handlers: planeHandlers{lifecycleWebhook: h},
	}, false, false)
	if !hasSlogBoolAttr(attrsEnabled, "lifecycle_webhook", true) {
		t.Fatalf("expected lifecycle_webhook=true in listeningAttrs, got %v", attrsEnabled)
	}

	// Invalid configurations must fail closed at startup.
	badCases := []struct {
		name  string
		env   string
		value string
	}{
		{name: "invalid base64", env: "CHEF_AUTH_LIFECYCLE_WEBHOOK_SECRETS", value: "whsec_!!!invalid!!!"},
		{name: "empty whsec", env: "CHEF_AUTH_LIFECYCLE_WEBHOOK_SECRETS", value: "whsec_"},
		{name: "empty comma segment", env: "CHEF_AUTH_LIFECYCLE_WEBHOOK_SECRETS", value: validSecret + ","},
		{name: "blank single secret", env: "CHEF_AUTH_LIFECYCLE_WEBHOOK_SECRET", value: "   "},
		{name: "missing secrets file", env: "CHEF_AUTH_LIFECYCLE_WEBHOOK_SECRETS_FILE", value: filepath.Join(t.TempDir(), "missing")},
		{name: "path traversal secrets file", env: "CHEF_AUTH_LIFECYCLE_WEBHOOK_SECRETS_FILE", value: t.TempDir() + "/../secret"},
		{name: "directory as secrets file", env: "CHEF_AUTH_LIFECYCLE_WEBHOOK_SECRETS_FILE", value: t.TempDir()},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("CHEF_AUTH_LIFECYCLE_WEBHOOK_SECRETS", "")
			t.Setenv("CHEF_AUTH_LIFECYCLE_WEBHOOK_SECRET", "")
			t.Setenv("CHEF_AUTH_LIFECYCLE_WEBHOOK_SECRETS_FILE", "")
			t.Setenv(tc.env, tc.value)
			if _, err := buildLifecycleWebhookHandlerFromPath(controlCfgPath, contract, denylist, nil, nil, nil); err == nil {
				t.Fatalf("%s: expected startup error, got nil", tc.name)
			}
		})
	}

	t.Run("introspect secret file rejects traversal and directory", func(t *testing.T) {
		for _, badPath := range []string{
			t.TempDir() + "/../secret",
			t.TempDir(),
		} {
			t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET", "")
			t.Setenv("CHEF_AUTH_INTROSPECT_CLIENT_SECRET_FILE", badPath)
			if _, _, _, err := readIntrospectAuthFromEnv(); err == nil {
				t.Fatalf("readIntrospectAuthFromEnv(%q): expected error, got nil", badPath)
			}
		}
	})
}

func hasSlogBoolAttr(attrs []slog.Attr, key string, want bool) bool {
	for _, a := range attrs {
		if a.Key == key && a.Value.Kind() == slog.KindBool && a.Value.Bool() == want {
			return true
		}
	}
	return false
}
