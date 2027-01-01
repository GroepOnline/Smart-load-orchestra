package serverapp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/bootstrap"
	bootstrapvalkey "github.com/GroepOnline/Smart-load-orchestra/internal/bootstrap/valkey"
	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func TestEffectiveBootstrapRecordsApplyOfflineContract(t *testing.T) {
	validator, err := bootstrap.CompileSchemas(filepath.Join("..", "..", "schemas"))
	if err != nil {
		t.Fatal(err)
	}
	contract := bootstrap.PolicyOverrides{
		HeartbeatIntervalMS: 100,
		AcceptTTLMS:         5000,
		RunningLeaseTTLMS:   4000,
		ReaperIntervalMS:    100,
		FailoverBudgetMS:    100,
		SelfFenceMarginMS:   20,
		NodeJWTMaxTTLSec:    600,
	}
	records, err := bootstrap.LoadEffectiveBootstrapRecords(validator, filepath.Join("..", "..", "configs", "bootstrap"), contract)
	if err != nil {
		t.Fatal(err)
	}
	var policy *domain.PlatformPolicy
	for _, record := range records {
		if record.Stem != string(domain.KindPlatformPolicy) {
			continue
		}
		var decoded domain.PlatformPolicy
		if err := json.Unmarshal(record.Raw, &decoded); err != nil {
			t.Fatal(err)
		}
		policy = &decoded
	}
	if policy == nil {
		t.Fatal("effective bootstrap records lack platform policy")
	}
	if policy.HeartbeatIntervalMs != contract.HeartbeatIntervalMS || policy.AcceptTTLMs != contract.AcceptTTLMS || policy.RunningLeaseTTLMs != contract.RunningLeaseTTLMS || policy.ReaperIntervalMs != contract.ReaperIntervalMS || policy.FailoverBudgetMs != contract.FailoverBudgetMS || policy.SelfFenceMarginMs != contract.SelfFenceMarginMS || policy.NodeJWTMaxTTLSec != contract.NodeJWTMaxTTLSec {
		t.Fatalf("effective policy timings=%+v want %+v", policy, contract)
	}
}

func TestEffectiveBootstrapRecordsRejectInvalidOfflineContract(t *testing.T) {
	validator, err := bootstrap.CompileSchemas(filepath.Join("..", "..", "schemas"))
	if err != nil {
		t.Fatal(err)
	}
	contract := bootstrap.PolicyOverrides{
		HeartbeatIntervalMS: 5000,
		AcceptTTLMS:         1,
		RunningLeaseTTLMS:   45000,
		ReaperIntervalMS:    100,
		FailoverBudgetMS:    15000,
		SelfFenceMarginMS:   20,
		NodeJWTMaxTTLSec:    600,
	}
	if _, err := bootstrap.LoadEffectiveBootstrapRecords(validator, filepath.Join("..", "..", "configs", "bootstrap"), contract); err == nil {
		t.Fatal("invalid effective offline contract accepted")
	}
}

func TestBootstrapWriteEnabled(t *testing.T) {
	t.Run("flag wins", func(t *testing.T) {
		t.Setenv("CHEF_BOOTSTRAP_WRITE", "false")
		got, err := bootstrapWriteEnabled(true)
		if err != nil || !got {
			t.Fatalf("got=%v err=%v, want true", got, err)
		}
	})
	t.Run("env true", func(t *testing.T) {
		t.Setenv("CHEF_BOOTSTRAP_WRITE", "true")
		got, err := bootstrapWriteEnabled(false)
		if err != nil || !got {
			t.Fatalf("got=%v err=%v, want true", got, err)
		}
	})
	t.Run("env false", func(t *testing.T) {
		t.Setenv("CHEF_BOOTSTRAP_WRITE", "false")
		got, err := bootstrapWriteEnabled(false)
		if err != nil || got {
			t.Fatalf("got=%v err=%v, want false", got, err)
		}
	})
	t.Run("invalid env", func(t *testing.T) {
		t.Setenv("CHEF_BOOTSTRAP_WRITE", "perhaps")
		if _, err := bootstrapWriteEnabled(false); err == nil {
			t.Fatal("invalid CHEF_BOOTSTRAP_WRITE accepted")
		}
	})
}

type fakeBootstrapInitialStore struct {
	rev      int64
	revErr   error
	policies []json.RawMessage
	scanErr  error
}

func (f *fakeBootstrapInitialStore) Load(context.Context, domain.EntityKind, string) (json.RawMessage, int64, error) {
	return nil, 0, redisstore.ErrNotFound
}

func (f *fakeBootstrapInitialStore) Create(context.Context, domain.EntityKind, json.RawMessage) error {
	return nil
}

func (f *fakeBootstrapInitialStore) Scan(_ context.Context, kind domain.EntityKind, _ string, _ int) ([]json.RawMessage, string, error) {
	if f.scanErr != nil {
		return nil, "", f.scanErr
	}
	if kind == domain.KindPlatformPolicy {
		return f.policies, "", nil
	}
	return nil, "", nil
}

func (f *fakeBootstrapInitialStore) LoadConfigRevision(context.Context) (int64, string, error) {
	if f.revErr != nil {
		return 0, "", f.revErr
	}
	if f.rev == 0 {
		return 0, "", redisstore.ErrNotFound
	}
	return f.rev, "", nil
}

func (f *fakeBootstrapInitialStore) InitConfigRevision(context.Context) error {
	f.rev = 1
	return nil
}

func (f *fakeBootstrapInitialStore) SyncPoolSystem(context.Context, domain.System, int64) error {
	return nil
}

func (f *fakeBootstrapInitialStore) SyncBudgetLimit(context.Context, string, int64, int64) error {
	return nil
}

func TestWriteInitialBootstrapConfigWarnsWhenUnseeded(t *testing.T) {
	cases := []struct {
		name     string
		store    *fakeBootstrapInitialStore
		wantWarn bool
	}{
		{
			name:     "unseeded_emits_warning",
			store:    &fakeBootstrapInitialStore{},
			wantWarn: true,
		},
		{
			name:     "seeded_via_config_revision_silent",
			store:    &fakeBootstrapInitialStore{rev: 1},
			wantWarn: false,
		},
		{
			name:     "seeded_via_platform_policy_silent",
			store:    &fakeBootstrapInitialStore{policies: []json.RawMessage{json.RawMessage(`{"id":"pol_1"}`)}},
			wantWarn: false,
		},
		{
			name:     "valkey_unreachable_does_not_fail_startup",
			store:    &fakeBootstrapInitialStore{revErr: errors.New("connection refused")},
			wantWarn: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
			err := writeInitialBootstrapConfig(t.Context(), tc.store, nil, controlPlaneBootstrapOptions{write: false}, 100, logger)
			if err != nil {
				t.Fatalf("writeInitialBootstrapConfig err=%v, want nil", err)
			}
			logged := buf.String()
			if tc.wantWarn {
				if !strings.Contains(logged, `"level":"WARN"`) ||
					!strings.Contains(logged, "--bootstrap-write") ||
					!strings.Contains(logged, "CHEF_BOOTSTRAP_WRITE=true") {
					t.Fatalf("expected WARN log with bootstrap guidance, got: %s", logged)
				}
			} else if logged != "" {
				t.Fatalf("expected no warning log, got: %s", logged)
			}
		})
	}
}

func TestEnvExampleHasNoDuplicateKeysAndDocumentsBootstrap(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", ".env.example"))
	if err != nil {
		t.Fatal(err)
	}
	seen := make(map[string]string)
	scanner := bufio.NewScanner(bytes.NewReader(raw))
	lineNo := 0
	for scanner.Scan() {
		lineNo++
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, val, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		key = strings.TrimSpace(key)
		if _, dup := seen[key]; dup {
			t.Errorf(".env.example line %d redeclares key %s", lineNo, key)
		}
		seen[key] = strings.TrimSpace(val)
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	if _, exists := seen["CHEF_REDIS_CLUSTER_ENABLED"]; exists {
		t.Error(".env.example must not declare unused CHEF_REDIS_CLUSTER_ENABLED")
	}
	for _, key := range []string{"CHEF_REDIS_CLUSTER_ADDRS", "CHEF_REDIS_CLUSTER_ADDR_MAP"} {
		if _, exists := seen[key]; !exists {
			t.Errorf(".env.example missing %s", key)
		}
	}
	if got := seen["CHEF_BOOTSTRAP_WRITE"]; got != "false" {
		t.Errorf("CHEF_BOOTSTRAP_WRITE=%q, want \"false\"", got)
	}
	if got := seen["CHEF_BOOTSTRAP_CONFIG_DIR"]; got != "configs/bootstrap" {
		t.Errorf("CHEF_BOOTSTRAP_CONFIG_DIR=%q, want \"configs/bootstrap\"", got)
	}
}

func TestServeHealthControlBootstrapReadinessTransitions(t *testing.T) {
	store := &fakeBootstrapInitialStore{}
	bootstrapCheck := func(ctx context.Context) error {
		return bootstrapvalkey.CheckInitialConfigSeeded(ctx, store)
	}

	t.Run("omitted when controlService is nil", func(t *testing.T) {
		health, err := newServeHealth(serverConfig{
			planes:   []string{"control"},
			contract: validTestContract(),
			handlers: planeHandlers{controlBootstrapCheck: bootstrapCheck},
		})
		if err != nil {
			t.Fatal(err)
		}
		rec := httptest.NewRecorder()
		health.Ready(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("status=%d body=%s, want 200", rec.Code, rec.Body.String())
		}
		if strings.Contains(rec.Body.String(), "control_bootstrap") {
			t.Fatalf("unexpected control_bootstrap check when controlService is nil: %s", rec.Body.String())
		}
	})

	t.Run("503 unseeded transitions to 200 once PlatformPolicy or ConfigRevision exists", func(t *testing.T) {
		health, err := newServeHealth(serverConfig{
			planes:   []string{"control"},
			contract: validTestContract(),
			handlers: planeHandlers{
				controlService:        &controlsvc.Service{},
				controlBootstrapCheck: bootstrapCheck,
			},
		})
		if err != nil {
			t.Fatal(err)
		}

		checkReady := func() (int, map[string]any) {
			rec := httptest.NewRecorder()
			health.Ready(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
			return rec.Code, decodeBody(t, rec.Result())
		}

		code, body := checkReady()
		checks, _ := body["checks"].(map[string]any)
		detail, _ := checks["control_bootstrap"].(string)
		if code != http.StatusServiceUnavailable || !strings.Contains(detail, "--bootstrap-write") || !strings.Contains(detail, "CHEF_BOOTSTRAP_WRITE=true") {
			t.Fatalf("unseeded /readyz = %d %v, want 503 with actionable control_bootstrap detail", code, body)
		}

		store.policies = []json.RawMessage{json.RawMessage(`{"id":"pol_1"}`)}
		code, body = checkReady()
		checks, _ = body["checks"].(map[string]any)
		if code != http.StatusOK || checks["control_bootstrap"] != "ok" {
			t.Fatalf("policy-seeded /readyz = %d %v, want 200 ok", code, body)
		}

		store.policies = nil
		store.rev = 1
		code, body = checkReady()
		checks, _ = body["checks"].(map[string]any)
		if code != http.StatusOK || checks["control_bootstrap"] != "ok" {
			t.Fatalf("revision-seeded /readyz = %d %v, want 200 ok", code, body)
		}
	})
}
