package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/mcpadapter"
	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/retention"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
	"github.com/GroepOnline/Smart-load-orchestra/internal/workerlease"
)

type splitWakeBridgeCmdable struct {
	redis.Cmdable
	zaddKey    string
	zaddMember string
	pubCh      chan string
}

func (c *splitWakeBridgeCmdable) ZAdd(_ context.Context, key string, members ...redis.Z) *redis.IntCmd {
	cmd := redis.NewIntCmd(context.Background())
	c.zaddKey = key
	if len(members) > 0 {
		c.zaddMember, _ = members[0].Member.(string)
	}
	cmd.SetVal(1)
	return cmd
}

func (c *splitWakeBridgeCmdable) Publish(_ context.Context, channel string, message any) *redis.IntCmd {
	cmd := redis.NewIntCmd(context.Background())
	if channel == redisstore.PoolBacklogWakeChannel() {
		if s, ok := message.(string); ok {
			c.pubCh <- s
		}
	}
	cmd.SetVal(1)
	return cmd
}

type splitWakeBridgePin struct {
	redisstore.SlotClientProvider
	cmd redis.Cmdable
}

func (p splitWakeBridgePin) Cmdable(_ context.Context, _ string) (redis.Cmdable, error) {
	return p.cmd, nil
}

func (p splitWakeBridgePin) Do(_ context.Context, _ string, _ redisstore.Pin, _ func(context.Context, redis.Cmdable) error) error {
	return nil
}

func TestSplitPlaneNodeWakeEmitsKeyAndPubSubNotification(t *testing.T) {
	pubCh := make(chan string, 2)
	cmd := &splitWakeBridgeCmdable{pubCh: pubCh}
	wakeFn := redisstore.NewPoolCapacityWakeFunc(splitWakeBridgePin{cmd: cmd}, systemClock{}, nil)

	wakeFn(context.Background(), "pool-split-1")

	if cmd.zaddKey != redisstore.PoolBacklogWakePoolsKey() || cmd.zaddMember != "pool-split-1" {
		t.Fatalf("unexpected zadd: key=%q member=%q", cmd.zaddKey, cmd.zaddMember)
	}
	select {
	case got := <-pubCh:
		if got != "pool-split-1" {
			t.Fatalf("published pool = %q, want pool-split-1", got)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for Valkey wake channel publish")
	}
}

func TestSplitPlaneRetentionGatedToControlPlaneOnly(t *testing.T) {
	cfg, err := loadControlPlaneFile(filepath.Join("..", "..", "configs", "control-plane.json"))
	if err != nil {
		t.Fatalf("loadControlPlaneFile: %v", err)
	}
	pin := splitWakeBridgePin{cmd: &splitWakeBridgeCmdable{}}

	nodeHandlers := planeHandlers{retentionMetrics: observability.NewRetentionMetrics()}
	if err := initSharedPlaneStores(&nodeHandlers, cfg, pin, false); err != nil {
		t.Fatalf("initSharedPlaneStores(controlMounted=false): %v", err)
	}
	if nodeHandlers.retentionSweeper != nil {
		t.Fatal("expected retentionSweeper to be nil when control plane is not mounted")
	}

	ctrlHandlers := planeHandlers{retentionMetrics: observability.NewRetentionMetrics()}
	if err := initSharedPlaneStores(&ctrlHandlers, cfg, pin, true); err != nil {
		t.Fatalf("initSharedPlaneStores(controlMounted=true): %v", err)
	}
	if ctrlHandlers.retentionSweeper == nil {
		t.Fatal("expected retentionSweeper to be initialized when control plane is mounted")
	}

	// Defense in depth: even if retentionSweeper is populated on a node/telemetry-only
	// planeHandlers, startServeMaintenanceWorkers must never acquire worker:control:retention.
	var retentionLeaseAttempts atomic.Int64
	leaseSpy := &retentionLeaseSpyStore{attempts: &retentionLeaseAttempts}
	reaper := &fakeRetentionReaper{}
	nonControl := planeHandlers{
		node:                       http.NewServeMux(),
		controlMaintenanceHandlers: controlMaintenanceHandlers{workerLeaseStore: leaseSpy},
		retentionSweeper: retention.NewSweeper(
			reaper,
			nil,
			redisstore.Pin{},
			retention.WorkerConfig{Interval: 10 * time.Millisecond, BatchSize: 10},
			observability.NewRetentionMetrics(),
			systemClock{},
		),
	}
	ctx, cancel := context.WithCancel(context.Background())
	workers := startServeMaintenanceWorkers(ctx, nil, nil, nonControl)
	time.Sleep(40 * time.Millisecond)
	cancel()
	drain, drainCancel := context.WithTimeout(context.Background(), time.Second)
	defer drainCancel()
	if err := workers.Shutdown(drain); err != nil {
		t.Fatalf("workers.Shutdown: %v", err)
	}
	if retentionLeaseAttempts.Load() != 0 || reaper.eventPasses.Load() != 0 {
		t.Fatalf("non-control plane attempted retention lease (%d) or sweep (%d)", retentionLeaseAttempts.Load(), reaper.eventPasses.Load())
	}
}

type retentionLeaseSpyStore struct {
	workerlease.LeaseStore
	attempts *atomic.Int64
}

func (s *retentionLeaseSpyStore) AcquireNext(_ context.Context, key, _ string, _ time.Time) (int64, error) {
	if key == workerlease.KeyControlRetention {
		s.attempts.Add(1)
	}
	return 1, nil
}

func (s *retentionLeaseSpyStore) Renew(_ context.Context, key, _ string, _ int64, _ time.Time) error {
	if key == workerlease.KeyControlRetention {
		s.attempts.Add(1)
	}
	return nil
}

func (s *retentionLeaseSpyStore) Release(_ context.Context, _, _ string, _ int64) error {
	return nil
}

func TestSplitPlaneControlMCPForwardsTelemetryOverHTTP(t *testing.T) {
	cfgPath := filepath.Join("..", "..", "configs", "control-plane.json")
	cfg, err := loadControlPlaneFile(cfgPath)
	if err != nil {
		t.Fatalf("loadControlPlaneFile: %v", err)
	}

	remoteTelemetry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer svc-telemetry-tok" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if r.Header.Get("DPoP") != "" {
			http.Error(w, "unexpected client dpop", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"active_pools":3}`))
	}))
	defer remoteTelemetry.Close()

	t.Setenv("CHEF_TELEMETRY_PLANE_URL", remoteTelemetry.URL)
	t.Setenv("CHEF_TELEMETRY_PLANE_TOKEN", "svc-telemetry-tok")

	handlers := planeHandlers{
		control:       http.NewServeMux(),
		controlScoped: http.NewServeMux(),
		controlMCPAuth: auth.AuthenticatorFunc(func(_ context.Context, _ *http.Request, token string) (*auth.Principal, error) {
			if token != "op-tok" {
				return nil, auth.ErrToken
			}
			return &auth.Principal{Subject: "op-1", Scopes: []string{"control:read"}, Method: auth.MethodLocalJWT}, nil
		}),
		controlScopes:   cfg.Scopes,
		controlAudience: cfg.Auth.Audience,
	}
	fwd, err := mcpadapter.NewRemoteTelemetryRequestFuncFromEnv(mcpadapter.RemoteTelemetryEnvConfig{
		EndpointURL: cfg.TelemetryPlaneURL,
		TimeoutMS:   cfg.TelemetryPlaneTimeoutMS,
		Component:   "server",
		Version:     version,
	})
	if err != nil {
		t.Fatalf("NewRemoteTelemetryRequestFuncFromEnv: %v", err)
	}
	handlers.telemetryMCPForwarder = fwd
	if err := attachControlMCPHandler(&handlers); err != nil {
		t.Fatalf("attachControlMCPHandler: %v", err)
	}

	req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"get_telemetry_overview"}}`))
	req.Header.Set("Authorization", "Bearer op-tok")
	rec := httptest.NewRecorder()
	handlers.mcp.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /mcp status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"active_pools":3`) && !strings.Contains(rec.Body.String(), `\"active_pools\":3`) {
		t.Fatalf("expected forwarded telemetry overview payload, got %s", rec.Body.String())
	}

	// Fail closed when CHEF_TELEMETRY_PLANE_URL is set without any service token.
	t.Setenv("CHEF_TELEMETRY_PLANE_TOKEN", "")
	t.Setenv("CHEF_AUTH_TOKEN", "")
	t.Setenv("CHEF_AUTH_TOKEN_URL", "")
	if _, err := mcpadapter.NewRemoteTelemetryRequestFuncFromEnv(mcpadapter.RemoteTelemetryEnvConfig{
		EndpointURL: cfg.TelemetryPlaneURL,
		TimeoutMS:   cfg.TelemetryPlaneTimeoutMS,
		Component:   "server",
		Version:     version,
	}); err == nil {
		t.Fatal("expected NewRemoteTelemetryRequestFuncFromEnv to fail closed without service token")
	}

	// When CHEF_TELEMETRY_PLANE_URL is unset, /mcp returns telemetry_unavailable.
	t.Setenv("CHEF_TELEMETRY_PLANE_URL", "")
	unconfigured := planeHandlers{
		control:         http.NewServeMux(),
		controlScoped:   http.NewServeMux(),
		controlMCPAuth:  handlers.controlMCPAuth,
		controlScopes:   cfg.Scopes,
		controlAudience: cfg.Auth.Audience,
	}
	fwd2, err := mcpadapter.NewRemoteTelemetryRequestFuncFromEnv(mcpadapter.RemoteTelemetryEnvConfig{
		EndpointURL: cfg.TelemetryPlaneURL,
		TimeoutMS:   cfg.TelemetryPlaneTimeoutMS,
		Component:   "server",
		Version:     version,
	})
	if err != nil || fwd2 != nil {
		t.Fatalf("NewRemoteTelemetryRequestFuncFromEnv(unset) = (%v, %v), want (nil, nil)", fwd2, err)
	}
	if err := attachControlMCPHandler(&unconfigured); err != nil {
		t.Fatalf("attachControlMCPHandler(unset): %v", err)
	}
	rec2 := httptest.NewRecorder()
	unconfigured.mcp.ServeHTTP(rec2, httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"get_telemetry_overview"}}`)))
	// Authenticated request returns telemetry_unavailable.
	req2 := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"get_telemetry_overview"}}`))
	req2.Header.Set("Authorization", "Bearer op-tok")
	rec2 = httptest.NewRecorder()
	unconfigured.mcp.ServeHTTP(rec2, req2)
	var out map[string]any
	if err := json.Unmarshal(rec2.Body.Bytes(), &out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	sc := out["result"].(map[string]any)["structuredContent"].(map[string]any)
	if sc["code"] != "telemetry_unavailable" {
		t.Fatalf("code = %v, want telemetry_unavailable", sc["code"])
	}
}

type spyIngestOutbox struct {
	events []domain.Event
}

func (s *spyIngestOutbox) Append(_ context.Context, ev domain.Event) error {
	s.events = append(s.events, ev)
	return nil
}

func (s *spyIngestOutbox) Pending(_ context.Context, _ int64, _ string, _ int) ([]domain.Event, error) {
	return s.events, nil
}

func (s *spyIngestOutbox) Ack(_ context.Context, _ []string) error {
	return nil
}

func TestBuildSpoorEventIngestDecoupledFromControlSvc(t *testing.T) {
	cfg, err := loadControlPlaneFile(filepath.Join("..", "..", "configs", "control-plane.json"))
	if err != nil {
		t.Fatalf("loadControlPlaneFile: %v", err)
	}
	spoorTestSecret := "whsec_" + base64.StdEncoding.EncodeToString([]byte("test-spoor-secret"))
	t.Setenv("CHEF_SPOOR_INGEST_SECRET", spoorTestSecret)
	t.Setenv("CHEF_SPOOR_INGEST_TENANT_ID", "tenant-spoor")

	outbox := &spyIngestOutbox{}
	h, err := buildSpoorEventIngest(cfg, outbox, nil)
	if err != nil {
		t.Fatalf("buildSpoorEventIngest: %v", err)
	}
	if h == nil {
		t.Fatal("expected non-nil ingest handler")
	}
	signer, err := webhook.NewSigner([]string{spoorTestSecret})
	if err != nil {
		t.Fatalf("NewSigner: %v", err)
	}
	body := []byte(`{"schema_version":"1","source":"spoor","type":"alert.fired","subject":"edge-1"}`)
	req := httptest.NewRequest(http.MethodPost, "/v1/telemetry/events/ingest", strings.NewReader(string(body)))
	req.Header.Set("Content-Type", "application/json")
	ts := time.Now().UTC()
	sig, err := signer.Sign("msg_split_1", ts, body)
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}
	req.Header.Set("webhook-id", "msg_split_1")
	req.Header.Set("webhook-timestamp", strconv.FormatInt(ts.Unix(), 10))
	req.Header.Set("webhook-signature", sig)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d body=%s, want 202", rec.Code, rec.Body.String())
	}
	if len(outbox.events) != 1 {
		t.Fatalf("expected 1 outbox event, got %d", len(outbox.events))
	}
	meta, ok := webhook.ParseOutboxTriggerMetadata(outbox.events[0].Data)
	if !ok || meta.AuthorizedTenantID != "tenant-spoor" {
		t.Fatalf("expected authorized tenant-spoor metadata, got ok=%v meta=%+v", ok, meta)
	}
}
