package serverapp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redistest"
	"github.com/GroepOnline/Smart-load-orchestra/internal/replayschema"
)

type lockedLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func newFullTestValkeyPin(t *testing.T) redisstore.SlotClientProvider {
	t.Helper()
	specs := make([]redistest.ScriptSpec, 0, len(redisstore.Scripts)+len(redisstore.ControlScripts))
	for _, s := range redisstore.Scripts {
		specs = append(specs, redistest.ScriptSpec{Name: s.Name, SHA: s.SHA})
	}
	for _, s := range redisstore.ControlScripts {
		specs = append(specs, redistest.ScriptSpec{Name: s.Name, SHA: s.SHA})
	}
	srv := redistest.NewServer(t, specs...)
	client := redis.NewClient(&redis.Options{Addr: srv.Addr, Protocol: 2})
	t.Cleanup(func() { _ = client.Close() })
	return redisstore.NewStandalonePin(client)
}

func writeAutoresearchControlConfig(t *testing.T, mutate func(doc map[string]any)) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "configs", "control-plane.json"))
	if err != nil {
		t.Fatalf("read control-plane.json: %v", err)
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("unmarshal control-plane.json: %v", err)
	}
	if mutate != nil {
		mutate(doc)
	}
	encoded, err := json.Marshal(doc)
	if err != nil {
		t.Fatalf("marshal mutated control-plane.json: %v", err)
	}
	path := filepath.Join(t.TempDir(), "control-plane.json")
	if err := os.WriteFile(path, encoded, 0o600); err != nil {
		t.Fatalf("write temp control-plane.json: %v", err)
	}
	return path
}

func sampleProductionAutoresearchReplayJSONL(t *testing.T) (string, int) {
	t.Helper()
	recs := []replayschema.ReplayRecord{
		{
			SchemaVersion: replayschema.ReplaySchemaVersion,
			Kind:          replayschema.ReplayKindSnapshot,
			Sequence:      1,
			TimestampMs:   1_000,
			Snapshot: &replayschema.ReplaySnapshot{
				Pools: []replayschema.ReplayPool{{ID: "pool_prod", Tiers: []ilb.PoolTier{{Tier: 1, Placement: ilb.PlacementSpread}}}},
				Systems: []replayschema.ReplaySystem{
					{
						ID: "sys_fast", PoolID: "pool_prod", Tier: 1, Status: ilb.StatusOnline,
						Resources: ilb.Resources{CPUMillis: 8000, MemoryBytes: 16 << 30}, MaxConcurrency: 8,
						SupportedIsolation: []string{"container"}, HandoffModes: []string{ilb.HandoffJITEphemeral},
						PSI: ilb.PSI{CPUAvg10: 30_000_000, MemoryAvg10: 20_000_000, IOAvg10: 10_000_000, AsOfMs: 1_000},
					},
					{
						ID: "sys_slow", PoolID: "pool_prod", Tier: 1, Status: ilb.StatusOnline,
						Resources: ilb.Resources{CPUMillis: 8000, MemoryBytes: 16 << 30}, MaxConcurrency: 8,
						SupportedIsolation: []string{"container"}, HandoffModes: []string{ilb.HandoffJITEphemeral},
						PSI: ilb.PSI{CPUAvg10: 15_000_000, MemoryAvg10: 15_000_000, IOAvg10: 10_000_000, AsOfMs: 1_000},
					},
				},
			},
		},
		{
			SchemaVersion: replayschema.ReplaySchemaVersion, Kind: replayschema.ReplayKindOutcome, Sequence: 2, TimestampMs: 1_050,
			Outcome: &replayschema.ReplayOutcome{SystemID: "sys_fast", LatencyMs: 35, Cost: 900, Failed: false},
		},
		{
			SchemaVersion: replayschema.ReplaySchemaVersion, Kind: replayschema.ReplayKindOutcome, Sequence: 3, TimestampMs: 1_060,
			Outcome: &replayschema.ReplayOutcome{SystemID: "sys_slow", LatencyMs: 900, Cost: 100, Failed: true},
		},
	}
	seq := int64(4)
	for i := range 6 {
		ts := int64(1_200 + i*200)
		jobID := "job_prod_" + string(rune('a'+i))
		recs = append(recs,
			replayschema.ReplayRecord{
				SchemaVersion: replayschema.ReplaySchemaVersion, Kind: replayschema.ReplayKindJobArrival, Sequence: seq, TimestampMs: ts,
				JobArrival: &replayschema.ReplayJobArrival{
					Job: ilb.JobInput{
						ID: jobID, PoolID: "pool_prod", SourceClass: "webhook", HandoffMode: ilb.HandoffJITEphemeral,
						RequiredIsolation: "container", Resources: ilb.Resources{CPUMillis: 1000, MemoryBytes: 1 << 30}, EstimatedUnits: 100,
					},
					Rule: ilb.RuleInput{AllowedIsolation: []string{"container"}},
				},
			},
			replayschema.ReplayRecord{
				SchemaVersion: replayschema.ReplaySchemaVersion, Kind: replayschema.ReplayKindOutcome, Sequence: seq + 1, TimestampMs: ts + 50,
				Outcome: &replayschema.ReplayOutcome{JobID: jobID, SystemID: "sys_slow", LatencyMs: 900, Cost: 100, Failed: true},
			},
		)
		seq += 2
	}
	var b strings.Builder
	for _, rec := range recs {
		raw, err := json.Marshal(rec)
		if err != nil {
			t.Fatal(err)
		}
		b.Write(raw)
		b.WriteByte('\n')
	}
	return b.String(), len(recs)
}

func TestProductionCompositionRootWiresILBAutoresearchConfigAndRealOptimizer(t *testing.T) {
	jwksSrv, _ := controlTestJWKS(t)
	t.Setenv("CHEF_BOOTSTRAP_OIDC_ISSUER", "https://auth.chefgroep.online")
	t.Setenv("CHEF_BOOTSTRAP_OIDC_JWKS_URL", jwksSrv.URL)
	t.Setenv("CHEF_AUTH_INTROSPECT_URL", "")
	t.Setenv("CHEF_AUTH_LIFECYCLE_WEBHOOK_SECRET", "")
	t.Setenv("CHEF_AUTH_LIFECYCLE_WEBHOOK_SECRETS_FILE", "")

	// Invalid ilb_autoresearch configuration must fail config loading visibly.
	badCfgPath := writeAutoresearchControlConfig(t, func(doc map[string]any) {
		doc["ilb_autoresearch"] = map[string]any{
			"enabled":       true,
			"replay_weight": 1.5,
		}
	})
	if _, err := loadControlPlaneFile(badCfgPath); err == nil {
		t.Fatal("expected loadControlPlaneFile to reject invalid ilb_autoresearch.replay_weight")
	}

	// Start with a suboptimal active policy (heavy cost weight, low latency/health weight)
	// and enable ilb_autoresearch via the real control-plane JSON config.
	cfgPath := writeAutoresearchControlConfig(t, func(doc map[string]any) {
		ilbDoc := doc["ilb"].(map[string]any)
		ilbDoc["weights"] = map[string]any{
			"fit": 0.5, "load": 0.5, "pressure": 1.2, "latency": 0.5, "health": 0.5, "cost": 1.2,
		}
		doc["ilb_autoresearch"] = map[string]any{
			"enabled":                  true,
			"interval_ms":              60000,
			"replay_window_ms":         3600000,
			"max_replay_events":        500,
			"max_replay_bytes":         1048576,
			"max_iterations":           12,
			"time_budget_ms":           10000,
			"replay_weight":            0.5,
			"min_observations":         50,
			"min_observation_window_s": 120,
			"seed":                     42,
		}
	})

	var logBuf lockedLogBuffer
	logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelWarn}))
	schemaDir := filepath.Join("..", "..", "schemas")
	pin := newFullTestValkeyPin(t)

	// Construct the actual production composition root (control plane) with bootstrap seeding.
	handlers, err := buildPlaneHandlersWithBootstrap(context.Background(), []string{domain.Control}, cfgPath, schemaDir, pin, logger, controlPlaneBootstrapOptions{
		write:    true,
		dir:      filepath.Join("..", "..", "configs", "bootstrap"),
		contract: validTestContract(),
	})
	if err != nil {
		t.Fatalf("buildPlaneHandlersWithBootstrap: %v", err)
	}
	t.Cleanup(handlers.Close)

	svc := handlers.controlService
	if svc == nil {
		t.Fatal("expected non-nil controlService from production composition root")
	}
	if !svc.ILBAutoresearchEnabled() {
		t.Fatal("expected ILBAutoresearchEnabled() == true from control-plane config")
	}
	if got := svc.ILBAutoresearchInterval(); got != time.Minute {
		t.Fatalf("ILBAutoresearchInterval() = %v; want 1m", got)
	}

	// Missing replay exporter when explicitly enabled must fail visibly (not silently skip).
	if _, err := svc.RunILBAutoresearchPass(context.Background(), nil); !errors.Is(err, controlsvc.ErrILBReplayExporterNotConfigured) {
		t.Fatalf("RunILBAutoresearchPass(nil exporter) err = %v; want ErrILBReplayExporterNotConfigured", err)
	}

	// Seed the initial active policy status, then run one bounded shadow-only pass
	// through the real production optimizer wired by buildControlPlaneService.
	before, _, err := svc.GetILBPolicyStatus(context.Background())
	if err != nil {
		t.Fatalf("GetILBPolicyStatus(before): %v", err)
	}
	payload, count := sampleProductionAutoresearchReplayJSONL(t)
	exporter := controlsvc.ILBReplayExporterFunc(func(_ context.Context, w io.Writer, _ controlsvc.ILBReplayExportParams) (int, error) {
		if _, err := io.WriteString(w, payload); err != nil {
			return 0, err
		}
		return count, nil
	})
	res, err := svc.RunILBAutoresearchPass(context.Background(), exporter)
	if err != nil {
		t.Fatalf("RunILBAutoresearchPass(real production optimizer): %v", err)
	}
	if res.IterationsRun != 12 || !res.Staged || res.ShadowDigest == "" || res.BestScore >= res.BaselineScore {
		t.Fatalf("expected bounded shadow-only improvement from real optimizer, got %+v", res)
	}

	after, _, err := svc.GetILBPolicyStatus(context.Background())
	if err != nil {
		t.Fatalf("GetILBPolicyStatus(after): %v", err)
	}
	if after.ActiveDigest != before.ActiveDigest {
		t.Fatalf("autoresearch auto-promoted active policy: got %q, want %q", after.ActiveDigest, before.ActiveDigest)
	}
	if !after.HasShadow || after.ShadowDigest != res.ShadowDigest {
		t.Fatalf("expected staged shadow %q, got status=%+v", res.ShadowDigest, after)
	}

	// Verify startILBAutoresearchWorker visibly logs the missing-exporter failure
	// rather than silently skipping when telemetryService is not co-located.
	workerCtx, cancelWorker := context.WithCancel(context.Background())
	workers := newBackgroundWorkerGroup(workerCtx)
	handlers.telemetryService = nil
	startILBAutoresearchWorker(workers, logger, handlers)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if strings.Contains(logBuf.String(), "ilb autoresearch pass failed") &&
			strings.Contains(logBuf.String(), controlsvc.ErrILBReplayExporterNotConfigured.Error()) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancelWorker()
	if err := workers.Shutdown(context.Background()); err != nil {
		t.Fatalf("workers.Shutdown: %v", err)
	}
	if !strings.Contains(logBuf.String(), "ilb autoresearch pass failed") ||
		!strings.Contains(logBuf.String(), controlsvc.ErrILBReplayExporterNotConfigured.Error()) {
		t.Fatalf("expected visible missing-exporter warning log, got %q", logBuf.String())
	}
}
