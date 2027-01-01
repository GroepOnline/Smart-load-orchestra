package serverapp

import (
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/workerlease"
)

func TestControlPlaneScheduleConfigValidationAndDefaults(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "configs", "control-plane.json"))
	if err != nil {
		t.Fatalf("read control-plane.json: %v", err)
	}
	cfg, err := loadControlPlaneFile(filepath.Join("..", "..", "configs", "control-plane.json"))
	if err != nil {
		t.Fatalf("loadControlPlaneFile: %v", err)
	}
	if cfg.ScheduleTickIntervalMS == nil || *cfg.ScheduleTickIntervalMS != 5000 {
		t.Fatalf("schedule_tick_interval_ms = %v; want 5000", cfg.ScheduleTickIntervalMS)
	}
	if cfg.ScheduleTickBatchSize == nil || *cfg.ScheduleTickBatchSize != 50 {
		t.Fatalf("schedule_tick_batch_size = %v; want 50", cfg.ScheduleTickBatchSize)
	}
	if cfg.ScheduleLeaseTTLMS == nil || *cfg.ScheduleLeaseTTLMS != 15000 {
		t.Fatalf("schedule_lease_ttl_ms = %v; want 15000", cfg.ScheduleLeaseTTLMS)
	}
	if cfg.ScheduleBackfillMaxFires == nil || *cfg.ScheduleBackfillMaxFires != 100 {
		t.Fatalf("schedule_backfill_max_fires = %v; want 100", cfg.ScheduleBackfillMaxFires)
	}

	// Verify zero/negative schedule config is rejected.
	bad := strings.Replace(string(raw), `"schedule_tick_interval_ms": 5000`, `"schedule_tick_interval_ms": 0`, 1)
	badPath := filepath.Join(t.TempDir(), "bad.json")
	if err := os.WriteFile(badPath, []byte(bad), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadControlPlaneFile(badPath); err == nil {
		t.Fatal("expected error for zero schedule_tick_interval_ms")
	}

	// Verify omitting optional schedule keys falls back to defaults.
	omitted := string(raw)
	for _, line := range []string{
		"  \"schedule_tick_interval_ms\": 5000,\n",
		"  \"schedule_tick_batch_size\": 50,\n",
		"  \"schedule_lease_ttl_ms\": 15000,\n",
		"  \"schedule_backfill_max_fires\": 100,\n",
	} {
		omitted = strings.ReplaceAll(omitted, line, "")
	}
	omittedPath := filepath.Join(t.TempDir(), "omitted.json")
	if err := os.WriteFile(omittedPath, []byte(omitted), 0o600); err != nil {
		t.Fatal(err)
	}
	defCfg, err := loadControlPlaneFile(omittedPath)
	if err != nil {
		t.Fatalf("loadControlPlaneFile omitted: %v", err)
	}
	if defCfg.ScheduleTickIntervalMS == nil || *defCfg.ScheduleTickIntervalMS != defaultScheduleTickMS {
		t.Fatalf("default schedule_tick_interval_ms = %v", defCfg.ScheduleTickIntervalMS)
	}

	// Verify schedule_lease_ttl_ms < schedule_tick_interval_ms is rejected.
	shortLease := strings.Replace(string(raw), `"schedule_lease_ttl_ms": 15000`, `"schedule_lease_ttl_ms": 1000`, 1)
	shortLeasePath := filepath.Join(t.TempDir(), "short-lease.json")
	if err := os.WriteFile(shortLeasePath, []byte(shortLease), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadControlPlaneFile(shortLeasePath); err == nil {
		t.Fatal("expected error when schedule_lease_ttl_ms < schedule_tick_interval_ms")
	}

	// Also reject when schedule_tick_interval_ms exceeds the default lease TTL while lease TTL is omitted.
	longTick := strings.Replace(string(raw), `"schedule_tick_interval_ms": 5000`, `"schedule_tick_interval_ms": 20000`, 1)
	longTick = strings.ReplaceAll(longTick, "  \"schedule_lease_ttl_ms\": 15000,\n", "")
	longTickPath := filepath.Join(t.TempDir(), "long-tick.json")
	if err := os.WriteFile(longTickPath, []byte(longTick), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadControlPlaneFile(longTickPath); err == nil {
		t.Fatal("expected error when schedule_tick_interval_ms exceeds default schedule_lease_ttl_ms")
	}
}

func TestStartScheduleTickerMaintenanceGuards(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	workers := newBackgroundWorkerGroup(context.Background())
	// Nil service is a no-op.
	startScheduleTickerMaintenance(workers, logger, planeHandlers{})
	if err := workers.Shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	if id := workerlease.NewHolderID("chef-server"); !strings.HasPrefix(id, "chef-server:") {
		t.Fatalf("unexpected holder id %q", id)
	}
	// Invalid runtime config does not panic or spawn a worker.
	workers2 := newBackgroundWorkerGroup(context.Background())
	startScheduleTickerMaintenance(workers2, logger, planeHandlers{
		schedule: scheduleWorkerConfig{
			tickInterval: 0,
			tickBatch:    0,
			leaseWindow:  time.Second,
		},
	})
	if err := workers2.Shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown2: %v", err)
	}
}
