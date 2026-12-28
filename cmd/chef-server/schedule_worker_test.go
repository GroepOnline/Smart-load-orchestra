package main

import (
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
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
}

func TestStartScheduleTickerMaintenanceGuards(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	workers := newBackgroundWorkerGroup(context.Background())
	// Nil service is a no-op.
	startScheduleTickerMaintenance(workers, logger, planeHandlers{})
	if err := workers.Shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	if id := scheduleWorkerHolderID(); !strings.HasPrefix(id, "chef-server:") {
		t.Fatalf("unexpected holder id %q", id)
	}
	// Invalid runtime config does not panic or spawn a worker.
	workers2 := newBackgroundWorkerGroup(context.Background())
	startScheduleTickerMaintenance(workers2, logger, planeHandlers{
		scheduleTickInterval:  0,
		scheduleTickBatchSize: 0,
		scheduleLeaseWindow:   time.Second,
	})
	if err := workers2.Shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown2: %v", err)
	}
}
