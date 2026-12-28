package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/control/scheduler"
)

func scheduleWorkerHolderID() string {
	host, err := os.Hostname()
	if err != nil || strings.TrimSpace(host) == "" {
		host = "chef-server"
	}
	var suffix [6]byte
	_, _ = rand.Read(suffix[:])
	return fmt.Sprintf("chef-server:%s:%d:%s", host, os.Getpid(), hex.EncodeToString(suffix[:]))
}

func startScheduleTickerMaintenance(workers *backgroundWorkerGroup, logger *slog.Logger, handlers planeHandlers) {
	svc := handlers.controlService
	if svc == nil || workers == nil {
		return
	}
	interval := handlers.scheduleTickInterval
	batch := handlers.scheduleTickBatchSize
	leaseWindow := handlers.scheduleLeaseWindow
	if interval < time.Millisecond || batch < 1 || leaseWindow < time.Millisecond {
		logger.Error("schedule ticker disabled by invalid runtime config", "interval", interval, "batch_size", batch, "lease_window", leaseWindow)
		return
	}
	worker, err := scheduler.NewWorker(svc, scheduler.Config{
		HolderID:    scheduleWorkerHolderID(),
		LeaseWindow: leaseWindow,
		BatchSize:   batch,
		Logger:      logger,
	})
	if err != nil {
		logger.Error("schedule ticker initialization failed", "error", err)
		return
	}
	runOnce := func(ctx context.Context) {
		if handlers.controlMigration != nil {
			if err := handlers.controlMigration.incompleteErr(); err != nil {
				logger.Warn("schedule ticker deferred until legacy workflow concurrency migration completes", "error", err)
				return
			}
		}
		if _, _, err := worker.Tick(ctx); err != nil {
			logger.Warn("schedule ticker pass failed", "error", err)
		}
	}
	workers.Go("schedule_ticker_maintenance", func(ctx context.Context) {
		defer func() {
			releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
			defer cancel()
			if err := worker.Release(releaseCtx); err != nil && logger != nil {
				logger.Warn("schedule ticker lease release failed", "error", err)
			}
		}()
		runPeriodicWorker(ctx, interval, runOnce)
	})
}
