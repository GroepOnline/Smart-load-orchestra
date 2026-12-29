package main

import (
	"context"
	"log/slog"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/workerlease"
)

func scheduleWorkerHolderID() string {
	return workerlease.NewHolderID("chef-server")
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
		if logger != nil {
			logger.Error("schedule ticker disabled by invalid runtime config", "interval", interval, "batch_size", batch, "lease_window", leaseWindow)
		}
		return
	}
	runOnce := func(ctx context.Context) {
		if handlers.controlMigration != nil {
			if err := handlers.controlMigration.incompleteErr(); err != nil {
				if logger != nil {
					logger.Warn("schedule ticker deferred until legacy workflow concurrency migration completes", "error", err)
				}
				return
			}
		}
		if _, err := svc.RunScheduleTick(ctx, batch); err != nil && logger != nil {
			logger.Warn("schedule ticker pass failed", "error", err)
		}
	}
	runLeasedPeriodicWorker(
		workers,
		"schedule_ticker_maintenance",
		workerlease.KeyControlScheduler,
		interval,
		leaseWindow,
		handlers.workerLeaseStore,
		logger,
		runOnce,
	)
}
