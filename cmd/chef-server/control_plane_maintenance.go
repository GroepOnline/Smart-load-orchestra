package main

import (
	"context"
	"log/slog"
	"time"
)

func startMutationJournalMaintenance(ctx context.Context, logger *slog.Logger, handlers planeHandlers) {
	svc := handlers.controlService
	if svc == nil {
		return
	}
	interval := handlers.controlMaintenanceInterval
	batch := handlers.controlMaintenanceBatchSize
	if interval < time.Millisecond || batch < 1 {
		logger.Error("mutation journal maintenance disabled by invalid runtime config", "interval", interval, "batch_size", batch)
		return
	}
	runOnce := func() {
		if handlers.controlMigration != nil {
			if err := handlers.controlMigration.incompleteErr(); err != nil {
				logger.Warn("control maintenance deferred until legacy workflow concurrency migration completes", "error", err)
				return
			}
		}
		if _, err := svc.PublishMutationJournals(ctx, batch); err != nil {
			logger.Warn("mutation journal publish pass failed", "error", err)
		}
		if _, err := svc.ReapMutationJournals(ctx, batch); err != nil {
			logger.Warn("mutation journal reap pass failed", "error", err)
		}
		if _, err := svc.ReconcileWorkflowConcurrency(ctx, batch); err != nil {
			logger.Warn("workflow concurrency reconciliation pass failed", "error", err)
		}
	}
	go func() {
		runOnce()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				runOnce()
			}
		}
	}()
}

func startNodeReaperMaintenance(ctx context.Context, logger *slog.Logger, handlers planeHandlers) {
	svc := handlers.nodeService
	if svc == nil {
		return
	}
	interval := handlers.nodeReaperInterval
	batch := handlers.nodeReaperBatchSize
	if interval < time.Millisecond || batch < 1 {
		logger.Error("node reaper disabled by invalid runtime config", "interval", interval, "batch_size", batch)
		return
	}
	runOnce := func() {
		if handlers.controlMigration != nil {
			if err := handlers.controlMigration.incompleteErr(); err != nil {
				logger.Warn("node maintenance deferred until legacy workflow concurrency migration completes", "error", err)
				return
			}
		}
		if _, err := svc.ReapExpiredLeases(ctx); err != nil {
			logger.Warn("node lease reaper pass failed", "error", err)
		}
		if _, err := svc.ReconcileBudgetActions(ctx, interval); err != nil {
			logger.Warn("node budget action pass failed", "error", err)
		}
	}
	go func() {
		runOnce()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				runOnce()
			}
		}
	}()
}
