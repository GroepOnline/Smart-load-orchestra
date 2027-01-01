package serverapp

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/snapshot"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
	"github.com/GroepOnline/Smart-load-orchestra/internal/workerlease"
)

const snapshotPushProvider = "orchestra"

var errSnapshotCollectorUnavailable = snapshot.ErrCollectorUnavailable

func shouldWireSnapshotPush(planes []string, ownerPlane string) bool {
	if ownerPlane != "" {
		return slices.Contains(planes, ownerPlane)
	}
	return slices.Contains(planes, domain.Telemetry) || slices.Contains(planes, domain.Control)
}

func newSnapshotEmitterFromConfig(cfg snapshotPushConfig, allocs ...webhook.SequenceAllocator) (*webhook.SnapshotEmitter, error) {
	var seqAlloc webhook.SequenceAllocator
	if len(allocs) > 0 {
		seqAlloc = allocs[0]
	}
	return newSnapshotEmitterWithFence(cfg, seqAlloc, nil)
}

func newSnapshotEmitterWithFence(cfg snapshotPushConfig, seqAlloc webhook.SequenceAllocator, fenceValidator func(context.Context) error) (*webhook.SnapshotEmitter, error) {
	if !cfg.Enabled {
		return webhook.NewSnapshotEmitter(webhook.SnapshotEmitterConfig{Enabled: false})
	}
	tokenSource, err := webhook.BuildSnapshotPushTokenSource(cfg.OAuth, version, cfg.Timeout)
	if err != nil {
		return nil, err
	}
	return webhook.NewSnapshotEmitter(webhook.SnapshotEmitterConfig{
		Enabled:               true,
		Endpoint:              cfg.Endpoint,
		Provider:              snapshotPushProvider,
		ScopeKey:              cfg.ScopeKey,
		SecretFiles:           cfg.SecretFiles,
		Secrets:               cfg.Secrets,
		Headers:               cfg.Headers,
		HeaderFiles:           cfg.HeaderFiles,
		TokenSource:           tokenSource,
		FreshnessSeconds:      cfg.FreshnessSeconds,
		Timeout:               cfg.Timeout,
		MaxAttempts:           cfg.MaxAttempts,
		RetryPolicy:           cfg.RetryPolicy,
		Version:               version,
		AllowInsecureLoopback: cfg.AllowInsecureLoopback,
		SequenceAllocator:     seqAlloc,
		FenceValidator:        fenceValidator,
	})
}

func wireSnapshotPush(handlers *planeHandlers, planes []string, cfg snapshotPushConfig) error {
	if handlers == nil || handlers.snapshotEmitter != nil || !cfg.Enabled {
		return nil
	}
	if !shouldWireSnapshotPush(planes, cfg.OwnerPlane) {
		return nil
	}
	if handlers.snapshotCollector == nil {
		if handlers.snapshotEntityStore == nil {
			return errSnapshotCollectorUnavailable
		}
		if handlers.controlMaxPageLimit < 1 {
			return fmt.Errorf("snapshot collector requires positive control max_page_limit")
		}
	}
	fenceValidator := workerlease.NewFenceGuard(handlers.workerLeaseStore, handlers.workerLeaseMetrics, nil, "snapshot_push")
	emitter, err := newSnapshotEmitterWithFence(cfg, handlers.snapshotSeqAllocator, fenceValidator)
	if err != nil {
		return err
	}
	handlers.snapshotEmitter = emitter
	handlers.snapshotPushInterval = cfg.Interval
	if handlers.snapshotCollector == nil {
		maxItems := cfg.MaxItems
		if maxItems < 1 {
			maxItems = handlers.controlMaxPageLimit
		}
		var readiness func() error
		if handlers.controlMigration != nil {
			readiness = handlers.controlMigration.incompleteErr
		}
		collector := snapshot.NewCollector(snapshot.CollectorConfig{
			Entities:       handlers.snapshotEntityStore,
			Clock:          systemClock{},
			ReadinessCheck: readiness,
			MaxItems:       maxItems,
			PageLimit:      handlers.controlMaxPageLimit,
		})
		handlers.snapshotCollector = collector.Collect
	}
	return nil
}

func startSnapshotPushMaintenance(workers *backgroundWorkerGroup, logger *slog.Logger, handlers planeHandlers) {
	emitter := handlers.snapshotEmitter
	if workers == nil || emitter == nil || !emitter.Enabled() {
		return
	}
	interval := handlers.snapshotPushInterval
	collect := handlers.snapshotCollector
	if interval < time.Millisecond || collect == nil {
		if logger != nil {
			logger.Error("snapshot push worker disabled by invalid runtime config", "interval", interval, "collector_configured", collect != nil)
		}
		return
	}
	validateFence := workerlease.NewFenceGuard(handlers.workerLeaseStore, handlers.workerLeaseMetrics, logger, "snapshot_push")
	runOnce := func(ctx context.Context) {
		if !workerlease.CheckGuard(ctx, validateFence) {
			return
		}
		res, err := emitter.PushFromCollector(ctx, collect)
		if err != nil {
			if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
				return
			}
			if logger != nil {
				logger.Warn("snapshot push pass failed", "error", err, "status_code", res.StatusCode, "sequence_id", res.SequenceID, "attempts", res.Attempts)
			}
			return
		}
		if logger != nil && !res.Skipped {
			logger.Debug("snapshot push delivered", "status_code", res.StatusCode, "sequence_id", res.SequenceID, "message_id", res.MessageID, "attempts", res.Attempts)
		}
	}
	runLeasedPeriodicWorker(
		workers,
		"snapshot_push",
		workerlease.KeySnapshotPush,
		interval,
		handlers.workerLeaseWindow,
		handlers.workerLeaseStore,
		logger,
		runOnce,
		handlers.workerLeaseMetrics,
	)
}
