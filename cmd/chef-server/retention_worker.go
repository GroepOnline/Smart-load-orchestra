package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"sync"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
	"github.com/GroepOnline/Smart-load-orchestra/internal/workerlease"
)

type retentionSweeper struct {
	entities *redisstore.EntityStore
	slots    redisstore.SlotClientProvider
	writePin redisstore.Pin
	cfg      retentionRuntimeConfig
	metrics  *observability.RetentionMetrics
	clock    domain.Clock
	logger   *slog.Logger

	mu          sync.Mutex
	traceCursor string
	dlqCursor   string
}

func newRetentionSweeper(
	entities *redisstore.EntityStore,
	slots redisstore.SlotClientProvider,
	writePin redisstore.Pin,
	cfg retentionRuntimeConfig,
	metrics *observability.RetentionMetrics,
	logger *slog.Logger,
) *retentionSweeper {
	return &retentionSweeper{
		entities: entities,
		slots:    slots,
		writePin: writePin,
		cfg:      cfg,
		metrics:  metrics,
		clock:    systemClock{},
		logger:   logger,
	}
}

func (s *retentionSweeper) runOnce(ctx context.Context) {
	if s == nil || s.entities == nil {
		return
	}
	start := time.Now()
	eventsPruned, evErr := s.reapEventsPass(ctx)
	tracesPruned, trErr := s.reapDecisionTracesPass(ctx)
	dlqEvicted, dlqErr := s.reapDLQPass(ctx)

	dur := time.Since(start)
	s.metrics.RecordSweeperPass(dur, evErr || trErr || dlqErr)
	if s.logger != nil && (eventsPruned > 0 || tracesPruned > 0 || dlqEvicted > 0) {
		s.logger.Info("valkey retention sweeper pass completed",
			"events_pruned", eventsPruned,
			"decision_traces_pruned", tracesPruned,
			"webhook_dlq_evicted", dlqEvicted,
			"duration_ms", dur.Milliseconds(),
		)
	}
}

func (s *retentionSweeper) reapEventsPass(ctx context.Context) (int64, bool) {
	pruned, err := s.entities.ReapEvents(ctx, s.cfg.EventMaxAge, s.cfg.EventMaxEntries, s.cfg.SweeperBatchSize)
	if err != nil {
		s.logWarnIfActive(ctx, "event retention reap pass failed", err)
		return 0, true
	}
	s.metrics.RecordEventsPruned(pruned)
	return pruned, false
}

func (s *retentionSweeper) reapDecisionTracesPass(ctx context.Context) (int64, bool) {
	s.mu.Lock()
	cursor := s.traceCursor
	s.mu.Unlock()

	pruned, nextCursor, err := s.entities.ReapDecisionTraces(
		ctx,
		cursor,
		s.cfg.DecisionTraceMaxAge,
		s.cfg.DecisionTraceMaxEntries,
		s.cfg.DecisionTraceMinRetention,
		s.cfg.SweeperBatchSize,
	)
	if err != nil {
		s.logWarnIfActive(ctx, "decision trace retention reap pass failed", err)
		return 0, true
	}
	s.metrics.RecordDecisionTracesPruned(pruned)
	s.mu.Lock()
	s.traceCursor = nextCursor
	s.mu.Unlock()
	return pruned, false
}

func (s *retentionSweeper) reapDLQPass(ctx context.Context) (int64, bool) {
	s.mu.Lock()
	cursor := s.dlqCursor
	s.mu.Unlock()

	evicted, nextCursor, err := s.reapIdleWebhookDLQs(ctx, cursor)
	if evicted > 0 {
		s.metrics.RecordWebhookDLQEvicted(evicted)
	}
	if err != nil {
		s.logWarnIfActive(ctx, "webhook dlq retention reap pass failed", err)
		return evicted, true
	}
	s.mu.Lock()
	s.dlqCursor = nextCursor
	s.mu.Unlock()
	return evicted, false
}

func (s *retentionSweeper) logWarnIfActive(ctx context.Context, msg string, err error) {
	if s.logger != nil && ctx.Err() == nil {
		s.logger.Warn(msg, "error", err)
	}
}

func (s *retentionSweeper) reapIdleWebhookDLQs(ctx context.Context, cursor string) (int64, string, error) {
	if s.slots == nil || !s.writePin.Required() {
		return 0, "", nil
	}
	raws, nextCursor, err := s.entities.Scan(ctx, domain.KindWebhookDestination, cursor, s.cfg.SweeperBatchSize)
	if err != nil {
		return 0, cursor, err
	}
	now := s.clock.Now().UTC()
	var totalEvicted int64
	var firstErr error
	for _, raw := range raws {
		if err := ctx.Err(); err != nil {
			return totalEvicted, cursor, err
		}
		var sub struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(raw, &sub); err != nil || sub.ID == "" {
			continue
		}
		evicted, err := webhook.ReapDeadLetterQueue(
			ctx,
			s.slots,
			s.writePin,
			sub.ID,
			s.cfg.WebhookDLQMaxEntries,
			s.cfg.WebhookDLQMaxAge,
			now,
			s.cfg.SweeperBatchSize,
		)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		totalEvicted += evicted
	}
	return totalEvicted, nextCursor, firstErr
}

func startRetentionMaintenance(workers *backgroundWorkerGroup, logger *slog.Logger, handlers planeHandlers) {
	if workers == nil || handlers.retentionEntityStore == nil {
		return
	}
	cfg := handlers.retentionConfig
	if cfg.SweeperInterval < time.Millisecond || cfg.SweeperBatchSize < 1 {
		if logger != nil {
			logger.Error("retention maintenance disabled by invalid runtime config",
				"interval", cfg.SweeperInterval,
				"batch_size", cfg.SweeperBatchSize,
			)
		}
		return
	}
	sweeper := newRetentionSweeper(
		handlers.retentionEntityStore,
		handlers.retentionSlots,
		handlers.retentionWritePin,
		cfg,
		handlers.retentionMetrics,
		logger,
	)
	runOnce := func(ctx context.Context) {
		if handlers.controlMigration != nil {
			if err := handlers.controlMigration.incompleteErr(); err != nil {
				if logger != nil {
					logger.Warn("retention maintenance deferred until legacy workflow concurrency migration completes", "error", err)
				}
				return
			}
		}
		sweeper.runOnce(ctx)
	}
	runLeasedPeriodicWorker(
		workers,
		"valkey_retention_maintenance",
		workerlease.KeyRetentionSweeper,
		cfg.SweeperInterval,
		handlers.workerLeaseWindow,
		handlers.workerLeaseStore,
		logger,
		runOnce,
	)
}
