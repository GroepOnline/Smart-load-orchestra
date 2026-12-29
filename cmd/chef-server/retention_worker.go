package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
	"github.com/GroepOnline/Smart-load-orchestra/internal/workerlease"
)

type retentionWorkerConfig struct {
	interval      time.Duration
	batchSize     int
	events        redisstore.EventRetentionConfig
	decisionTrace redisstore.DecisionTraceRetentionConfig
	webhookDLQ    webhook.DLQRetentionConfig
}

func validateControlPlaneRetention(cfg controlPlaneFile) error {
	r := cfg.Retention
	for _, field := range []struct {
		name  string
		value int64
		maxV  int64
	}{
		{"sweeper_interval_ms", r.SweeperIntervalMS, maxDurationMillis},
		{"event_max_age_ms", r.EventMaxAgeMS, maxDurationMillis},
		{"decision_trace_max_age_ms", r.DecisionTraceMaxAgeMS, maxDurationMillis},
		{"decision_trace_min_retention_ms", r.DecisionTraceMinRetentionMS, maxDurationMillis},
		{"webhook_dlq_max_age_ms", r.WebhookDLQMaxAgeMS, maxDurationMillis},
	} {
		if field.value < 1 || field.value > field.maxV {
			return fmt.Errorf("control plane config retention.%s must be between 1 and %d", field.name, field.maxV)
		}
	}
	if r.SweeperBatchSize < 1 {
		return fmt.Errorf("control plane config retention.sweeper_batch_size must be positive")
	}
	if r.EventMaxEntries < 1 {
		return fmt.Errorf("control plane config retention.event_max_entries must be positive")
	}
	if r.DecisionTraceMaxEntries < 1 {
		return fmt.Errorf("control plane config retention.decision_trace_max_entries must be positive")
	}
	if r.WebhookDLQMaxEntries < 1 {
		return fmt.Errorf("control plane config retention.webhook_dlq_max_entries must be positive")
	}
	if r.DecisionTraceMinRetentionMS > r.DecisionTraceMaxAgeMS {
		return fmt.Errorf(
			"control plane config retention.decision_trace_min_retention_ms (%d) must be <= retention.decision_trace_max_age_ms (%d)",
			r.DecisionTraceMinRetentionMS,
			r.DecisionTraceMaxAgeMS,
		)
	}
	return nil
}

func retentionConfigFromFile(cfg controlPlaneFile) retentionWorkerConfig {
	r := cfg.Retention
	return retentionWorkerConfig{
		interval:  time.Duration(r.SweeperIntervalMS) * time.Millisecond,
		batchSize: r.SweeperBatchSize,
		events: redisstore.EventRetentionConfig{
			MaxAge:     time.Duration(r.EventMaxAgeMS) * time.Millisecond,
			MaxEntries: r.EventMaxEntries,
		},
		decisionTrace: redisstore.DecisionTraceRetentionConfig{
			MaxAge:       time.Duration(r.DecisionTraceMaxAgeMS) * time.Millisecond,
			MaxEntries:   r.DecisionTraceMaxEntries,
			MinRetention: time.Duration(r.DecisionTraceMinRetentionMS) * time.Millisecond,
		},
		webhookDLQ: webhook.DLQRetentionConfig{
			MaxAge:     time.Duration(r.WebhookDLQMaxAgeMS) * time.Millisecond,
			MaxEntries: r.WebhookDLQMaxEntries,
		},
	}
}

func webhookDLQRetention(cfg controlPlaneFile) webhook.DLQRetentionConfig {
	return webhook.DLQRetentionConfig{
		MaxAge:     time.Duration(cfg.Retention.WebhookDLQMaxAgeMS) * time.Millisecond,
		MaxEntries: cfg.Retention.WebhookDLQMaxEntries,
	}
}

type retentionEntityReaper interface {
	ReapEvents(ctx context.Context, cfg redisstore.EventRetentionConfig, limit int) (redisstore.EventReapResult, error)
	ReapDecisionTraces(ctx context.Context, cfg redisstore.DecisionTraceRetentionConfig, cursor string, limit int) (int64, string, error)
	Scan(ctx context.Context, kind domain.EntityKind, cursor string, limit int) ([]json.RawMessage, string, error)
}

type retentionSweeperState struct {
	reaper    retentionEntityReaper
	slots     redisstore.SlotClientProvider
	writePin  redisstore.Pin
	cfg       retentionWorkerConfig
	metrics   *observability.RetentionMetrics
	logger    *slog.Logger
	clock     domain.Clock
	migration *legacyWorkflowConcurrencyMigration

	traceCursor string
	dlqCursor   string
	dlqRetryIDs []string
}

func (s *retentionSweeperState) runPass(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	if s.migration != nil {
		if err := s.migration.incompleteErr(); err != nil {
			if s.logger != nil {
				s.logger.Warn("retention sweeper deferred until legacy workflow concurrency migration completes", "error", err)
			}
			return
		}
	}
	start := time.Now()
	eventRes, eventErr := s.runEventsPass(ctx)
	tracesPruned, traceErr := s.runDecisionTracesPass(ctx)
	dlqEvicted, dlqErr := s.runWebhookDLQPass(ctx)
	hadErr := eventErr || traceErr || dlqErr

	dur := time.Since(start)
	s.metrics.RecordSweeperPass(dur, hadErr)
	if s.logger != nil && (eventRes.Reaped > 0 || tracesPruned > 0 || dlqEvicted > 0) {
		s.logger.Info("retention sweeper pass completed",
			"events_pruned", eventRes.Reaped,
			"event_floor_seq", eventRes.FloorSeq,
			"event_floor_id", eventRes.FloorID,
			"decision_traces_pruned", tracesPruned,
			"webhook_dlq_evicted", dlqEvicted,
			"duration_ms", dur.Milliseconds(),
		)
	}
}

func (s *retentionSweeperState) runEventsPass(ctx context.Context) (redisstore.EventReapResult, bool) {
	eventRes, err := s.reaper.ReapEvents(ctx, s.cfg.events, s.cfg.batchSize)
	if err != nil {
		if ctx.Err() != nil {
			return redisstore.EventReapResult{}, false
		}
		if s.logger != nil {
			s.logger.Warn("retention event reap pass failed", "error", err)
		}
		return redisstore.EventReapResult{}, true
	}
	s.metrics.RecordEventsPruned(eventRes.Reaped)
	return eventRes, false
}

func (s *retentionSweeperState) runDecisionTracesPass(ctx context.Context) (int64, bool) {
	if ctx.Err() != nil {
		return 0, false
	}
	pruned, nextTrace, err := s.reaper.ReapDecisionTraces(ctx, s.cfg.decisionTrace, s.traceCursor, s.cfg.batchSize)
	if err != nil {
		if ctx.Err() != nil {
			return 0, false
		}
		if s.logger != nil {
			s.logger.Warn("retention decision trace reap pass failed", "error", err)
		}
		return 0, true
	}
	s.traceCursor = nextTrace
	s.metrics.RecordDecisionTracesPruned(pruned)
	return pruned, false
}

func (s *retentionSweeperState) runWebhookDLQPass(ctx context.Context) (int64, bool) {
	if ctx.Err() != nil || s.slots == nil || !s.writePin.Required() {
		return 0, false
	}
	evicted, err := s.reapIdleWebhookDLQs(ctx)
	if evicted > 0 {
		s.metrics.RecordDLQEvicted("sweeper", evicted)
	}
	if err != nil {
		if ctx.Err() != nil {
			return evicted, false
		}
		if s.logger != nil {
			s.logger.Warn("retention webhook dlq reap pass failed", "error", err)
		}
		return evicted, true
	}
	return evicted, false
}

func (s *retentionSweeperState) reapIdleWebhookDLQs(ctx context.Context) (int64, error) {
	now := time.Now().UTC()
	if s.clock != nil {
		now = s.clock.Now().UTC()
	}
	var totalEvicted int64
	var firstErr error
	attempted := make(map[string]struct{}, len(s.dlqRetryIDs)+s.cfg.batchSize)
	nextRetry := make([]string, 0, len(s.dlqRetryIDs))
	retrySeen := make(map[string]struct{}, s.cfg.batchSize)

	reapOne := func(destID string) bool {
		if _, dup := attempted[destID]; dup {
			return true
		}
		attempted[destID] = struct{}{}
		evicted, err := webhook.ReapDeadLetterQueue(ctx, s.slots, destID, s.writePin, s.cfg.webhookDLQ, now, s.cfg.batchSize)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			if _, queued := retrySeen[destID]; !queued && len(nextRetry) < s.cfg.batchSize {
				retrySeen[destID] = struct{}{}
				nextRetry = append(nextRetry, destID)
			}
			return false
		}
		totalEvicted += evicted
		return true
	}

	for i, destID := range s.dlqRetryIDs {
		if ctx.Err() != nil {
			s.dlqRetryIDs = append(nextRetry, s.dlqRetryIDs[i:]...)
			return totalEvicted, ctx.Err()
		}
		reapOne(destID)
	}

	raws, next, err := s.reaper.Scan(ctx, domain.KindWebhookDestination, s.dlqCursor, s.cfg.batchSize)
	if err != nil {
		s.dlqRetryIDs = nextRetry
		return totalEvicted, err
	}
	for _, raw := range raws {
		if ctx.Err() != nil {
			s.dlqRetryIDs = nextRetry
			return totalEvicted, ctx.Err()
		}
		var dest struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(raw, &dest); err != nil || dest.ID == "" {
			continue
		}
		reapOne(dest.ID)
	}
	s.dlqCursor = next
	s.dlqRetryIDs = nextRetry
	return totalEvicted, firstErr
}

func startRetentionMaintenance(workers *backgroundWorkerGroup, logger *slog.Logger, handlers planeHandlers) {
	if workers == nil || handlers.retentionReaper == nil {
		return
	}
	cfg := handlers.retentionConfig
	if cfg.interval < time.Millisecond || cfg.batchSize < 1 {
		if logger != nil {
			logger.Error("retention maintenance disabled by invalid runtime config", "interval", cfg.interval, "batch_size", cfg.batchSize)
		}
		return
	}
	state := &retentionSweeperState{
		reaper:    handlers.retentionReaper,
		slots:     handlers.retentionSlots,
		writePin:  handlers.retentionWritePin,
		cfg:       cfg,
		metrics:   handlers.retentionMetrics,
		logger:    logger,
		clock:     systemClock{},
		migration: handlers.controlMigration,
	}
	runLeasedPeriodicWorker(
		workers,
		"retention_maintenance",
		workerlease.KeyControlRetention,
		cfg.interval,
		handlers.workerLeaseWindow,
		handlers.workerLeaseStore,
		logger,
		state.runPass,
	)
}
