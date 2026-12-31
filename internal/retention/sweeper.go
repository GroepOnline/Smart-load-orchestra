package retention

import (
	"context"
	"encoding/json"
	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"log/slog"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

// EntityReaper is the subset of EntityStore needed by the retention sweeper.
type EntityReaper interface {
	ReapEvents(ctx context.Context, cfg redisstore.EventRetentionConfig, limit int) (redisstore.EventReapResult, error)
	ReapDecisionTraces(ctx context.Context, cfg redisstore.DecisionTraceRetentionConfig, cursor string, limit int) (int64, string, error)
	Scan(ctx context.Context, kind domain.EntityKind, cursor string, limit int) ([]json.RawMessage, string, error)
}

// Sweeper executes periodic Valkey retention passes across events, decision
// traces, and idle webhook dead-letter queues.
type Sweeper struct {
	reaper         EntityReaper
	slots          redisstore.SlotClientProvider
	writePin       redisstore.Pin
	cfg            WorkerConfig
	metrics        *observability.RetentionMetrics
	logger         *slog.Logger
	clock          domain.Clock
	migrationCheck func() error

	traceCursor string
	dlqCursor   string
	dlqRetryIDs []string
}

// NewSweeper constructs a Sweeper for periodic retention maintenance.
func NewSweeper(
	reaper EntityReaper,
	slots redisstore.SlotClientProvider,
	writePin redisstore.Pin,
	cfg WorkerConfig,
	metrics *observability.RetentionMetrics,
	clock domain.Clock,
) *Sweeper {
	return &Sweeper{
		reaper:   reaper,
		slots:    slots,
		writePin: writePin,
		cfg:      cfg,
		metrics:  metrics,
		clock:    clock,
	}
}

// Interval returns the configured sweep interval.
func (s *Sweeper) Interval() time.Duration {
	return s.cfg.Interval
}

// Ready reports whether the sweeper has valid runtime configuration to run.
func (s *Sweeper) Ready(logger *slog.Logger) bool {
	if s == nil || s.reaper == nil {
		return false
	}
	if s.cfg.Interval < time.Millisecond || s.cfg.BatchSize < 1 {
		if logger != nil {
			logger.Error("retention maintenance disabled by invalid runtime config", "interval", s.cfg.Interval, "batch_size", s.cfg.BatchSize)
		}
		return false
	}
	return true
}

// Configure sets the runtime logger and optional migration readiness check.
func (s *Sweeper) Configure(logger *slog.Logger, migrationCheck func() error) {
	s.logger = logger
	s.migrationCheck = migrationCheck
}

// RunPass executes one bounded retention pass across events, decision traces,
// and idle webhook DLQs.
func (s *Sweeper) RunPass(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	if s.migrationCheck != nil {
		if err := s.migrationCheck(); err != nil {
			if s.logger != nil {
				s.logger.Warn("retention sweeper deferred until legacy workflow concurrency migration completes", "error", err)
			}
			return
		}
	}
	start := clock.Now()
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

func (s *Sweeper) runEventsPass(ctx context.Context) (redisstore.EventReapResult, bool) {
	eventRes, err := s.reaper.ReapEvents(ctx, s.cfg.Events, s.cfg.BatchSize)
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

func (s *Sweeper) runDecisionTracesPass(ctx context.Context) (int64, bool) {
	if ctx.Err() != nil {
		return 0, false
	}
	pruned, nextTrace, err := s.reaper.ReapDecisionTraces(ctx, s.cfg.DecisionTrace, s.traceCursor, s.cfg.BatchSize)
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

func (s *Sweeper) runWebhookDLQPass(ctx context.Context) (int64, bool) {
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

func (s *Sweeper) reapIdleWebhookDLQs(ctx context.Context) (int64, error) {
	now := clock.NowUTC()
	if s.clock != nil {
		now = s.clock.Now().UTC()
	}
	var totalEvicted int64
	var firstErr error
	attempted := make(map[string]struct{}, len(s.dlqRetryIDs)+s.cfg.BatchSize)
	nextRetry := make([]string, 0, len(s.dlqRetryIDs))
	retrySeen := make(map[string]struct{}, s.cfg.BatchSize)

	reapOne := func(destID string) bool {
		if _, dup := attempted[destID]; dup {
			return true
		}
		attempted[destID] = struct{}{}
		evicted, err := webhook.ReapDeadLetterQueue(ctx, s.slots, destID, s.writePin, s.cfg.WebhookDLQ, now, s.cfg.BatchSize)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			if _, queued := retrySeen[destID]; !queued && len(nextRetry) < s.cfg.BatchSize {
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

	raws, next, err := s.reaper.Scan(ctx, domain.KindWebhookDestination, s.dlqCursor, s.cfg.BatchSize)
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
