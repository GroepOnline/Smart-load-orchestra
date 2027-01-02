package retention

import (
	"context"
	"encoding/json"
	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"log/slog"
	"sync"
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
	fenceGuard     func(context.Context) error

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

// SetFenceGuard sets an optional worker lease epoch guard invoked before each
// Valkey maintenance write pass.
func (s *Sweeper) SetFenceGuard(guard func(context.Context) error) {
	s.fenceGuard = guard
}

func (s *Sweeper) checkFence(ctx context.Context, guard func(context.Context) error) bool {
	if guard == nil {
		return true
	}
	return guard(ctx) == nil
}

// RunPass executes one bounded retention pass across events, decision traces,
// and idle webhook DLQs using the sweeper's configured fence guard.
func (s *Sweeper) RunPass(ctx context.Context) {
	s.RunPassWithGuard(ctx, s.fenceGuard)
}

// RunPassWithGuard executes one bounded retention pass across events, decision
// traces, and idle webhook DLQs using guard before each sub-pass.
func (s *Sweeper) RunPassWithGuard(ctx context.Context, guard func(context.Context) error) {
	if ctx.Err() != nil {
		return
	}
	if guard == nil {
		guard = s.fenceGuard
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
	eventRes, eventErr := s.runEventsPass(ctx, guard)
	tracesPruned, traceErr := s.runDecisionTracesPass(ctx, guard)
	dlqEvicted, dlqErr := s.runWebhookDLQPassWithGuard(ctx, guard)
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

func (s *Sweeper) runEventsPass(ctx context.Context, guard func(context.Context) error) (redisstore.EventReapResult, bool) {
	if !s.checkFence(ctx, guard) {
		return redisstore.EventReapResult{}, false
	}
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

func (s *Sweeper) runDecisionTracesPass(ctx context.Context, guard func(context.Context) error) (int64, bool) {
	if ctx.Err() != nil || !s.checkFence(ctx, guard) {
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
	return s.runWebhookDLQPassWithGuard(ctx, s.fenceGuard)
}

func (s *Sweeper) runWebhookDLQPassWithGuard(ctx context.Context, guard func(context.Context) error) (int64, bool) {
	if ctx.Err() != nil || s.slots == nil || !s.writePin.Required() || !s.checkFence(ctx, guard) {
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

const dlqDepthCheckConcurrency = 16

type dlqDepthProbe struct {
	destID string
	depth  int64
	err    error
}

func (s *Sweeper) probeDLQDepths(ctx context.Context, destIDs []string) []dlqDepthProbe {
	if len(destIDs) == 0 {
		return nil
	}
	results := make([]dlqDepthProbe, len(destIDs))
	if len(destIDs) == 1 {
		depth, err := webhook.DeadLetterDepth(ctx, s.slots, destIDs[0])
		results[0] = dlqDepthProbe{destID: destIDs[0], depth: depth, err: err}
		return results
	}
	work := make(chan int, len(destIDs))
	for i := range destIDs {
		work <- i
	}
	close(work)
	workers := min(len(destIDs), dlqDepthCheckConcurrency)
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for idx := range work {
				destID := destIDs[idx]
				if err := ctx.Err(); err != nil {
					results[idx] = dlqDepthProbe{destID: destID, err: err}
					continue
				}
				depth, err := webhook.DeadLetterDepth(ctx, s.slots, destID)
				results[idx] = dlqDepthProbe{destID: destID, depth: depth, err: err}
			}
		}()
	}
	wg.Wait()
	return results
}

func collectUniqueDestinationIDs(raws []json.RawMessage, attempted map[string]struct{}) []string {
	ids := make([]string, 0, len(raws))
	seen := make(map[string]struct{}, len(raws))
	for _, raw := range raws {
		var dest struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(raw, &dest); err != nil || dest.ID == "" {
			continue
		}
		if _, dup := attempted[dest.ID]; dup {
			continue
		}
		if _, dup := seen[dest.ID]; dup {
			continue
		}
		seen[dest.ID] = struct{}{}
		ids = append(ids, dest.ID)
	}
	return ids
}

func collectUniqueRetryIDs(retryIDs []string, attempted map[string]struct{}) []string {
	ids := make([]string, 0, len(retryIDs))
	seen := make(map[string]struct{}, len(retryIDs))
	for _, destID := range retryIDs {
		if destID == "" {
			continue
		}
		if _, dup := attempted[destID]; dup {
			continue
		}
		if _, dup := seen[destID]; dup {
			continue
		}
		seen[destID] = struct{}{}
		ids = append(ids, destID)
	}
	return ids
}

type dlqReapPass struct {
	sweeper         *Sweeper
	now             time.Time
	totalEvicted    int64
	firstErr        error
	attempted       map[string]struct{}
	nextRetry       []string
	retrySeen       map[string]struct{}
	retryOverflowed bool
}

func (p *dlqReapPass) recordErr(destID string, err error) {
	if p.firstErr == nil {
		p.firstErr = err
	}
	if _, queued := p.retrySeen[destID]; queued {
		return
	}
	if len(p.nextRetry) >= p.sweeper.cfg.BatchSize {
		p.retryOverflowed = true
		return
	}
	p.retrySeen[destID] = struct{}{}
	p.nextRetry = append(p.nextRetry, destID)
}

func (p *dlqReapPass) preserveRemainingRetryIDs(remaining []string) {
	for _, destID := range remaining {
		if len(p.nextRetry) >= p.sweeper.cfg.BatchSize {
			break
		}
		if _, queued := p.retrySeen[destID]; queued {
			continue
		}
		p.retrySeen[destID] = struct{}{}
		p.nextRetry = append(p.nextRetry, destID)
	}
}

func (p *dlqReapPass) reapBatch(ctx context.Context, destIDs []string, preserveRemaining bool) bool {
	probes := p.sweeper.probeDLQDepths(ctx, destIDs)
	for i, probe := range probes {
		if ctx.Err() != nil {
			if preserveRemaining {
				p.preserveRemainingRetryIDs(destIDs[i:])
			}
			p.sweeper.dlqRetryIDs = p.nextRetry
			return false
		}
		p.attempted[probe.destID] = struct{}{}
		if probe.err != nil {
			p.recordErr(probe.destID, probe.err)
			continue
		}
		if probe.depth == 0 {
			continue
		}
		evicted, err := webhook.ReapDeadLetterQueue(ctx, p.sweeper.slots, probe.destID, p.sweeper.writePin, p.sweeper.cfg.WebhookDLQ, p.now, p.sweeper.cfg.BatchSize)
		if err != nil {
			p.recordErr(probe.destID, err)
			continue
		}
		p.totalEvicted += evicted
	}
	return true
}

func (s *Sweeper) reapIdleWebhookDLQs(ctx context.Context) (int64, error) {
	if s.cfg.WebhookDLQ.MaxAge == 0 && s.cfg.WebhookDLQ.MaxEntries == 0 {
		return 0, nil
	}
	now := clock.NowUTC()
	if s.clock != nil {
		now = s.clock.Now().UTC()
	}
	pass := dlqReapPass{
		sweeper:   s,
		now:       now,
		attempted: make(map[string]struct{}, len(s.dlqRetryIDs)+s.cfg.BatchSize),
		nextRetry: make([]string, 0, len(s.dlqRetryIDs)),
		retrySeen: make(map[string]struct{}, s.cfg.BatchSize),
	}

	retryBatch := collectUniqueRetryIDs(s.dlqRetryIDs, pass.attempted)
	if !pass.reapBatch(ctx, retryBatch, true) {
		return pass.totalEvicted, ctx.Err()
	}

	raws, next, err := s.reaper.Scan(ctx, domain.KindWebhookDestination, s.dlqCursor, s.cfg.BatchSize)
	if err != nil {
		s.dlqRetryIDs = pass.nextRetry
		return pass.totalEvicted, err
	}
	scannedBatch := collectUniqueDestinationIDs(raws, pass.attempted)
	if !pass.reapBatch(ctx, scannedBatch, false) {
		return pass.totalEvicted, ctx.Err()
	}
	if !pass.retryOverflowed {
		s.dlqCursor = next
	}
	s.dlqRetryIDs = pass.nextRetry
	return pass.totalEvicted, pass.firstErr
}
