package triggers

import (
	"context"
	"errors"
	"log/slog"
	"strconv"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/streamworker"
)

// EventTriggerOutbox is the subset of redisstore.OutboxStore required by
// EventTriggerStreamConsumer to bridge outbox shards and dead-letter poison
// entries under WAITAOF durability.
type EventTriggerOutbox interface {
	Pending(ctx context.Context, shard int64, afterID string, limit int) ([]domain.Event, error)
	BridgeToStream(ctx context.Context, shard int, events []domain.Event, streamMaxLen int64) (int64, error)
	DeadLetterTriggerEvent(ctx context.Context, shard int, group, messageID string, dlqMaxLen int64, eventID, eventType, payload, reason string, deliveryCount int64) (string, error)
}

// InternalEventBatchEvaluator evaluates a batch of internal domain events
// against persisted EventTrigger rules. *Service implements it.
type InternalEventBatchEvaluator interface {
	EvaluateInternalEventsBatch(ctx context.Context, events []domain.Event) ([]InternalEventEvalOutcome, error)
}

// EventTriggerStreamDeps wires Valkey stores, evaluator, clock, logger, and
// metrics into EventTriggerStreamConsumer.
type EventTriggerStreamDeps struct {
	Slots      redisstore.SlotClientProvider
	Outbox     EventTriggerOutbox
	Evaluator  InternalEventBatchEvaluator
	Clock      domain.Clock
	Logger     *slog.Logger
	Metrics    *EventTriggerStreamMetrics
	BeforePass func() error
}

func (d EventTriggerStreamDeps) validate() error {
	switch {
	case d.Slots == nil:
		return errors.New("control: nil slot client provider for event trigger stream consumer")
	case d.Outbox == nil:
		return errors.New("control: nil outbox store for event trigger stream consumer")
	case d.Evaluator == nil:
		return errors.New("control: nil evaluator for event trigger stream consumer")
	case d.Clock == nil:
		return errors.New("control: nil clock for event trigger stream consumer")
	default:
		return nil
	}
}

// EventTriggerStreamConsumer bridges outbox shards into "{ev:<shard>}:stream",
// consumes entries through a dedicated Valkey Streams consumer group, reclaims
// idle pending entries via XAUTOCLAIM, and dead-letters poison entries into
// same-slot "{ev:<shard>}:trigger_dlq" streams.
type EventTriggerStreamConsumer struct {
	cfg     EventTriggerStreamConfig
	deps    EventTriggerStreamDeps
	engine  *streamworker.Engine
	shards  []int
	logger  *slog.Logger
	metrics *EventTriggerStreamMetrics
}

// NewEventTriggerStreamConsumer validates cfg and deps and returns a ready consumer.
func NewEventTriggerStreamConsumer(cfg EventTriggerStreamConfig, deps EventTriggerStreamDeps) (*EventTriggerStreamConsumer, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if err := deps.validate(); err != nil {
		return nil, err
	}
	logger := deps.Logger
	if logger == nil {
		logger = slog.Default()
	}
	metrics := deps.Metrics
	if metrics == nil {
		metrics = NewEventTriggerStreamMetrics()
	}
	swCfg := eventTriggerStreamWorkerConfig(cfg)
	w := &EventTriggerStreamConsumer{
		cfg:     cfg,
		deps:    deps,
		shards:  swCfg.ResolvedShards(),
		logger:  logger,
		metrics: metrics,
	}
	engine, err := streamworker.NewEngine(swCfg, streamworker.Options{
		Component:         "control",
		Slots:             deps.Slots,
		Outbox:            deps.Outbox,
		Logger:            logger,
		ProcessBatch:      w.processStreamBatch,
		BeforePass:        deps.BeforePass,
		BootstrapStartID:  w.bootstrapStartID,
		RetryEnsureGroups: true,
		OnReclaimed:       metrics.RecordReclaimed,
	})
	if err != nil {
		return nil, err
	}
	w.engine = engine
	return w, nil
}

// Metrics returns the consumer's Prometheus metrics tracker.
func (w *EventTriggerStreamConsumer) Metrics() *EventTriggerStreamMetrics { return w.metrics }

// Configure updates optional runtime logger and pre-pass readiness hook before Run.
func (w *EventTriggerStreamConsumer) Configure(logger *slog.Logger, beforePass func() error) {
	if w == nil {
		return
	}
	if logger != nil {
		w.logger = logger
	}
	w.deps.BeforePass = beforePass
	w.engine.Configure(logger, beforePass)
}

// EnsureGroups creates missing consumer groups on every configured shard stream
// using the configured bootstrap offset policy, tolerating BUSYGROUP.
func (w *EventTriggerStreamConsumer) EnsureGroups(ctx context.Context) error {
	return w.engine.EnsureGroups(ctx)
}

func (w *EventTriggerStreamConsumer) bootstrapStartID() string {
	if w.cfg.BootstrapPolicy == EventTriggerBootstrapBoundedReplay {
		cutoffMs := w.deps.Clock.Now().UnixMilli() - w.cfg.BootstrapReplayWindow.Milliseconds()
		if cutoffMs <= 0 {
			return "0"
		}
		return strconv.FormatInt(cutoffMs, 10) + "-0"
	}
	return "$"
}

// BridgeShard drains up to OutboxBatchSize pending records from shard's outbox
// into "{ev:<shard>}:stream" using the atomic single-slot Lua bridge script.
func (w *EventTriggerStreamConsumer) BridgeShard(ctx context.Context, shard int) (int64, error) {
	return w.engine.BridgeShard(ctx, shard)
}

// ConsumeShard reads one batch of new messages from shard's consumer group,
// evaluates internal event triggers, and acknowledges or dead-letters entries.
func (w *EventTriggerStreamConsumer) ConsumeShard(ctx context.Context, shard int) (int, error) {
	return w.engine.ConsumeShard(ctx, shard)
}

// ReclaimShard reclaims pending entries on shard that have been idle for at
// least StreamClaimMinIdle via XAUTOCLAIM and processes or dead-letters them.
func (w *EventTriggerStreamConsumer) ReclaimShard(ctx context.Context, shard int) (int, error) {
	return w.engine.ReclaimShard(ctx, shard)
}

// Run ensures consumer groups exist and runs per-shard bridge and
// consume/reclaim loops concurrently until ctx is canceled.
func (w *EventTriggerStreamConsumer) Run(ctx context.Context) error {
	return w.engine.Run(ctx)
}

// StreamLag reports pending + group lag per configured shard for Prometheus.
func (w *EventTriggerStreamConsumer) StreamLag(ctx context.Context) (map[int]int64, error) {
	return w.engine.StreamLag(ctx)
}

func (w *EventTriggerStreamConsumer) processStreamBatch(
	pollCtx, drainCtx context.Context,
	c redis.Cmdable,
	shard int,
	streamKey string,
	msgs []redis.XMessage,
	isReclaim bool,
) (int, bool, error) {
	if pollCtx.Err() != nil {
		return 0, true, nil //nolint:nilerr // stop batch poll cleanly on context cancellation
	}
	var counts map[string]int64
	if isReclaim {
		counts = w.loadDeliveryCounts(drainCtx, c, streamKey, msgs)
	}
	processed, err := w.processMessages(drainCtx, c, shard, streamKey, msgs, counts)
	if err != nil {
		return processed, false, streamworker.DrainError{Err: err}
	}
	return processed, false, nil
}
