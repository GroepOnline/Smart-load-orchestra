package control

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strconv"
	"sync"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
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
	cfg           EventTriggerStreamConfig
	deps          EventTriggerStreamDeps
	shards        []int
	logger        *slog.Logger
	metrics       *EventTriggerStreamMetrics
	reclaimMu     sync.Mutex
	reclaimStarts map[int]string
}

// NewEventTriggerStreamConsumer validates cfg and deps and returns a ready consumer.
func NewEventTriggerStreamConsumer(cfg EventTriggerStreamConfig, deps EventTriggerStreamDeps) (*EventTriggerStreamConsumer, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if err := deps.validate(); err != nil {
		return nil, err
	}
	shards := slices.Clone(cfg.Shards)
	if len(shards) == 0 {
		shards = make([]int, cfg.EventShardCount)
		for i := range shards {
			shards[i] = i
		}
	}
	logger := deps.Logger
	if logger == nil {
		logger = slog.Default()
	}
	metrics := deps.Metrics
	if metrics == nil {
		metrics = NewEventTriggerStreamMetrics()
	}
	return &EventTriggerStreamConsumer{
		cfg:           cfg,
		deps:          deps,
		shards:        shards,
		logger:        logger,
		metrics:       metrics,
		reclaimStarts: make(map[int]string, len(shards)),
	}, nil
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
}

// EnsureGroups creates missing consumer groups on every configured shard stream
// using the configured bootstrap offset policy, tolerating BUSYGROUP.
func (w *EventTriggerStreamConsumer) EnsureGroups(ctx context.Context) error {
	var errs []error
	for _, shard := range w.shards {
		if err := w.ensureShardGroup(ctx, shard); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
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

func (w *EventTriggerStreamConsumer) ensureShardGroup(ctx context.Context, shard int) error {
	streamKey, err := redisstore.OutboxStreamKey(shard)
	if err != nil {
		return err
	}
	c, err := w.deps.Slots.Cmdable(ctx, streamKey)
	if err != nil {
		return err
	}
	return redisstore.EnsureStreamGroup(ctx, c, streamKey, w.cfg.StreamGroup, w.bootstrapStartID())
}

// BridgeShard drains up to OutboxBatchSize pending records from shard's outbox
// into "{ev:<shard>}:stream" using the atomic single-slot Lua bridge script.
func (w *EventTriggerStreamConsumer) BridgeShard(ctx context.Context, shard int) (int64, error) {
	return redisstore.BridgeOutboxShard(ctx, w.deps.Outbox, shard, w.cfg.OutboxBatchSize, w.cfg.StreamMaxLen)
}

// ConsumeShard reads one batch of new messages from shard's consumer group,
// evaluates internal event triggers, and acknowledges or dead-letters entries.
func (w *EventTriggerStreamConsumer) ConsumeShard(ctx context.Context, shard int) (int, error) {
	return w.consumeShard(ctx, ctx, shard)
}

func (w *EventTriggerStreamConsumer) shouldSkipPass() bool {
	return w.deps.BeforePass != nil && w.deps.BeforePass() != nil
}

func (w *EventTriggerStreamConsumer) consumeShard(pollCtx, drainCtx context.Context, shard int) (int, error) {
	if w.shouldSkipPass() {
		return 0, nil
	}
	streamKey, err := redisstore.OutboxStreamKey(shard)
	if err != nil {
		return 0, err
	}
	c, err := w.deps.Slots.Cmdable(pollCtx, streamKey)
	if err != nil {
		return 0, err
	}
	streams, recovered, err := redisstore.ReadShardGroup(pollCtx, c, redisstore.ShardGroupReadArgs{
		Logger:     w.logger,
		LogMessage: "control recreating missing event trigger stream consumer group",
		Shard:      shard,
		StreamKey:  streamKey,
		Group:      w.cfg.StreamGroup,
		Consumer:   w.cfg.ConsumerName,
		BatchSize:  w.cfg.StreamReadBatchSize,
		Block:      w.cfg.StreamReadBlock,
	})
	if recovered {
		w.setReclaimCursor(shard, "0-0")
	}
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return 0, nil
		}
		return 0, err
	}
	var msgs []redis.XMessage
	for _, stream := range streams {
		msgs = append(msgs, stream.Messages...)
	}
	if len(msgs) == 0 {
		return 0, nil
	}
	processed, err := w.processMessages(drainCtx, c, shard, streamKey, msgs, nil)
	if err != nil {
		return processed, triggerDrainError{err: err}
	}
	return processed, nil
}

// ReclaimShard reclaims pending entries on shard that have been idle for at
// least StreamClaimMinIdle via XAUTOCLAIM and processes or dead-letters them.
func (w *EventTriggerStreamConsumer) ReclaimShard(ctx context.Context, shard int) (int, error) {
	return w.reclaimShard(ctx, ctx, shard)
}

func (w *EventTriggerStreamConsumer) reclaimShard(pollCtx, drainCtx context.Context, shard int) (int, error) {
	if w.shouldSkipPass() {
		return 0, nil
	}
	streamKey, err := redisstore.OutboxStreamKey(shard)
	if err != nil {
		return 0, err
	}
	c, err := w.deps.Slots.Cmdable(pollCtx, streamKey)
	if err != nil {
		return 0, err
	}
	msgs, next, recovered, err := redisstore.AutoClaimShard(pollCtx, c, redisstore.AutoClaimShardArgs{
		Logger:     w.logger,
		LogMessage: "control recreating missing event trigger stream consumer group",
		Shard:      shard,
		StreamKey:  streamKey,
		Group:      w.cfg.StreamGroup,
		Consumer:   w.cfg.ConsumerName,
		MinIdle:    w.cfg.StreamClaimMinIdle,
		Start:      w.getReclaimCursor(shard),
		BatchSize:  w.cfg.StreamClaimBatchSize,
	})
	if recovered {
		w.setReclaimCursor(shard, "0-0")
		return 0, nil
	}
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return 0, nil
		}
		return 0, err
	}
	if len(msgs) == 0 {
		if pollCtx.Err() == nil {
			w.setReclaimCursor(shard, next)
		}
		return 0, nil
	}
	if pollCtx.Err() != nil {
		return 0, nil //nolint:nilerr // stop reclaim pass cleanly on context cancellation
	}
	w.metrics.RecordReclaimed(shard, len(msgs))
	counts := w.loadDeliveryCounts(drainCtx, c, streamKey, msgs)
	processed, err := w.processMessages(drainCtx, c, shard, streamKey, msgs, counts)
	if err != nil {
		if drainCtx.Err() == nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			w.setReclaimCursor(shard, next)
		}
		return processed, triggerDrainError{err: err}
	}
	if pollCtx.Err() == nil {
		w.setReclaimCursor(shard, next)
	}
	return processed, nil
}
