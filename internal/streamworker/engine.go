package streamworker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// OutboxBridge is the subset of redisstore.OutboxStore required to bridge
// pending outbox records into "{ev:<shard>}:stream".
type OutboxBridge interface {
	Pending(ctx context.Context, shard int64, afterID string, limit int) ([]domain.Event, error)
	BridgeToStream(ctx context.Context, shard int, events []domain.Event, streamMaxLen int64) (int64, error)
}

// BatchProcessor handles a non-empty batch of messages read from a shard stream.
// Returning canceled=true with err==nil during XAUTOCLAIM preserves the reclaim
// cursor so unprocessed entries remain eligible for reclaim on restart.
type BatchProcessor func(
	pollCtx, drainCtx context.Context,
	c redis.Cmdable,
	shard int,
	streamKey string,
	msgs []redis.XMessage,
	isReclaim bool,
) (processed int, canceled bool, err error)

// Options wires plane-specific hooks and dependencies into Engine.
type Options struct {
	Component         string
	Slots             redisstore.SlotClientProvider
	Outbox            OutboxBridge
	Logger            *slog.Logger
	ProcessBatch      BatchProcessor
	BeforePass        func() error
	BootstrapStartID  func() string
	RetryEnsureGroups bool
	OnReclaimed       func(shard int, count int)
}

func (o Options) validate() error {
	switch {
	case o.Slots == nil:
		return errors.New("streamworker: nil slot client provider")
	case o.Outbox == nil:
		return errors.New("streamworker: nil outbox bridge")
	case o.ProcessBatch == nil:
		return errors.New("streamworker: nil batch processor")
	default:
		return nil
	}
}

// DrainError wraps an error produced while draining an already-dispatched batch
// under drainCtx so runShardLoop still logs it after pollCtx is canceled.
type DrainError struct {
	Err error
}

// Error implements error.
func (e DrainError) Error() string {
	if e.Err == nil {
		return ""
	}
	return e.Err.Error()
}

// Unwrap returns the wrapped error.
func (e DrainError) Unwrap() error { return e.Err }

// NewDrainContext returns a context that remains active after runCtx is
// canceled for up to budget, bounding in-flight message processing during
// graceful shutdown without starting a timer before cancellation.
func NewDrainContext(runCtx context.Context, budget time.Duration) (context.Context, context.CancelFunc) {
	drainCtx, drainCancel := context.WithCancel(context.WithoutCancel(runCtx))
	stop := context.AfterFunc(runCtx, func() {
		timer := time.AfterFunc(budget, drainCancel)
		context.AfterFunc(drainCtx, func() {
			timer.Stop()
		})
	})
	return drainCtx, func() {
		stop()
		drainCancel()
	}
}

// Engine runs the shared Valkey outbox bridging, consumer group recovery,
// XREADGROUP consumption, XAUTOCLAIM idle reclaim, and lag inspection loops
// over "{ev:<shard>}:stream".
type Engine struct {
	cfg               Config
	component         string
	slots             redisstore.SlotClientProvider
	outbox            OutboxBridge
	shards            []int
	logger            *slog.Logger
	processBatch      BatchProcessor
	beforePass        func() error
	bootstrapStart    func() string
	retryEnsureGroups bool
	onReclaimed       func(shard int, count int)
	reclaimMu         sync.Mutex
	reclaimStarts     map[int]string
}

// NewEngine validates cfg and opts and returns a ready stream worker Engine.
func NewEngine(cfg Config, opts Options) (*Engine, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if err := opts.validate(); err != nil {
		return nil, err
	}
	component := opts.Component
	if component == "" {
		component = "streamworker"
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	shards := cfg.ResolvedShards()
	return &Engine{
		cfg:               cfg,
		component:         component,
		slots:             opts.Slots,
		outbox:            opts.Outbox,
		shards:            shards,
		logger:            logger,
		processBatch:      opts.ProcessBatch,
		beforePass:        opts.BeforePass,
		bootstrapStart:    opts.BootstrapStartID,
		retryEnsureGroups: opts.RetryEnsureGroups,
		onReclaimed:       opts.OnReclaimed,
		reclaimStarts:     make(map[int]string, len(shards)),
	}, nil
}

// Configure updates optional runtime logger and pre-pass readiness hook before Run.
func (e *Engine) Configure(logger *slog.Logger, beforePass func() error) {
	if e == nil {
		return
	}
	if logger != nil {
		e.logger = logger
	}
	e.beforePass = beforePass
}

// BridgeShard drains up to OutboxBatchSize pending records from shard's outbox
// into "{ev:<shard>}:stream" using the atomic single-slot Lua bridge script.
func (e *Engine) BridgeShard(ctx context.Context, shard int) (int64, error) {
	events, err := e.outbox.Pending(ctx, int64(shard), "", e.cfg.OutboxBatchSize)
	if err != nil {
		return 0, fmt.Errorf("%s: pending outbox shard %d: %w", e.component, shard, err)
	}
	if len(events) == 0 {
		return 0, nil
	}
	bridged, err := e.outbox.BridgeToStream(ctx, shard, events, e.cfg.StreamMaxLen)
	if err != nil {
		return 0, fmt.Errorf("%s: bridge outbox shard %d: %w", e.component, shard, err)
	}
	return bridged, nil
}

// ConsumeShard reads one batch of new messages from shard's consumer group and
// invokes the configured BatchProcessor.
func (e *Engine) ConsumeShard(ctx context.Context, shard int) (int, error) {
	return e.consumeShard(ctx, ctx, shard)
}

func (e *Engine) shouldSkipPass() bool {
	return e.beforePass != nil && e.beforePass() != nil
}

func (e *Engine) consumeShard(pollCtx, drainCtx context.Context, shard int) (int, error) {
	if e.shouldSkipPass() {
		return 0, nil
	}
	streamKey, err := redisstore.OutboxStreamKey(shard)
	if err != nil {
		return 0, err
	}
	c, err := e.slots.Cmdable(pollCtx, streamKey)
	if err != nil {
		return 0, err
	}
	streams, err := e.readShardGroup(pollCtx, c, shard, streamKey)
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
	processed, _, err := e.processBatch(pollCtx, drainCtx, c, shard, streamKey, msgs, false)
	return processed, err
}

func (e *Engine) readShardGroup(ctx context.Context, c redis.Cmdable, shard int, streamKey string) ([]redis.XStream, error) {
	args := &redis.XReadGroupArgs{
		Group:    e.cfg.StreamGroup,
		Consumer: e.cfg.ConsumerName,
		Streams:  []string{streamKey, ">"},
		Count:    int64(e.cfg.StreamReadBatchSize),
		Block:    e.cfg.StreamReadBlock,
	}
	streams, err := c.XReadGroup(ctx, args).Result()
	if err == nil {
		return streams, nil
	}
	if errors.Is(err, redis.Nil) {
		return nil, redis.Nil
	}
	if IsNoGroupError(err) {
		if recErr := e.recoverMissingGroup(ctx, c, shard, streamKey, "xreadgroup", err); recErr != nil {
			return nil, recErr
		}
		streams, err = c.XReadGroup(ctx, args).Result()
		if err == nil {
			return streams, nil
		}
		if errors.Is(err, redis.Nil) {
			return nil, redis.Nil
		}
	}
	return nil, fmt.Errorf("%s: xreadgroup %q: %w", e.component, streamKey, err)
}

// ReclaimShard reclaims pending entries on shard that have been idle for at
// least StreamClaimMinIdle via XAUTOCLAIM and invokes the configured BatchProcessor.
func (e *Engine) ReclaimShard(ctx context.Context, shard int) (int, error) {
	return e.reclaimShard(ctx, ctx, shard)
}

func (e *Engine) reclaimShard(pollCtx, drainCtx context.Context, shard int) (int, error) {
	if e.shouldSkipPass() {
		return 0, nil
	}
	streamKey, err := redisstore.OutboxStreamKey(shard)
	if err != nil {
		return 0, err
	}
	c, err := e.slots.Cmdable(pollCtx, streamKey)
	if err != nil {
		return 0, err
	}
	start := e.ReclaimCursor(shard)
	msgs, next, err := c.XAutoClaim(pollCtx, &redis.XAutoClaimArgs{
		Stream:   streamKey,
		Group:    e.cfg.StreamGroup,
		Consumer: e.cfg.ConsumerName,
		MinIdle:  e.cfg.StreamClaimMinIdle,
		Start:    start,
		Count:    int64(e.cfg.StreamClaimBatchSize),
	}).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return 0, nil
		}
		if IsNoGroupError(err) {
			if recErr := e.recoverMissingGroup(pollCtx, c, shard, streamKey, "xautoclaim", err); recErr != nil {
				return 0, recErr
			}
			return 0, nil
		}
		return 0, fmt.Errorf("%s: xautoclaim %q: %w", e.component, streamKey, err)
	}
	if len(msgs) == 0 {
		e.SetReclaimCursor(shard, next)
		return 0, nil
	}
	if e.onReclaimed != nil {
		e.onReclaimed(shard, len(msgs))
	}
	processed, canceled, err := e.processBatch(pollCtx, drainCtx, c, shard, streamKey, msgs, true)
	if err != nil {
		e.SetReclaimCursor(shard, next)
		return processed, err
	}
	if !canceled {
		e.SetReclaimCursor(shard, next)
	}
	return processed, nil
}

// Run ensures consumer groups exist (retrying if RetryEnsureGroups is enabled)
// and runs per-shard bridge and consume/reclaim loops concurrently until ctx is canceled.
func (e *Engine) Run(ctx context.Context) error {
	if e.retryEnsureGroups {
		if err := e.ensureGroupsUntilReady(ctx); err != nil {
			return err
		}
	} else {
		if err := e.EnsureGroups(ctx); err != nil {
			return err
		}
	}
	drainCtx, cancelDrain := NewDrainContext(ctx, e.cfg.WorkerShutdownTimeout)
	defer cancelDrain()

	var wg sync.WaitGroup
	for _, shard := range e.shards {
		wg.Add(2)
		go func(s int) {
			defer wg.Done()
			e.runBridgeLoop(ctx, s)
		}(shard)
		go func(s int) {
			defer wg.Done()
			e.runShardLoop(ctx, drainCtx, s)
		}(shard)
	}
	wg.Wait()
	return nil
}

func (e *Engine) runBridgeLoop(pollCtx context.Context, shard int) {
	bridgeTimer := time.NewTimer(0)
	defer bridgeTimer.Stop()

	for {
		select {
		case <-pollCtx.Done():
			return
		case <-bridgeTimer.C:
			bridged, err := e.BridgeShard(pollCtx, shard)
			if err != nil && pollCtx.Err() == nil {
				e.logger.LogAttrs(pollCtx, slog.LevelWarn, e.component+" shard bridge error",
					slog.Int("shard", shard), slog.String("error", err.Error()))
			}
			if pollCtx.Err() != nil {
				return
			}
			if bridged > 0 {
				bridgeTimer.Reset(time.Millisecond)
			} else {
				bridgeTimer.Reset(e.cfg.OutboxPollInterval)
			}
		}
	}
}

func (e *Engine) logShardError(pollCtx, drainCtx context.Context, shard int, msg string, err error) {
	var dErr DrainError
	if pollCtx.Err() != nil && !errors.As(err, &dErr) {
		return
	}
	logCtx := pollCtx
	if pollCtx.Err() != nil {
		logCtx = drainCtx
	}
	e.logger.LogAttrs(logCtx, slog.LevelWarn, msg,
		slog.Int("shard", shard), slog.String("error", err.Error()))
}

func (e *Engine) runShardLoop(pollCtx, drainCtx context.Context, shard int) {
	reclaimTicker := time.NewTicker(e.cfg.StreamClaimInterval)
	defer reclaimTicker.Stop()
	pollTimer := time.NewTimer(0)
	defer pollTimer.Stop()

	for {
		select {
		case <-pollCtx.Done():
			return
		case <-reclaimTicker.C:
			if _, err := e.reclaimShard(pollCtx, drainCtx, shard); err != nil {
				e.logShardError(pollCtx, drainCtx, shard, e.component+" shard reclaim error", err)
			}
			if pollCtx.Err() != nil {
				return
			}
		case <-pollTimer.C:
			consumed, err := e.consumeShard(pollCtx, drainCtx, shard)
			if err != nil {
				e.logShardError(pollCtx, drainCtx, shard, e.component+" shard consume error", err)
			}
			if pollCtx.Err() != nil {
				return
			}
			if consumed > 0 {
				pollTimer.Reset(time.Millisecond)
			} else {
				pollTimer.Reset(e.cfg.OutboxPollInterval)
			}
		}
	}
}

// StreamLag reports the current backlog (group lag + pending unacknowledged
// entries) per configured shard for Prometheus scraping.
func (e *Engine) StreamLag(ctx context.Context) (map[int]int64, error) {
	out := make(map[int]int64, len(e.shards))
	var errs []error
	for _, shard := range e.shards {
		lag, err := e.shardLag(ctx, shard)
		if err != nil {
			errs = append(errs, fmt.Errorf("shard %d lag: %w", shard, err))
			continue
		}
		out[shard] = lag
	}
	return out, errors.Join(errs...)
}

func (e *Engine) shardLag(ctx context.Context, shard int) (int64, error) {
	streamKey, err := redisstore.OutboxStreamKey(shard)
	if err != nil {
		return 0, err
	}
	c, err := e.slots.Cmdable(ctx, streamKey)
	if err != nil {
		return 0, err
	}
	groups, err := c.XInfoGroups(ctx, streamKey).Result()
	if err != nil {
		return 0, err
	}
	for _, g := range groups {
		if g.Name == e.cfg.StreamGroup {
			lag := g.Pending
			if g.Lag > 0 {
				lag += g.Lag
			}
			return lag, nil
		}
	}
	return 0, fmt.Errorf("stream group %s missing", e.cfg.StreamGroup)
}

// ReclaimCursor returns the current XAUTOCLAIM cursor for shard ("0-0" if unset).
func (e *Engine) ReclaimCursor(shard int) string {
	e.reclaimMu.Lock()
	defer e.reclaimMu.Unlock()
	if start := e.reclaimStarts[shard]; start != "" {
		return start
	}
	return "0-0"
}

// SetReclaimCursor updates the XAUTOCLAIM cursor for shard, normalizing empty
// values to "0-0".
func (e *Engine) SetReclaimCursor(shard int, next string) {
	if next == "" {
		next = "0-0"
	}
	e.reclaimMu.Lock()
	e.reclaimStarts[shard] = next
	e.reclaimMu.Unlock()
}
