package redisstore

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// Stateless Valkey Streams primitives shared by internal/control and
// internal/relay. Per-shard goroutine orchestration (Run, runBridgeLoop,
// runShardLoop), startup retry policy, and reclaim cursor maps remain explicit
// and local in each owning worker package.

// OutboxStreamBridger is the minimal subset of OutboxStore required to bridge
// pending outbox records into a shard stream.
type OutboxStreamBridger interface {
	Pending(ctx context.Context, shard int64, afterID string, limit int) ([]domain.Event, error)
	BridgeToStream(ctx context.Context, shard int, events []domain.Event, streamMaxLen int64) (int64, error)
}

// StreamGroupRecovery describes a missing consumer group recovery attempt.
type StreamGroupRecovery struct {
	Logger     *slog.Logger
	LogMessage string
	Shard      int
	StreamKey  string
	Group      string
	Op         string
	Cause      error
}

// ShardGroupReadArgs configures a single XREADGROUP call with NOGROUP recovery.
type ShardGroupReadArgs struct {
	Logger     *slog.Logger
	LogMessage string
	Shard      int
	StreamKey  string
	Group      string
	Consumer   string
	BatchSize  int
	Block      time.Duration
}

// AutoClaimShardArgs configures a single XAUTOCLAIM call with NOGROUP recovery.
type AutoClaimShardArgs struct {
	Logger     *slog.Logger
	LogMessage string
	Shard      int
	StreamKey  string
	Group      string
	Consumer   string
	MinIdle    time.Duration
	Start      string
	BatchSize  int
}

// IsBusyGroupError reports whether err is a Valkey/Redis BUSYGROUP error.
func IsBusyGroupError(err error) bool {
	return err != nil && strings.Contains(err.Error(), "BUSYGROUP")
}

// IsNoGroupError reports whether err is a Valkey/Redis NOGROUP error.
func IsNoGroupError(err error) bool {
	return err != nil && strings.Contains(err.Error(), "NOGROUP")
}

// EnsureStreamGroup creates group on streamKey at startID via
// XGROUP CREATE ... MKSTREAM, tolerating BUSYGROUP when already present.
func EnsureStreamGroup(ctx context.Context, c redis.Cmdable, streamKey, group, startID string) error {
	if c == nil || streamKey == "" || group == "" || startID == "" {
		return ErrBadInput
	}
	err := c.XGroupCreateMkStream(ctx, streamKey, group, startID).Err()
	if err != nil && !IsBusyGroupError(err) {
		return fmt.Errorf("redisstore: create stream group %q on %q: %w", group, streamKey, err)
	}
	return nil
}

// RecoverMissingGroup logs a warning and recreates a missing consumer group at
// offset "0" after a NOGROUP error, joining any creation error with rec.Cause.
func RecoverMissingGroup(ctx context.Context, c redis.Cmdable, rec StreamGroupRecovery) error {
	if rec.Logger != nil {
		msg := rec.LogMessage
		if msg == "" {
			msg = "redisstore recreating missing stream consumer group"
		}
		errStr := ""
		if rec.Cause != nil {
			errStr = rec.Cause.Error()
		}
		rec.Logger.LogAttrs(ctx, slog.LevelWarn, msg,
			slog.Int("shard", rec.Shard),
			slog.String("stream", rec.StreamKey),
			slog.String("group", rec.Group),
			slog.String("op", rec.Op),
			slog.String("error", errStr))
	}
	if err := EnsureStreamGroup(ctx, c, rec.StreamKey, rec.Group, "0"); err != nil {
		return errors.Join(err, rec.Cause)
	}
	return nil
}

// ReadShardGroup reads new entries from a shard stream consumer group via
// XREADGROUP, recreating a missing consumer group at offset "0" and retrying
// once on NOGROUP. The bool return reports whether group recovery succeeded so
// the caller can reset its local reclaim cursor.
func ReadShardGroup(ctx context.Context, c redis.Cmdable, args ShardGroupReadArgs) ([]redis.XStream, bool, error) {
	if c == nil || args.StreamKey == "" || args.Group == "" || args.Consumer == "" || args.BatchSize < 1 {
		return nil, false, ErrBadInput
	}
	xArgs := &redis.XReadGroupArgs{
		Group:    args.Group,
		Consumer: args.Consumer,
		Streams:  []string{args.StreamKey, ">"},
		Count:    int64(args.BatchSize),
		Block:    args.Block,
	}
	streams, err := c.XReadGroup(ctx, xArgs).Result()
	if err == nil {
		return streams, false, nil
	}
	if errors.Is(err, redis.Nil) {
		return nil, false, redis.Nil
	}
	recovered := false
	if IsNoGroupError(err) {
		recErr := RecoverMissingGroup(ctx, c, StreamGroupRecovery{
			Logger:     args.Logger,
			LogMessage: args.LogMessage,
			Shard:      args.Shard,
			StreamKey:  args.StreamKey,
			Group:      args.Group,
			Op:         "xreadgroup",
			Cause:      err,
		})
		if recErr != nil {
			return nil, false, recErr
		}
		recovered = true
		streams, err = c.XReadGroup(ctx, xArgs).Result()
		if err == nil {
			return streams, true, nil
		}
		if errors.Is(err, redis.Nil) {
			return nil, true, redis.Nil
		}
	}
	return nil, recovered, fmt.Errorf("redisstore: xreadgroup %q: %w", args.StreamKey, err)
}

// AutoClaimShard reclaims idle pending entries via XAUTOCLAIM and recreates a
// missing consumer group at offset "0" on NOGROUP. When recovery succeeds, it
// returns (nil, "0-0", true, nil) so the caller can reset its reclaim cursor.
func AutoClaimShard(ctx context.Context, c redis.Cmdable, args AutoClaimShardArgs) ([]redis.XMessage, string, bool, error) {
	if c == nil || args.StreamKey == "" || args.Group == "" || args.Consumer == "" || args.BatchSize < 1 {
		return nil, "", false, ErrBadInput
	}
	start := args.Start
	if start == "" {
		start = "0-0"
	}
	msgs, next, err := c.XAutoClaim(ctx, &redis.XAutoClaimArgs{
		Stream:   args.StreamKey,
		Group:    args.Group,
		Consumer: args.Consumer,
		MinIdle:  args.MinIdle,
		Start:    start,
		Count:    int64(args.BatchSize),
	}).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return nil, "", false, redis.Nil
		}
		if IsNoGroupError(err) {
			recErr := RecoverMissingGroup(ctx, c, StreamGroupRecovery{
				Logger:     args.Logger,
				LogMessage: args.LogMessage,
				Shard:      args.Shard,
				StreamKey:  args.StreamKey,
				Group:      args.Group,
				Op:         "xautoclaim",
				Cause:      err,
			})
			if recErr != nil {
				return nil, "", false, recErr
			}
			return nil, "0-0", true, nil
		}
		return nil, "", false, fmt.Errorf("redisstore: xautoclaim %q: %w", args.StreamKey, err)
	}
	return msgs, next, false, nil
}

// BridgeOutboxShard drains up to batchSize pending records from shard's outbox
// into "{ev:<shard>}:stream" with an approximate streamMaxLen cap.
func BridgeOutboxShard(ctx context.Context, outbox OutboxStreamBridger, shard, batchSize int, streamMaxLen int64) (int64, error) {
	if outbox == nil || batchSize < 1 || streamMaxLen < 1 {
		return 0, ErrBadInput
	}
	events, err := outbox.Pending(ctx, int64(shard), "", batchSize)
	if err != nil {
		return 0, fmt.Errorf("redisstore: pending outbox shard %d: %w", shard, err)
	}
	if len(events) == 0 {
		return 0, nil
	}
	bridged, err := outbox.BridgeToStream(ctx, shard, events, streamMaxLen)
	if err != nil {
		return 0, fmt.Errorf("redisstore: bridge outbox shard %d: %w", shard, err)
	}
	return bridged, nil
}

// ShardStreamLag reports pending + group lag for group on shard's outbox stream.
func ShardStreamLag(ctx context.Context, slots SlotClientProvider, shard int, group string) (int64, error) {
	if slots == nil || group == "" {
		return 0, ErrBadInput
	}
	streamKey, err := OutboxStreamKey(shard)
	if err != nil {
		return 0, err
	}
	c, err := slots.Cmdable(ctx, streamKey)
	if err != nil {
		return 0, err
	}
	groups, err := c.XInfoGroups(ctx, streamKey).Result()
	if err != nil {
		return 0, err
	}
	for _, g := range groups {
		if g.Name == group {
			lag := g.Pending
			if g.Lag > 0 {
				lag += g.Lag
			}
			return lag, nil
		}
	}
	return 0, fmt.Errorf("stream group %s missing", group)
}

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
