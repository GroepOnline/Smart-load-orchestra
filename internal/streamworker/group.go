package streamworker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// EnsureGroups creates missing consumer groups on every configured shard stream
// ("{ev:<shard>}:stream"), tolerating BUSYGROUP.
func (e *Engine) EnsureGroups(ctx context.Context) error {
	var errs []error
	for _, shard := range e.shards {
		if err := e.ensureShardGroup(ctx, shard); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (e *Engine) bootstrapStartID() string {
	if e.bootstrapStart != nil {
		if startID := e.bootstrapStart(); startID != "" {
			return startID
		}
	}
	return "0"
}

func (e *Engine) ensureShardGroup(ctx context.Context, shard int) error {
	streamKey, err := redisstore.OutboxStreamKey(shard)
	if err != nil {
		return err
	}
	c, err := e.slots.Cmdable(ctx, streamKey)
	if err != nil {
		return err
	}
	return e.ensureStreamGroup(ctx, c, streamKey, e.bootstrapStartID())
}

func (e *Engine) ensureStreamGroup(ctx context.Context, c redis.Cmdable, streamKey, startID string) error {
	err := c.XGroupCreateMkStream(ctx, streamKey, e.cfg.StreamGroup, startID).Err()
	if err != nil && !IsBusyGroupError(err) {
		return fmt.Errorf("%s: create consumer group %q on %q: %w", e.component, e.cfg.StreamGroup, streamKey, err)
	}
	return nil
}

func (e *Engine) recoverMissingGroup(ctx context.Context, c redis.Cmdable, shard int, streamKey, op string, cause error) error {
	e.logger.LogAttrs(ctx, slog.LevelWarn, e.component+" recreating missing stream consumer group",
		slog.Int("shard", shard),
		slog.String("stream", streamKey),
		slog.String("group", e.cfg.StreamGroup),
		slog.String("op", op),
		slog.String("error", cause.Error()))
	// Recreate missing groups from "0" rather than bootstrapStartID(): bootstrap
	// policies such as "$" apply only to initial group creation, whereas NOGROUP
	// recovery after startup must replay existing stream entries instead of
	// silently dropping them (enforced by TestEventTriggerStreamRecoverMissingGroupReplaysExistingEntries).
	if err := e.ensureStreamGroup(ctx, c, streamKey, "0"); err != nil {
		return errors.Join(err, cause)
	}
	e.SetReclaimCursor(shard, "0-0")
	return nil
}

func (e *Engine) ensureGroupsUntilReady(ctx context.Context) error {
	for {
		err := e.EnsureGroups(ctx)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		e.logger.LogAttrs(ctx, slog.LevelWarn, e.component+" EnsureGroups retrying",
			slog.String("error", err.Error()))
		timer := time.NewTimer(e.cfg.OutboxPollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

// IsBusyGroupError reports whether err is a Valkey BUSYGROUP error.
func IsBusyGroupError(err error) bool {
	return err != nil && strings.Contains(err.Error(), "BUSYGROUP")
}

// IsNoGroupError reports whether err is a Valkey NOGROUP error.
func IsNoGroupError(err error) bool {
	return err != nil && strings.Contains(err.Error(), "NOGROUP")
}
