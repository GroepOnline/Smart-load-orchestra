package relay

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// EnsureGroups creates the Valkey Streams consumer group on every configured
// shard stream ("{ev:<shard>}:stream"), tolerating already-existing groups.
func (w *Worker) EnsureGroups(ctx context.Context) error {
	var errs []error
	for _, shard := range w.shards {
		if err := w.ensureShardGroup(ctx, shard); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (w *Worker) ensureShardGroup(ctx context.Context, shard int) error {
	streamKey, err := redisstore.OutboxStreamKey(shard)
	if err != nil {
		return err
	}
	c, err := w.deps.Slots.Cmdable(ctx, streamKey)
	if err != nil {
		return err
	}
	return w.ensureStreamGroup(ctx, c, streamKey)
}

func (w *Worker) ensureStreamGroup(ctx context.Context, c redis.Cmdable, streamKey string) error {
	err := c.XGroupCreateMkStream(ctx, streamKey, w.cfg.StreamGroup, "0").Err()
	if err != nil && !isBusyGroupError(err) {
		return fmt.Errorf("relay: create consumer group %q on %q: %w", w.cfg.StreamGroup, streamKey, err)
	}
	return nil
}

func (w *Worker) recoverMissingGroup(ctx context.Context, c redis.Cmdable, shard int, streamKey, op string, cause error) error {
	w.logger.LogAttrs(ctx, slog.LevelWarn, "relay recreating missing stream consumer group",
		slog.Int("shard", shard),
		slog.String("stream", streamKey),
		slog.String("group", w.cfg.StreamGroup),
		slog.String("op", op),
		slog.String("error", cause.Error()))
	if err := w.ensureStreamGroup(ctx, c, streamKey); err != nil {
		return errors.Join(err, cause)
	}
	w.setReclaimCursor(shard, "0-0")
	return nil
}

func isBusyGroupError(err error) bool {
	return err != nil && strings.Contains(err.Error(), "BUSYGROUP")
}

func isNoGroupError(err error) bool {
	return err != nil && strings.Contains(err.Error(), "NOGROUP")
}
