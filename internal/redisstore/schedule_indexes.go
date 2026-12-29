package redisstore

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// ScheduleDueIndexKey returns the single-slot sorted set key
// "{tenant:ctl-schedule}:idx:due" scoring active schedules by their next UTC
// due timestamp in milliseconds.
func ScheduleDueIndexKey() string {
	return "{tenant:ctl-schedule}:idx:due"
}

// SyncScheduleDueIndex updates "{tenant:ctl-schedule}:idx:due" for one
// schedule. Paused schedules or schedules without a due timestamp are removed;
// active schedules are indexed by dueAt.UTC().UnixMilli().
func (s *poolScheduleIndexStore) SyncScheduleDueIndex(ctx context.Context, id string, dueAt *time.Time, paused bool) error {
	if err := checkID("schedule", id); err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	idxKey := ScheduleDueIndexKey()
	c, err := s.store.pin.Cmdable(ctx, idxKey)
	if err != nil {
		return err
	}
	if paused || dueAt == nil {
		if err := c.ZRem(ctx, idxKey, id).Err(); err != nil && !errors.Is(err, redis.Nil) {
			return fmt.Errorf("redisstore: remove schedule due index %q: %w", id, err)
		}
		return nil
	}
	score := float64(dueAt.UTC().UnixMilli())
	if err := c.ZAdd(ctx, idxKey, redis.Z{Score: score, Member: id}).Err(); err != nil {
		return fmt.Errorf("redisstore: upsert schedule due index %q: %w", id, err)
	}
	return nil
}

// ListDueScheduleIDs returns up to limit schedule IDs whose indexed due
// timestamp is <= now.UTC().UnixMilli(), ordered earliest-first.
func (s *poolScheduleIndexStore) ListDueScheduleIDs(ctx context.Context, now time.Time, limit int) ([]string, error) {
	if limit < 1 {
		return nil, fmt.Errorf("%w: due schedule limit must be >= 1", ErrBadInput)
	}
	idxKey := ScheduleDueIndexKey()
	c, err := s.store.pin.Cmdable(ctx, idxKey)
	if err != nil {
		return nil, err
	}
	ids, err := c.ZRangeByScore(ctx, idxKey, &redis.ZRangeBy{
		Min:    "-inf",
		Max:    strconv.FormatInt(now.UTC().UnixMilli(), 10),
		Offset: 0,
		Count:  int64(limit),
	}).Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		return nil, fmt.Errorf("redisstore: list due schedules: %w", err)
	}
	if len(ids) > limit {
		ids = ids[:limit]
	}
	return ids, nil
}

// LoadSchedulesBatch loads payload and revision for every schedule ID in ids
// using same-slot pipelined HMGet commands, preserving positional order.
func (s *poolScheduleIndexStore) LoadSchedulesBatch(ctx context.Context, ids []string) ([]LoadedEntity, error) {
	return s.store.loadEntitiesBatch(ctx, domain.KindSchedule, ids)
}
