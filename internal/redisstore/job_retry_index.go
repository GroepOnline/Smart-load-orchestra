package redisstore

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/redis/go-redis/v9"
)

// JobRetryIndexKey returns the single-slot sorted set key
// "{tenant:ctl-job}:idx:retry" scoring jobs in retry_wait by their
// next_retry_at UTC timestamp in milliseconds.
func JobRetryIndexKey() string {
	return "{tenant:ctl-job}:idx:retry"
}

// EnqueueJobRetry upserts jobID in "{tenant:ctl-job}:idx:retry" with score
// nextRetryAt.UTC().UnixMilli().
func (s *jobRetryIndexStore) EnqueueJobRetry(ctx context.Context, jobID string, nextRetryAt time.Time) error {
	if err := checkID("job", jobID); err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	idxKey := JobRetryIndexKey()
	c, err := s.store.pin.Cmdable(ctx, idxKey)
	if err != nil {
		return err
	}
	score := float64(nextRetryAt.UTC().UnixMilli())
	if err := c.ZAdd(ctx, idxKey, redis.Z{Score: score, Member: jobID}).Err(); err != nil {
		return fmt.Errorf("redisstore: enqueue job retry %q: %w", jobID, err)
	}
	return nil
}

// RemoveJobRetry atomically removes jobID from "{tenant:ctl-job}:idx:retry"
// only when the live job entity is missing or no longer in retry_wait.
func (s *jobRetryIndexStore) RemoveJobRetry(ctx context.Context, jobID string) error {
	if err := checkID("job", jobID); err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	idxKey, err := EntityIndexKey(domain.KindJob)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	entKey, err := EntitySlotKey(domain.KindJob, jobID)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	if _, err := s.store.pin.Run(ctx, ControlJobRetryPrune, []string{idxKey, entKey, JobRetryIndexKey()}, []any{jobID}, s.store.writePin); err != nil {
		return translateControl(err)
	}
	return nil
}

// ListDueJobRetryIDs returns up to limit job IDs whose indexed next_retry_at
// timestamp is <= now.UTC().UnixMilli(), ordered earliest-first.
func (s *jobRetryIndexStore) ListDueJobRetryIDs(ctx context.Context, now time.Time, limit int) ([]string, error) {
	if limit < 1 {
		return nil, fmt.Errorf("%w: due job retry limit must be >= 1", ErrBadInput)
	}
	idxKey := JobRetryIndexKey()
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
		return nil, fmt.Errorf("redisstore: list due job retries: %w", err)
	}
	if len(ids) > limit {
		ids = ids[:limit]
	}
	return ids, nil
}
