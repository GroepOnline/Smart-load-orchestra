package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/redis/go-redis/v9"
)

// RecordAttemptPreemption atomically records an in-flight preemption marker for
// attemptID in {pool:<pid>}:backlog:preempt using HSETNX so concurrent
// high-priority jobs cannot double-preempt the same victim attempt.
func (s *poolBacklogStore) RecordAttemptPreemption(ctx context.Context, poolID, attemptID string, rec PreemptionRecord) (bool, error) {
	if err := checkID("attempt", attemptID); err != nil {
		return false, fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	key, err := PoolBacklogPreemptKey(poolID)
	if err != nil {
		return false, fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	raw, err := json.Marshal(rec)
	if err != nil {
		return false, err
	}
	reply, err := s.store.pin.Run(ctx, ControlPoolBacklogPreempt, []string{key}, []any{"att:" + attemptID, string(raw)}, s.store.writePin)
	if err != nil {
		return false, translateControl(err)
	}
	created, err := int64Reply(reply)
	if err != nil {
		return false, err
	}
	return created == 1, nil
}

// LoadAttemptPreemption reads the in-flight preemption record for attemptID if present.
func (s *poolBacklogStore) LoadAttemptPreemption(ctx context.Context, poolID, attemptID string) (PreemptionRecord, bool, error) {
	var zero PreemptionRecord
	if err := checkID("attempt", attemptID); err != nil {
		return zero, false, fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	key, err := PoolBacklogPreemptKey(poolID)
	if err != nil {
		return zero, false, fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	c, err := s.store.pin.Cmdable(ctx, key)
	if err != nil {
		return zero, false, err
	}
	raw, err := c.HGet(ctx, key, "att:"+attemptID).Result()
	if errors.Is(err, redis.Nil) {
		return zero, false, nil
	}
	if err != nil {
		return zero, false, fmt.Errorf("redisstore: load attempt preemption %q: %w", attemptID, err)
	}
	var rec PreemptionRecord
	if err := json.Unmarshal([]byte(raw), &rec); err != nil {
		return zero, false, fmt.Errorf("redisstore: decode attempt preemption %q: %w", attemptID, err)
	}
	return rec, true, nil
}

// ClearAttemptPreemption removes an in-flight preemption marker for attemptID
// without modifying the victim job's backlog generation/preemption counters,
// allowing future preemption attempts to retry if cancellation failed.
func (s *poolBacklogStore) ClearAttemptPreemption(ctx context.Context, poolID, attemptID string) error {
	if err := checkID("attempt", attemptID); err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	key, err := PoolBacklogPreemptKey(poolID)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	c, err := s.store.pin.Cmdable(ctx, key)
	if err != nil {
		return err
	}
	if err := c.HDel(ctx, key, "att:"+attemptID).Err(); err != nil && !errors.Is(err, redis.Nil) {
		return fmt.Errorf("redisstore: clear attempt preemption %q: %w", attemptID, err)
	}
	return nil
}

// CompleteAttemptPreemption clears the in-flight preemption marker for
// attemptID and persists the victim job's incremented attempt generation and
// preemption count inside {pool:<pid>}:backlog:preempt.
func (s *poolBacklogStore) CompleteAttemptPreemption(ctx context.Context, poolID, attemptID, jobID string, nextGen, preemptCount int64) error {
	if err := checkID("attempt", attemptID); err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	if err := checkID("job", jobID); err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	key, err := PoolBacklogPreemptKey(poolID)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	raw, err := json.Marshal(JobBacklogState{
		AttemptGeneration: nextGen,
		PreemptionCount:   preemptCount,
		FrontOfTier:       true,
	})
	if err != nil {
		return err
	}
	c, err := s.store.pin.Cmdable(ctx, key)
	if err != nil {
		return err
	}
	pipe := c.Pipeline()
	pipe.HSet(ctx, key, "job:"+jobID, string(raw))
	pipe.HDel(ctx, key, "att:"+attemptID)
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return fmt.Errorf("redisstore: complete attempt preemption %q: %w", attemptID, err)
	}
	return nil
}

// LoadJobBacklogState returns the durable attempt generation and preemption
// count for jobID inside {pool:<pid>}:backlog:preempt.
func (s *poolBacklogStore) LoadJobBacklogState(ctx context.Context, poolID, jobID string) (JobBacklogState, error) {
	var zero JobBacklogState
	if err := checkID("job", jobID); err != nil {
		return zero, fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	key, err := PoolBacklogPreemptKey(poolID)
	if err != nil {
		return zero, fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	c, err := s.store.pin.Cmdable(ctx, key)
	if err != nil {
		return zero, err
	}
	raw, err := c.HGet(ctx, key, "job:"+jobID).Result()
	if errors.Is(err, redis.Nil) {
		return zero, nil
	}
	if err != nil {
		return zero, fmt.Errorf("redisstore: load job backlog state %q: %w", jobID, err)
	}
	var st JobBacklogState
	if err := json.Unmarshal([]byte(raw), &st); err != nil {
		return zero, fmt.Errorf("redisstore: decode job backlog state %q: %w", jobID, err)
	}
	return st, nil
}
