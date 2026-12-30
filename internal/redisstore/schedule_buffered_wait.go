package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// ScheduleBufferedWaitIndexKey returns the single-slot lex sorted set key
// "{tenant:ctl-schedule}:idx:buffered_wait" tracking BUFFER_ONE schedules
// currently parked waiting for an active LastJobID to terminate.
func ScheduleBufferedWaitIndexKey() string {
	return "{tenant:ctl-schedule}:idx:buffered_wait"
}

// ScheduleBufferedWaitMetaKey returns the single-slot hash key
// "{tenant:ctl-schedule}:idx:buffered_wait:meta" mapping each parked
// schedule ID to the active job ID it is waiting on.
func ScheduleBufferedWaitMetaKey() string {
	return "{tenant:ctl-schedule}:idx:buffered_wait:meta"
}

// ScheduleBufferedWaitJobKey returns the single-slot lex sorted set key
// "{tenant:ctl-schedule}:idx:buffered_wait:job:<jobID>" listing schedule IDs
// parked waiting on jobID to enter a terminal state.
func ScheduleBufferedWaitJobKey(jobID string) (string, error) {
	if err := checkID("job", jobID); err != nil {
		return "", fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	return "{tenant:ctl-schedule}:idx:buffered_wait:job:" + jobID, nil
}

// ParkScheduleBufferedWait removes scheduleID from "{tenant:ctl-schedule}:idx:due"
// and records it in the single-slot buffered-wait index keyed by jobID.
func (s *poolScheduleIndexStore) ParkScheduleBufferedWait(ctx context.Context, scheduleID, jobID string) error {
	if err := checkID("schedule", scheduleID); err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	jobKey, err := ScheduleBufferedWaitJobKey(jobID)
	if err != nil {
		return err
	}
	dueKey := ScheduleDueIndexKey()
	waitKey := ScheduleBufferedWaitIndexKey()
	metaKey := ScheduleBufferedWaitMetaKey()
	c, err := s.store.pin.Cmdable(ctx, waitKey)
	if err != nil {
		return err
	}
	prevJobID, err := c.HGet(ctx, metaKey, scheduleID).Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		return fmt.Errorf("redisstore: load buffered wait meta %q: %w", scheduleID, err)
	}

	pipe := c.Pipeline()
	pipe.ZRem(ctx, dueKey, scheduleID)
	if prevJobID != "" && prevJobID != jobID {
		if prevJobKey, keyErr := ScheduleBufferedWaitJobKey(prevJobID); keyErr == nil {
			pipe.ZRem(ctx, prevJobKey, scheduleID)
		}
	}
	pipe.ZAdd(ctx, waitKey, redis.Z{Score: 0, Member: scheduleID})
	pipe.ZAdd(ctx, jobKey, redis.Z{Score: 0, Member: scheduleID})
	pipe.HSet(ctx, metaKey, scheduleID, jobID)
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return fmt.Errorf("redisstore: park schedule buffered wait %q on %q: %w", scheduleID, jobID, err)
	}
	return nil
}

// ClearScheduleBufferedWait removes scheduleID from the buffered-wait set,
// metadata hash, and any associated job reverse-index set.
func (s *poolScheduleIndexStore) ClearScheduleBufferedWait(ctx context.Context, scheduleID string) error {
	if err := checkID("schedule", scheduleID); err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	waitKey := ScheduleBufferedWaitIndexKey()
	metaKey := ScheduleBufferedWaitMetaKey()
	c, err := s.store.pin.Cmdable(ctx, waitKey)
	if err != nil {
		return err
	}
	prevJobID, err := c.HGet(ctx, metaKey, scheduleID).Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		return fmt.Errorf("redisstore: load buffered wait meta %q: %w", scheduleID, err)
	}
	pipe := c.Pipeline()
	pipe.ZRem(ctx, waitKey, scheduleID)
	pipe.HDel(ctx, metaKey, scheduleID)
	if prevJobID != "" {
		if prevJobKey, keyErr := ScheduleBufferedWaitJobKey(prevJobID); keyErr == nil {
			pipe.ZRem(ctx, prevJobKey, scheduleID)
		}
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return fmt.Errorf("redisstore: clear schedule buffered wait %q: %w", scheduleID, err)
	}
	return nil
}

// WakeSchedulesForJob wakes all BUFFER_ONE schedules parked on jobID, removes
// them from the buffered-wait index, and re-inserts active waiting schedules
// into "{tenant:ctl-schedule}:idx:due" at their preserved DueAt score.
func (s *poolScheduleIndexStore) WakeSchedulesForJob(ctx context.Context, jobID string) (int, error) {
	jobKey, err := ScheduleBufferedWaitJobKey(jobID)
	if err != nil {
		return 0, err
	}
	waitKey := ScheduleBufferedWaitIndexKey()
	metaKey := ScheduleBufferedWaitMetaKey()
	dueKey := ScheduleDueIndexKey()
	c, err := s.store.pin.Cmdable(ctx, jobKey)
	if err != nil {
		return 0, err
	}
	scheduleIDs, err := c.ZRangeArgs(ctx, redis.ZRangeArgs{
		Key:   jobKey,
		Start: "-",
		Stop:  "+",
		ByLex: true,
	}).Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		return 0, fmt.Errorf("redisstore: list buffered wait schedules for job %q: %w", jobID, err)
	}
	if len(scheduleIDs) == 0 {
		return 0, nil
	}
	loaded, err := s.store.LoadSchedulesBatch(ctx, scheduleIDs)
	if err != nil {
		return 0, err
	}
	pipe := c.Pipeline()
	woken := 0
	for i, item := range loaded {
		if wakeOneBufferedSchedule(ctx, pipe, dueKey, waitKey, metaKey, jobKey, jobID, scheduleIDs[i], item) {
			woken++
		}
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return 0, fmt.Errorf("redisstore: wake buffered schedules for job %q: %w", jobID, err)
	}
	return woken, nil
}

func wakeOneBufferedSchedule(
	ctx context.Context,
	pipe redis.Pipeliner,
	dueKey, waitKey, metaKey, jobKey, jobID, schedID string,
	item LoadedEntity,
) bool {
	pipe.ZRem(ctx, jobKey, schedID)
	if !item.Found {
		pipe.ZRem(ctx, waitKey, schedID)
		pipe.HDel(ctx, metaKey, schedID)
		return false
	}
	var sched domain.Schedule
	if err := json.Unmarshal(item.Payload, &sched); err != nil {
		pipe.ZRem(ctx, waitKey, schedID)
		pipe.HDel(ctx, metaKey, schedID)
		return false
	}
	if scheduleWaitingOnDifferentJob(sched, jobID) {
		return false
	}
	if sched.Paused {
		pipe.ZRem(ctx, waitKey, schedID)
		pipe.HDel(ctx, metaKey, schedID)
		return false
	}
	dueAt := sched.DueAt()
	if dueAt == nil {
		return false
	}
	pipe.ZRem(ctx, waitKey, schedID)
	pipe.HDel(ctx, metaKey, schedID)
	pipe.ZAdd(ctx, dueKey, redis.Z{Score: float64(dueAt.UTC().UnixMilli()), Member: schedID})
	return true
}

func scheduleWaitingOnDifferentJob(sched domain.Schedule, wokeJobID string) bool {
	if sched.Paused || sched.OverlapPolicy != domain.OverlapBufferOne || sched.BufferedScheduledAt == nil {
		return false
	}
	if len(sched.LastRunJobIDs) > 0 {
		return !slices.Contains(sched.LastRunJobIDs, wokeJobID)
	}
	return sched.LastJobID != nil && *sched.LastJobID != "" && *sched.LastJobID != wokeJobID
}

// ScanBufferedWaitScheduleIDs returns up to limit parked schedule IDs from
// "{tenant:ctl-schedule}:idx:buffered_wait" in lexicographical cursor order.
func (s *poolScheduleIndexStore) ScanBufferedWaitScheduleIDs(ctx context.Context, cursor string, limit int) ([]string, string, error) {
	if cursor != "" {
		if err := checkID("cursor", cursor); err != nil {
			return nil, "", fmt.Errorf("%w: %w", ErrBadInput, err)
		}
	}
	return s.store.scanLexMembers(ctx, ScheduleBufferedWaitIndexKey(), cursor, limit)
}
