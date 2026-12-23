package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

const latestAttemptBatchSize = 8

// AttemptJobIndexKey returns the same-slot sorted set "{tenant:ctl-attempt}:idx:job:<jobID>"
// tracking attempt IDs belonging to jobID in deterministic lexicographical order.
func AttemptJobIndexKey(jobID string) (string, error) {
	if err := checkID("job", jobID); err != nil {
		return "", err
	}
	base, err := TenantKey("ctl-" + string(domain.KindAttempt))
	if err != nil {
		return "", err
	}
	return base + ":idx:job:" + jobID, nil
}

// SyncAttemptJobIndex records attemptID in the same-slot per-job attempt index.
func (s *EntityStore) SyncAttemptJobIndex(ctx context.Context, jobID, attemptID string) error {
	if err := checkID("attempt", attemptID); err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	idxKey, err := AttemptJobIndexKey(jobID)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	c, err := s.pin.Cmdable(ctx, idxKey)
	if err != nil {
		return err
	}
	if err := c.ZAdd(ctx, idxKey, redis.Z{Score: 0, Member: attemptID}).Err(); err != nil {
		return fmt.Errorf("redisstore: sync attempt job index %q: %w", idxKey, err)
	}
	return nil
}

// RemoveAttemptJobIndex removes attemptID from the same-slot per-job attempt index.
func (s *EntityStore) RemoveAttemptJobIndex(ctx context.Context, jobID, attemptID string) error {
	if err := checkID("attempt", attemptID); err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	idxKey, err := AttemptJobIndexKey(jobID)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	return s.pruneIndexMembers(ctx, idxKey, attemptID)
}

// ListJobAttempts returns up to limit Attempt payloads for jobID ordered
// lexicographically after cursor without scanning unrelated entities.
func (s *EntityStore) ListJobAttempts(ctx context.Context, jobID, cursor string, limit int) ([]json.RawMessage, string, error) {
	if limit < 1 {
		return nil, "", ErrBadInput
	}
	if cursor != "" {
		if err := checkID("cursor", cursor); err != nil {
			return nil, "", fmt.Errorf("%w: %w", ErrBadInput, err)
		}
	}
	idxKey, err := AttemptJobIndexKey(jobID)
	if err != nil {
		return nil, "", fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	return s.scanIndex(ctx, idxKey, cursor, limit, func(id string) (string, error) {
		return EntitySlotKey(domain.KindAttempt, id)
	})
}

// LatestJobAttemptID returns the lexicographically greatest existing Attempt ID
// indexed for jobID without scanning unrelated entities.
func (s *EntityStore) LatestJobAttemptID(ctx context.Context, jobID string) (string, bool, error) {
	idxKey, err := AttemptJobIndexKey(jobID)
	if err != nil {
		return "", false, fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	c, err := s.pin.Cmdable(ctx, idxKey)
	if err != nil {
		return "", false, err
	}
	start := "+"
	for {
		ids, err := c.ZRangeArgs(ctx, redis.ZRangeArgs{
			Key:   idxKey,
			Start: start,
			Stop:  "-",
			ByLex: true,
			Rev:   true,
			Count: latestAttemptBatchSize,
		}).Result()
		if err != nil {
			return "", false, fmt.Errorf("redisstore: latest attempt %q: %w", idxKey, err)
		}
		if len(ids) == 0 {
			return "", false, nil
		}
		found, stale, err := s.firstExistingAttemptID(ctx, ids)
		if err != nil {
			return "", false, err
		}
		if len(stale) > 0 {
			_ = s.pruneIndexMembers(ctx, idxKey, stale...)
		}
		if found != "" {
			return found, true, nil
		}
		if len(ids) < latestAttemptBatchSize {
			return "", false, nil
		}
		start = "(" + ids[len(ids)-1]
	}
}

func (s *EntityStore) firstExistingAttemptID(ctx context.Context, ids []string) (string, []string, error) {
	var stale []string
	for _, id := range ids {
		entKey, err := EntitySlotKey(domain.KindAttempt, id)
		if err != nil {
			stale = append(stale, id)
			continue
		}
		_, _, err = s.loadDoc(ctx, entKey)
		if err == nil {
			return id, stale, nil
		}
		if errors.Is(err, ErrNotFound) {
			stale = append(stale, id)
			continue
		}
		return "", stale, err
	}
	return "", stale, nil
}

func extractAttemptJobID(payload json.RawMessage) (string, bool) {
	var att struct {
		JobID string `json:"job_id"`
	}
	if err := json.Unmarshal(payload, &att); err != nil || att.JobID == "" {
		return "", false
	}
	return att.JobID, true
}
