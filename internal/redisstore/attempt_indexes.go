package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

const (
	latestAttemptBatchSize               = 8
	attemptJobIndexBackfillMarkerVersion = "1"
)

// AttemptJobIndexMigrationReport summarizes one idempotent backfill pass for
// the same-slot per-job attempt secondary indexes.
type AttemptJobIndexMigrationReport struct {
	ScannedAttempts  int
	IndexedAttempts  int
	SkippedAttempts  int
	AlreadyCompleted bool
}

// AttemptJobIndexBackfillCompleteKey returns the same-slot durable completion
// marker for the one-time per-job attempt index startup backfill.
func AttemptJobIndexBackfillCompleteKey() string {
	return "{tenant:ctl-attempt}:idx-job-backfill-complete"
}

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
func (s *attemptIndexStore) SyncAttemptJobIndex(ctx context.Context, jobID, attemptID string) error {
	if err := checkID("attempt", attemptID); err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	idxKey, err := AttemptJobIndexKey(jobID)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	c, err := s.store.pin.Cmdable(ctx, idxKey)
	if err != nil {
		return err
	}
	if err := c.ZAdd(ctx, idxKey, redis.Z{Score: 0, Member: attemptID}).Err(); err != nil {
		return fmt.Errorf("redisstore: sync attempt job index %q: %w", idxKey, err)
	}
	return nil
}

// RemoveAttemptJobIndex removes attemptID from the same-slot per-job attempt index.
func (s *attemptIndexStore) RemoveAttemptJobIndex(ctx context.Context, jobID, attemptID string) error {
	if err := checkID("attempt", attemptID); err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	idxKey, err := AttemptJobIndexKey(jobID)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	return s.store.pruneIndexMembers(ctx, idxKey, attemptID)
}

// ListJobAttempts returns up to limit Attempt payloads for jobID ordered
// lexicographically after cursor without scanning unrelated entities.
func (s *attemptIndexStore) ListJobAttempts(ctx context.Context, jobID, cursor string, limit int) ([]json.RawMessage, string, error) {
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
	return s.store.scanIndex(ctx, idxKey, cursor, limit, func(id string) (string, error) {
		return EntitySlotKey(domain.KindAttempt, id)
	})
}

// LatestJobAttemptID returns the lexicographically greatest existing Attempt ID
// indexed for jobID without scanning unrelated entities.
func (s *attemptIndexStore) LatestJobAttemptID(ctx context.Context, jobID string) (string, bool, error) {
	idxKey, err := AttemptJobIndexKey(jobID)
	if err != nil {
		return "", false, fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	c, err := s.store.pin.Cmdable(ctx, idxKey)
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
		found, stale, err := s.store.firstExistingAttemptID(ctx, ids)
		if len(stale) > 0 {
			if pruneErr := s.store.pruneIndexMembers(ctx, idxKey, stale...); pruneErr != nil {
				if err != nil {
					return "", false, errors.Join(err, pruneErr)
				}
				return "", false, pruneErr
			}
		}
		if err != nil {
			return "", false, err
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

func (s *attemptIndexStore) firstExistingAttemptID(ctx context.Context, ids []string) (string, []string, error) {
	var stale []string
	for _, id := range ids {
		entKey, err := EntitySlotKey(domain.KindAttempt, id)
		if err != nil {
			stale = append(stale, id)
			continue
		}
		_, _, err = s.store.loadDoc(ctx, entKey)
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

func attemptJobIndexBackfillCompleted(ctx context.Context, s *EntityStore, key string) (bool, error) {
	c, err := s.pin.Cmdable(ctx, key)
	if err != nil {
		return false, err
	}
	raw, err := c.Get(ctx, key).Result()
	if errors.Is(err, redis.Nil) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("redisstore: read attempt job index backfill completion: %w", err)
	}
	if raw == attemptJobIndexBackfillMarkerVersion {
		return true, nil
	}
	return false, fmt.Errorf("%w: malformed attempt job index backfill completion marker", ErrBadInput)
}

// BackfillAttemptJobIndexes performs a one-time idempotent startup backfill
// populating {tenant:ctl-attempt}:idx:job:<jobID> from pre-existing attempts
// and records a durable completion marker in the same slot.
func (s *attemptIndexStore) BackfillAttemptJobIndexes(ctx context.Context, scanLimit int) (AttemptJobIndexMigrationReport, error) {
	var report AttemptJobIndexMigrationReport
	if scanLimit < 1 {
		return report, ErrBadInput
	}
	completeKey := AttemptJobIndexBackfillCompleteKey()
	completed, err := attemptJobIndexBackfillCompleted(ctx, s.store, completeKey)
	if err != nil {
		return report, err
	}
	if completed {
		report.AlreadyCompleted = true
		return report, nil
	}
	cursor := ""
	for {
		raws, next, err := s.store.Scan(ctx, domain.KindAttempt, cursor, scanLimit)
		if err != nil {
			return report, err
		}
		for _, raw := range raws {
			report.ScannedAttempts++
			attID, err := extractPayloadID(raw)
			if err != nil {
				return report, fmt.Errorf("%w: decode attempt during job index backfill: %v", ErrBadInput, err)
			}
			jobID, ok := extractAttemptJobID(raw)
			if !ok {
				report.SkippedAttempts++
				continue
			}
			if err := s.store.SyncAttemptJobIndex(ctx, jobID, attID); err != nil {
				return report, err
			}
			report.IndexedAttempts++
		}
		if next == "" {
			break
		}
		cursor = next
	}
	c, err := s.store.pin.Cmdable(ctx, completeKey)
	if err != nil {
		return report, err
	}
	if err := c.Set(ctx, completeKey, attemptJobIndexBackfillMarkerVersion, 0).Err(); err != nil {
		return report, fmt.Errorf("redisstore: mark attempt job index backfill complete: %w", err)
	}
	return report, nil
}
