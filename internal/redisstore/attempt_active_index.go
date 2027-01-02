package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore/cachetelemetry"
)

// AttemptCacheTelemetryRollup aliases the same-slot cache-telemetry rollup totals.
type AttemptCacheTelemetryRollup = cachetelemetry.Rollup

// AttemptCacheTelemetryRollupMigrationReport aliases the rollup backfill report.
type AttemptCacheTelemetryRollupMigrationReport = cachetelemetry.MigrationReport

// AttemptCacheTelemetryRollupKey returns "{tenant:ctl-attempt}:rollup:cache_telemetry".
func AttemptCacheTelemetryRollupKey() string { return cachetelemetry.RollupKey() }

// AttemptCacheTelemetryBackfillCompleteKey returns the rollup backfill completion marker.
func AttemptCacheTelemetryBackfillCompleteKey() string { return cachetelemetry.BackfillCompleteKey() }

// LoadAttemptCacheTelemetryRollup reads the cache-telemetry rollup hash in one O(1) HGETALL.
func (s *attemptIndexStore) LoadAttemptCacheTelemetryRollup(ctx context.Context) (AttemptCacheTelemetryRollup, error) {
	c, err := s.store.pin.Cmdable(ctx, AttemptCacheTelemetryRollupKey())
	if err != nil {
		return AttemptCacheTelemetryRollup{}, err
	}
	return cachetelemetry.LoadRollup(ctx, c)
}

// BackfillAttemptCacheTelemetryRollup seeds the cache-telemetry rollup once from existing attempts.
func (s *attemptIndexStore) BackfillAttemptCacheTelemetryRollup(ctx context.Context, scanLimit int) (AttemptCacheTelemetryRollupMigrationReport, error) {
	scan := func(ctx context.Context, cursor string, limit int) ([]json.RawMessage, string, error) {
		return s.store.Scan(ctx, domain.KindAttempt, cursor, limit)
	}
	return cachetelemetry.BackfillRollup(ctx, s.store.pin.Cmdable, scan, scanLimit, ErrBadInput)
}

const attemptActiveIndexBackfillMarkerVersion = "1"

// AttemptActiveIndexMigrationReport summarizes one idempotent backfill pass for
// the same-slot active attempts secondary index.
type AttemptActiveIndexMigrationReport struct {
	ScannedAttempts  int
	IndexedAttempts  int
	SkippedAttempts  int
	AlreadyCompleted bool
}

// AttemptActiveIndexKey returns the same-slot sorted set "{tenant:ctl-attempt}:idx:active"
// tracking attempt IDs in active states in deterministic lexicographical order.
func AttemptActiveIndexKey() string {
	return "{tenant:ctl-attempt}:idx:active"
}

// AttemptJobNoopIndexKey returns the sentinel key passed to attempt Lua scripts
// when an attempt payload does not carry a job_id.
func AttemptJobNoopIndexKey() string {
	return "{tenant:ctl-attempt}:idx:job:none"
}

// AttemptActiveIndexBackfillCompleteKey returns the same-slot durable completion
// marker for the one-time active attempts index startup backfill.
func AttemptActiveIndexBackfillCompleteKey() string {
	return "{tenant:ctl-attempt}:idx-active-backfill-complete"
}

func attemptActiveFlagFromPayload(payload json.RawMessage) (string, error) {
	var att struct {
		State domain.AttemptState `json:"state"`
	}
	if err := json.Unmarshal(payload, &att); err != nil {
		return "", fmt.Errorf("%w: decode attempt active state: %w", ErrBadInput, err)
	}
	if att.State.IsActive() {
		return "1", nil
	}
	return "0", nil
}

func attemptJobIndexKeyOrNoop(payload json.RawMessage) (string, error) {
	if jobID, ok := extractAttemptJobID(payload); ok {
		jobIdxKey, err := AttemptJobIndexKey(jobID)
		if err != nil {
			return "", fmt.Errorf("%w: %w", ErrBadInput, err)
		}
		return jobIdxKey, nil
	}
	return AttemptJobNoopIndexKey(), nil
}

func (s *attemptIndexStore) createAttemptDoc(ctx context.Context, entKey, idxKey, lifeKey, id string, payload json.RawMessage) error {
	jobIdxKey, err := attemptJobIndexKeyOrNoop(payload)
	if err != nil {
		return err
	}
	isActive, err := attemptActiveFlagFromPayload(payload)
	if err != nil {
		return err
	}
	_, err = s.store.pin.Run(ctx, ControlAttemptCreateLifecycle,
		[]string{entKey, idxKey, lifeKey, jobIdxKey, AttemptActiveIndexKey(), AttemptCacheTelemetryRollupKey()},
		[]any{s.store.nowMs(), id, string(payload), isActive},
		s.store.writePin)
	return translateControl(err)
}

func (s *attemptIndexStore) saveAttemptDoc(ctx context.Context, entKey, idxKey, id string, ifMatch int64, payload json.RawMessage) (int64, error) {
	isActive, err := attemptActiveFlagFromPayload(payload)
	if err != nil {
		return 0, err
	}
	reply, err := s.store.pin.Run(ctx, ControlAttemptSave,
		[]string{entKey, idxKey, AttemptActiveIndexKey(), AttemptCacheTelemetryRollupKey()},
		[]any{s.store.nowMs(), id, ifMatch, string(payload), isActive},
		s.store.writePin)
	if err != nil {
		return 0, translateControl(err)
	}
	return int64Reply(reply)
}

func (s *attemptIndexStore) removeAttemptDoc(ctx context.Context, entKey, idxKey, id string, ifMatch int64) error {
	raw, _, err := s.store.loadDoc(ctx, entKey)
	if err != nil {
		return err
	}
	jobIdxKey, err := attemptJobIndexKeyOrNoop(raw)
	if err != nil {
		return err
	}
	_, err = s.store.pin.Run(ctx, ControlAttemptRemove,
		[]string{entKey, idxKey, jobIdxKey, AttemptActiveIndexKey(), AttemptCacheTelemetryRollupKey()},
		[]any{id, ifMatch},
		s.store.writePin)
	return translateControl(err)
}

func (s *attemptIndexStore) saveAttemptDocWithJournal(ctx context.Context, entKey, idxKey, itemsKey, pendingKey, expiresKey, metaKey, id string, ifMatch int64, payload json.RawMessage, mutationID string, journal json.RawMessage, journalTTL time.Duration, lifecycle string) (int64, error) {
	isActive, err := attemptActiveFlagFromPayload(payload)
	if err != nil {
		return 0, err
	}
	reply, err := s.store.pin.Run(ctx, ControlAttemptSaveJournal,
		[]string{entKey, idxKey, itemsKey, pendingKey, expiresKey, metaKey, AttemptActiveIndexKey(), AttemptCacheTelemetryRollupKey()},
		[]any{s.store.nowMs(), id, ifMatch, string(payload), mutationID, string(journal), journalTTL.Milliseconds(), lifecycle, isActive},
		s.store.writePin)
	if err != nil {
		return 0, translateControl(err)
	}
	return int64Reply(reply)
}

func (s *attemptIndexStore) removeAttemptDocWithJournal(ctx context.Context, entKey, idxKey, itemsKey, pendingKey, expiresKey, metaKey, id string, ifMatch int64, mutationID string, journal json.RawMessage, journalTTL time.Duration, lifecycle string) error {
	raw, _, err := s.store.loadDoc(ctx, entKey)
	if err != nil {
		return err
	}
	jobIdxKey, err := attemptJobIndexKeyOrNoop(raw)
	if err != nil {
		return err
	}
	_, err = s.store.pin.Run(ctx, ControlAttemptRemoveJournal,
		[]string{entKey, idxKey, itemsKey, pendingKey, expiresKey, metaKey, jobIdxKey, AttemptActiveIndexKey(), AttemptCacheTelemetryRollupKey()},
		[]any{id, ifMatch, s.store.nowMs(), mutationID, string(journal), journalTTL.Milliseconds(), lifecycle},
		s.store.writePin)
	return translateControl(err)
}

func filterActiveAttemptBatch(raws, items []json.RawMessage, limit int) (out []json.RawMessage, stale []string, lastActiveID string, hasMore bool, err error) {
	out = items
	for _, raw := range raws {
		var att struct {
			ID    string              `json:"id"`
			State domain.AttemptState `json:"state"`
		}
		if err := json.Unmarshal(raw, &att); err != nil {
			return nil, stale, "", false, fmt.Errorf("redisstore: decode active attempt: %w", err)
		}
		if !att.State.IsActive() {
			if att.ID != "" {
				stale = append(stale, att.ID)
			}
			continue
		}
		if len(out) == limit {
			return out, stale, lastActiveID, true, nil
		}
		out = append(out, raw)
		lastActiveID = att.ID
	}
	return out, stale, lastActiveID, false, nil
}

// PruneActiveAttemptIDs atomically removes stale attempt IDs from
// {tenant:ctl-attempt}:idx:active, skipping any attempt whose live record is
// currently in an active state.
func (s *attemptIndexStore) PruneActiveAttemptIDs(ctx context.Context, attemptIDs ...string) error {
	return pruneControlIndexIDs(ctx, s.store, domain.KindAttempt, AttemptActiveIndexKey(), ControlAttemptActiveIndexPrune, attemptIDs)
}

// ListActiveAttempts returns up to limit active Attempt payloads ordered
// lexicographically after cursor from {tenant:ctl-attempt}:idx:active, verifying
// each loaded attempt is still active and lazily pruning any stale non-active IDs.
func (s *attemptIndexStore) ListActiveAttempts(ctx context.Context, cursor string, limit int) ([]json.RawMessage, string, error) {
	if limit < 1 || limit >= math.MaxInt-1 {
		return nil, "", ErrBadInput
	}
	if cursor != "" {
		if err := checkID("cursor", cursor); err != nil {
			return nil, "", fmt.Errorf("%w: %w", ErrBadInput, err)
		}
	}
	idxKey := AttemptActiveIndexKey()
	keyFor := func(id string) (string, error) {
		return EntitySlotKey(domain.KindAttempt, id)
	}
	items := make([]json.RawMessage, 0, limit)
	cur := cursor
	var lastActiveID string
	for {
		need := limit - len(items) + 1
		raws, next, err := s.store.scanIndex(ctx, idxKey, cur, need, keyFor)
		if err != nil {
			return nil, "", err
		}
		var stale []string
		var batchLastID string
		var hasMore bool
		items, stale, batchLastID, hasMore, err = filterActiveAttemptBatch(raws, items, limit)
		if batchLastID != "" {
			lastActiveID = batchLastID
		}
		if len(stale) > 0 {
			if pruneErr := s.store.PruneActiveAttemptIDs(ctx, stale...); pruneErr != nil {
				if err != nil {
					return nil, "", errors.Join(err, pruneErr)
				}
				return nil, "", pruneErr
			}
		}
		if err != nil {
			return nil, "", err
		}
		if hasMore {
			return items, lastActiveID, nil
		}
		if next == "" {
			return items, "", nil
		}
		cur = next
	}
}

func attemptActiveIndexBackfillCompleted(ctx context.Context, s *EntityStore, key string) (bool, error) {
	c, err := s.pin.Cmdable(ctx, key)
	if err != nil {
		return false, err
	}
	raw, err := c.Get(ctx, key).Result()
	if errors.Is(err, redis.Nil) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("redisstore: read attempt active index backfill completion: %w", err)
	}
	if raw == attemptActiveIndexBackfillMarkerVersion {
		return true, nil
	}
	return false, fmt.Errorf("%w: malformed attempt active index backfill completion marker", ErrBadInput)
}

// BackfillAttemptActiveIndex performs a one-time idempotent startup backfill
// populating {tenant:ctl-attempt}:idx:active from pre-existing active attempts
// and records a durable completion marker in the same slot.
func (s *attemptIndexStore) BackfillAttemptActiveIndex(ctx context.Context, scanLimit int) (AttemptActiveIndexMigrationReport, error) {
	var report AttemptActiveIndexMigrationReport
	if scanLimit < 1 {
		return report, ErrBadInput
	}
	completeKey := AttemptActiveIndexBackfillCompleteKey()
	completed, err := attemptActiveIndexBackfillCompleted(ctx, s.store, completeKey)
	if err != nil {
		return report, err
	}
	if completed {
		report.AlreadyCompleted = true
		return report, nil
	}
	idxKey := AttemptActiveIndexKey()
	idxCmd, err := s.store.pin.Cmdable(ctx, idxKey)
	if err != nil {
		return report, err
	}
	cursor := ""
	for {
		raws, next, err := s.store.Scan(ctx, domain.KindAttempt, cursor, scanLimit)
		if err != nil {
			return report, err
		}
		for _, raw := range raws {
			report.ScannedAttempts++
			var att struct {
				ID    string              `json:"id"`
				State domain.AttemptState `json:"state"`
			}
			if err := json.Unmarshal(raw, &att); err != nil {
				return report, fmt.Errorf("%w: decode attempt during active index backfill: %w", ErrBadInput, err)
			}
			if err := checkID("attempt", att.ID); err != nil {
				return report, fmt.Errorf("%w: invalid attempt id during active index backfill: %w", ErrBadInput, err)
			}
			if !att.State.IsActive() {
				report.SkippedAttempts++
				continue
			}
			if err := idxCmd.ZAdd(ctx, idxKey, redis.Z{Score: 0, Member: att.ID}).Err(); err != nil {
				return report, fmt.Errorf("redisstore: backfill active attempt index %q: %w", idxKey, err)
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
	if err := c.Set(ctx, completeKey, attemptActiveIndexBackfillMarkerVersion, 0).Err(); err != nil {
		return report, fmt.Errorf("redisstore: mark attempt active index backfill complete: %w", err)
	}
	return report, nil
}
