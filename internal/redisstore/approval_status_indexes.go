package redisstore

import (
	"context"
	"errors"
	"fmt"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

var allDecisionStatuses = [...]domain.DecisionStatus{
	domain.DecisionPending,
	domain.DecisionApproved,
	domain.DecisionRejected,
}

const approvalStatusBackfillMarkerVersion = "1"

// ApprovalStatusIndexMigrationReport summarizes one idempotent backfill pass
// for the same-slot approval status secondary indexes.
type ApprovalStatusIndexMigrationReport struct {
	ScannedApprovals int
	IndexedApprovals int
	AlreadyCompleted bool
}

// ApprovalStatusIndexKey returns the same-slot per-status sorted set
// "{tenant:ctl-approval}:idx:status:<status>".
func ApprovalStatusIndexKey(status domain.ApprovalStatus) (string, error) {
	if !status.Valid() {
		return "", fmt.Errorf("%w: invalid approval status %q", ErrKey, status)
	}
	base, err := TenantKey("ctl-" + string(domain.KindApproval))
	if err != nil {
		return "", err
	}
	return base + ":idx:status:" + string(status), nil
}

// ApprovalStatusBackfillCompleteKey returns the same-slot durable completion
// marker for the one-time approval status index backfill.
func ApprovalStatusBackfillCompleteKey() string {
	return "{tenant:ctl-approval}:idx-status-backfill-complete"
}

func (s *approvalIndexStore) syncDecisionStatusIndex(ctx context.Context, label, id string, status domain.DecisionStatus, keyFn func(domain.DecisionStatus) (string, error)) error {
	if err := checkID(label, id); err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	targetKey, err := keyFn(status)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	c, err := s.store.pin.Cmdable(ctx, targetKey)
	if err != nil {
		return err
	}
	pipe := c.Pipeline()
	pipe.ZAdd(ctx, targetKey, redis.Z{Score: 0, Member: id})
	for _, other := range allDecisionStatuses {
		if other == status {
			continue
		}
		otherKey, keyErr := keyFn(other)
		if keyErr != nil {
			return fmt.Errorf("%w: %w", ErrBadInput, keyErr)
		}
		pipe.ZRem(ctx, otherKey, id)
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return fmt.Errorf("redisstore: sync %s status index %q: %w", label, id, err)
	}
	return nil
}

func (s *approvalIndexStore) decisionStatusBackfillCompleted(ctx context.Context, label, key, markerVersion string) (bool, error) {
	c, err := s.store.pin.Cmdable(ctx, key)
	if err != nil {
		return false, err
	}
	raw, err := c.Get(ctx, key).Result()
	if errors.Is(err, redis.Nil) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("redisstore: read %s status index backfill completion: %w", label, err)
	}
	if raw == markerVersion {
		return true, nil
	}
	return false, fmt.Errorf("%w: malformed %s status index backfill completion marker", ErrBadInput, label)
}

func decisionStatusIndexKeys(keyFn func(domain.DecisionStatus) (string, error)) ([3]string, error) {
	var keys [3]string
	for i, status := range allDecisionStatuses {
		key, err := keyFn(status)
		if err != nil {
			return keys, fmt.Errorf("%w: %w", ErrBadInput, err)
		}
		keys[i] = key
	}
	return keys, nil
}

func (s *approvalIndexStore) backfillDecisionStatusIndexBatch(ctx context.Context, kind domain.EntityKind, label string, statusKeys [3]string, ids []string) (int, error) {
	keys := make([]string, 0, len(statusKeys)+len(ids))
	keys = append(keys, statusKeys[:]...)
	args := make([]any, 0, len(ids))
	for _, id := range ids {
		entKey, err := EntitySlotKey(kind, id)
		if err != nil {
			return 0, fmt.Errorf("%w: %w", ErrBadInput, err)
		}
		keys = append(keys, entKey)
		args = append(args, id)
	}
	reply, err := s.store.pin.Run(ctx, ControlDecisionStatusIndexBackfillBatch, keys, args, s.store.writePin)
	if err != nil {
		return 0, translateControl(err)
	}
	n, ok := reply.(int64)
	if !ok || n < 0 {
		return 0, fmt.Errorf("redisstore: malformed %s status index backfill batch reply %T", label, reply)
	}
	return int(n), nil
}

func (s *approvalIndexStore) backfillDecisionStatusIndexes(ctx context.Context, kind domain.EntityKind, label, completeKey, markerVersion string, scanLimit int, keyFn func(domain.DecisionStatus) (string, error)) (scanned int, indexed int, alreadyCompleted bool, err error) {
	if scanLimit < 1 {
		return 0, 0, false, ErrBadInput
	}
	completed, err := s.store.decisionStatusBackfillCompleted(ctx, label, completeKey, markerVersion)
	if err != nil {
		return 0, 0, false, err
	}
	if completed {
		return 0, 0, true, nil
	}
	statusKeys, err := decisionStatusIndexKeys(keyFn)
	if err != nil {
		return 0, 0, false, err
	}
	idxKey, err := EntityIndexKey(kind)
	if err != nil {
		return 0, 0, false, err
	}
	cursor := ""
	for {
		ids, next, scanErr := s.store.scanLexMembers(ctx, idxKey, cursor, scanLimit)
		if scanErr != nil {
			return scanned, indexed, false, scanErr
		}
		scanned += len(ids)
		for start := 0; start < len(ids); start += maxJobBatchLoadChunk {
			end := min(start+maxJobBatchLoadChunk, len(ids))
			batchIndexed, batchErr := s.store.backfillDecisionStatusIndexBatch(ctx, kind, label, statusKeys, ids[start:end])
			if batchErr != nil {
				return scanned, indexed, false, batchErr
			}
			indexed += batchIndexed
		}
		if next == "" {
			break
		}
		cursor = next
	}
	c, err := s.store.pin.Cmdable(ctx, completeKey)
	if err != nil {
		return scanned, indexed, false, err
	}
	if err := c.Set(ctx, completeKey, markerVersion, 0).Err(); err != nil {
		return scanned, indexed, false, fmt.Errorf("redisstore: mark %s status index backfill complete: %w", label, err)
	}
	return scanned, indexed, false, nil
}

// SyncApprovalStatusIndex updates the same-slot secondary status indexes for
// one approval, adding id to status and removing it from the other status
// indexes in one pipeline round-trip.
func (s *approvalIndexStore) SyncApprovalStatusIndex(ctx context.Context, id string, status domain.ApprovalStatus) error {
	return s.store.syncDecisionStatusIndex(ctx, "approval", id, status, ApprovalStatusIndexKey)
}

// RemoveApprovalStatusIndex removes one approval ID from every same-slot
// secondary status index in one pipeline round-trip.
func (s *approvalIndexStore) RemoveApprovalStatusIndex(ctx context.Context, id string) error {
	if err := checkID("approval", id); err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	firstKey, err := ApprovalStatusIndexKey(allDecisionStatuses[0])
	if err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	c, err := s.store.pin.Cmdable(ctx, firstKey)
	if err != nil {
		return err
	}
	pipe := c.Pipeline()
	for _, status := range allDecisionStatuses {
		key, keyErr := ApprovalStatusIndexKey(status)
		if keyErr != nil {
			return fmt.Errorf("%w: %w", ErrBadInput, keyErr)
		}
		pipe.ZRem(ctx, key, id)
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return fmt.Errorf("redisstore: remove approval status index %q: %w", id, err)
	}
	return nil
}

// ApprovalStatusIndexCardinality returns the O(1) cardinality (ZCARD) of the
// same-slot approval status secondary index for status.
func (s *approvalIndexStore) ApprovalStatusIndexCardinality(ctx context.Context, status domain.ApprovalStatus) (int64, error) {
	idxKey, err := ApprovalStatusIndexKey(status)
	if err != nil {
		return 0, fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	c, err := s.store.pin.Cmdable(ctx, idxKey)
	if err != nil {
		return 0, err
	}
	n, err := c.ZCard(ctx, idxKey).Result()
	if err != nil {
		return 0, fmt.Errorf("redisstore: approval status cardinality %q: %w", idxKey, err)
	}
	return n, nil
}

// ListApprovalStatusIDs returns up to limit approval IDs from the same-slot
// status secondary index ordered lexicographically after cursor.
func (s *approvalIndexStore) ListApprovalStatusIDs(ctx context.Context, status domain.ApprovalStatus, cursor string, limit int) ([]string, string, error) {
	if cursor != "" {
		if err := checkID("cursor", cursor); err != nil {
			return nil, "", fmt.Errorf("%w: %w", ErrBadInput, err)
		}
	}
	idxKey, err := ApprovalStatusIndexKey(status)
	if err != nil {
		return nil, "", fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	return s.store.scanLexMembers(ctx, idxKey, cursor, limit)
}

// PruneApprovalStatusIDs lazily removes stale approval IDs from one same-slot
// status secondary index.
func (s *approvalIndexStore) PruneApprovalStatusIDs(ctx context.Context, status domain.ApprovalStatus, approvalIDs ...string) error {
	if len(approvalIDs) == 0 {
		return nil
	}
	idxKey, err := ApprovalStatusIndexKey(status)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	return s.store.pruneIndexMembers(ctx, idxKey, approvalIDs...)
}

// BackfillApprovalStatusIndexes performs a one-time idempotent backfill
// populating {tenant:ctl-approval}:idx:status:<status> from pre-existing
// approvals and records a durable completion marker in the same slot.
func (s *approvalIndexStore) BackfillApprovalStatusIndexes(ctx context.Context, scanLimit int) (ApprovalStatusIndexMigrationReport, error) {
	scanned, indexed, already, err := s.store.backfillDecisionStatusIndexes(
		ctx,
		domain.KindApproval,
		"approval",
		ApprovalStatusBackfillCompleteKey(),
		approvalStatusBackfillMarkerVersion,
		scanLimit,
		ApprovalStatusIndexKey,
	)
	return ApprovalStatusIndexMigrationReport{
		ScannedApprovals: scanned,
		IndexedApprovals: indexed,
		AlreadyCompleted: already,
	}, err
}
