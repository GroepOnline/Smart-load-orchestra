package redisstore

import (
	"context"
	"encoding/json"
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

func (s *EntityStore) syncDecisionStatusIndex(
	ctx context.Context,
	label string,
	id string,
	status domain.DecisionStatus,
	keyFn func(domain.DecisionStatus) (string, error),
) error {
	if err := checkID(label, id); err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	targetKey, err := keyFn(status)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	c, err := s.pin.Cmdable(ctx, targetKey)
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

func (s *EntityStore) decisionStatusBackfillCompleted(ctx context.Context, label, key, markerVersion string) (bool, error) {
	c, err := s.pin.Cmdable(ctx, key)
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

func (s *EntityStore) loadCurrentDecisionStatus(ctx context.Context, kind domain.EntityKind, label, id string) (domain.DecisionStatus, bool, error) {
	raw, _, err := s.Load(ctx, kind, id)
	if errors.Is(err, ErrNotFound) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	var doc struct {
		Status domain.DecisionStatus `json:"status"`
	}
	if decErr := json.Unmarshal(raw, &doc); decErr != nil {
		return "", false, fmt.Errorf("%w: decode current %s during status index backfill: %v", ErrBadInput, label, decErr)
	}
	if !doc.Status.Valid() {
		return "", false, fmt.Errorf("%w: %s %q has invalid status %q", ErrBadInput, label, id, doc.Status)
	}
	return doc.Status, true, nil
}

func (s *EntityStore) backfillDecisionStatusIndexes(
	ctx context.Context,
	kind domain.EntityKind,
	label string,
	completeKey string,
	markerVersion string,
	scanLimit int,
	syncFn func(context.Context, string, domain.DecisionStatus) error,
) (scanned int, indexed int, alreadyCompleted bool, err error) {
	if scanLimit < 1 {
		return 0, 0, false, ErrBadInput
	}
	completed, err := s.decisionStatusBackfillCompleted(ctx, label, completeKey, markerVersion)
	if err != nil {
		return 0, 0, false, err
	}
	if completed {
		return 0, 0, true, nil
	}
	cursor := ""
	for {
		raws, next, scanErr := s.Scan(ctx, kind, cursor, scanLimit)
		if scanErr != nil {
			return scanned, indexed, false, scanErr
		}
		for _, raw := range raws {
			scanned++
			var doc struct {
				ID     string                `json:"id"`
				Status domain.DecisionStatus `json:"status"`
			}
			if decErr := json.Unmarshal(raw, &doc); decErr != nil {
				return scanned, indexed, false, fmt.Errorf("%w: decode %s during status index backfill: %v", ErrBadInput, label, decErr)
			}
			if !doc.Status.Valid() {
				return scanned, indexed, false, fmt.Errorf("%w: %s %q has invalid status %q", ErrBadInput, label, doc.ID, doc.Status)
			}
			currentStatus, found, loadErr := s.loadCurrentDecisionStatus(ctx, kind, label, doc.ID)
			if loadErr != nil {
				return scanned, indexed, false, loadErr
			}
			if !found {
				continue
			}
			if syncErr := syncFn(ctx, doc.ID, currentStatus); syncErr != nil {
				return scanned, indexed, false, syncErr
			}
			indexed++
		}
		if next == "" {
			break
		}
		cursor = next
	}
	c, err := s.pin.Cmdable(ctx, completeKey)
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
func (s *EntityStore) SyncApprovalStatusIndex(ctx context.Context, id string, status domain.ApprovalStatus) error {
	return s.syncDecisionStatusIndex(ctx, "approval", id, status, ApprovalStatusIndexKey)
}

// RemoveApprovalStatusIndex removes one approval ID from every same-slot
// secondary status index in one pipeline round-trip.
func (s *EntityStore) RemoveApprovalStatusIndex(ctx context.Context, id string) error {
	if err := checkID("approval", id); err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	firstKey, err := ApprovalStatusIndexKey(allDecisionStatuses[0])
	if err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	c, err := s.pin.Cmdable(ctx, firstKey)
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

// ListApprovalStatusIDs returns up to limit approval IDs from the same-slot
// status secondary index ordered lexicographically after cursor.
func (s *EntityStore) ListApprovalStatusIDs(ctx context.Context, status domain.ApprovalStatus, cursor string, limit int) ([]string, string, error) {
	if cursor != "" {
		if err := checkID("cursor", cursor); err != nil {
			return nil, "", fmt.Errorf("%w: %w", ErrBadInput, err)
		}
	}
	idxKey, err := ApprovalStatusIndexKey(status)
	if err != nil {
		return nil, "", fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	return s.scanLexMembers(ctx, idxKey, cursor, limit)
}

// PruneApprovalStatusIDs lazily removes stale approval IDs from one same-slot
// status secondary index.
func (s *EntityStore) PruneApprovalStatusIDs(ctx context.Context, status domain.ApprovalStatus, approvalIDs ...string) error {
	if len(approvalIDs) == 0 {
		return nil
	}
	idxKey, err := ApprovalStatusIndexKey(status)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	return s.pruneIndexMembers(ctx, idxKey, approvalIDs...)
}

// BackfillApprovalStatusIndexes performs a one-time idempotent backfill
// populating {tenant:ctl-approval}:idx:status:<status> from pre-existing
// approvals and records a durable completion marker in the same slot.
func (s *EntityStore) BackfillApprovalStatusIndexes(ctx context.Context, scanLimit int) (ApprovalStatusIndexMigrationReport, error) {
	scanned, indexed, already, err := s.backfillDecisionStatusIndexes(
		ctx,
		domain.KindApproval,
		"approval",
		ApprovalStatusBackfillCompleteKey(),
		approvalStatusBackfillMarkerVersion,
		scanLimit,
		s.SyncApprovalStatusIndex,
	)
	return ApprovalStatusIndexMigrationReport{
		ScannedApprovals: scanned,
		IndexedApprovals: indexed,
		AlreadyCompleted: already,
	}, err
}
