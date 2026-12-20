package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

var allRegistrationStatuses = [...]domain.RegistrationStatus{
	domain.RegistrationPending,
	domain.RegistrationApproved,
	domain.RegistrationRejected,
}

const registrationStatusBackfillMarkerVersion = "1"

// RegistrationStatusIndexMigrationReport summarizes one idempotent backfill
// pass for the same-slot registration status secondary indexes.
type RegistrationStatusIndexMigrationReport struct {
	ScannedRegistrations int
	IndexedRegistrations int
	AlreadyCompleted     bool
}

// SyncRegistrationStatusIndex updates the same-slot secondary status indexes
// for one registration, adding id to status and removing it from the other
// status indexes in one pipeline round-trip.
func (s *EntityStore) SyncRegistrationStatusIndex(ctx context.Context, id string, status domain.RegistrationStatus) error {
	if err := checkID("registration", id); err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	targetKey, err := RegistrationStatusIndexKey(status)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	c, err := s.pin.Cmdable(ctx, targetKey)
	if err != nil {
		return err
	}
	pipe := c.Pipeline()
	pipe.ZAdd(ctx, targetKey, redis.Z{Score: 0, Member: id})
	for _, other := range allRegistrationStatuses {
		if other == status {
			continue
		}
		otherKey, keyErr := RegistrationStatusIndexKey(other)
		if keyErr != nil {
			return fmt.Errorf("%w: %w", ErrBadInput, keyErr)
		}
		pipe.ZRem(ctx, otherKey, id)
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return fmt.Errorf("redisstore: sync registration status index %q: %w", id, err)
	}
	return nil
}

// ListRegistrationStatusIDs returns up to limit registration IDs from the
// same-slot status secondary index ordered lexicographically after cursor.
func (s *EntityStore) ListRegistrationStatusIDs(ctx context.Context, status domain.RegistrationStatus, cursor string, limit int) ([]string, string, error) {
	if cursor != "" {
		if err := checkID("cursor", cursor); err != nil {
			return nil, "", fmt.Errorf("%w: %w", ErrBadInput, err)
		}
	}
	idxKey, err := RegistrationStatusIndexKey(status)
	if err != nil {
		return nil, "", fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	return s.scanLexMembers(ctx, idxKey, cursor, limit)
}

// PruneRegistrationStatusIDs lazily removes stale registration IDs from one
// same-slot status secondary index.
func (s *EntityStore) PruneRegistrationStatusIDs(ctx context.Context, status domain.RegistrationStatus, registrationIDs ...string) error {
	if len(registrationIDs) == 0 {
		return nil
	}
	idxKey, err := RegistrationStatusIndexKey(status)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	return s.pruneIndexMembers(ctx, idxKey, registrationIDs...)
}

// LoadRegistrationsBatch loads payload and revision for every registration ID
// in ids using same-slot pipelined HMGet commands, preserving positional order.
// Missing hashes are returned with Found=false instead of aborting the batch.
func (s *EntityStore) LoadRegistrationsBatch(ctx context.Context, ids []string) ([]LoadedEntity, error) {
	return s.loadEntitiesBatch(ctx, domain.KindRegistration, ids)
}

func registrationStatusBackfillCompleted(ctx context.Context, s *EntityStore, key string) (bool, error) {
	c, err := s.pin.Cmdable(ctx, key)
	if err != nil {
		return false, err
	}
	raw, err := c.Get(ctx, key).Result()
	if errors.Is(err, redis.Nil) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("redisstore: read registration status index backfill completion: %w", err)
	}
	if raw == registrationStatusBackfillMarkerVersion {
		return true, nil
	}
	return false, fmt.Errorf("%w: malformed registration status index backfill completion marker", ErrBadInput)
}

// BackfillRegistrationStatusIndexes performs a one-time idempotent backfill
// populating {tenant:ctl-registration}:idx:status:<status> from pre-existing
// registrations and records a durable completion marker in the same slot.
func (s *EntityStore) BackfillRegistrationStatusIndexes(ctx context.Context, scanLimit int) (RegistrationStatusIndexMigrationReport, error) {
	var report RegistrationStatusIndexMigrationReport
	if scanLimit < 1 {
		return report, ErrBadInput
	}
	completeKey := RegistrationStatusBackfillCompleteKey()
	completed, err := registrationStatusBackfillCompleted(ctx, s, completeKey)
	if err != nil {
		return report, err
	}
	if completed {
		report.AlreadyCompleted = true
		return report, nil
	}
	cursor := ""
	for {
		raws, next, err := s.Scan(ctx, domain.KindRegistration, cursor, scanLimit)
		if err != nil {
			return report, err
		}
		for _, raw := range raws {
			report.ScannedRegistrations++
			var reg domain.Registration
			if err := json.Unmarshal(raw, &reg); err != nil {
				return report, fmt.Errorf("%w: decode registration during status index backfill: %v", ErrBadInput, err)
			}
			if !reg.Status.Valid() {
				return report, fmt.Errorf("%w: registration %q has invalid status %q", ErrBadInput, reg.ID, reg.Status)
			}
			if err := s.SyncRegistrationStatusIndex(ctx, reg.ID, reg.Status); err != nil {
				return report, err
			}
			report.IndexedRegistrations++
		}
		if next == "" {
			break
		}
		cursor = next
	}
	c, err := s.pin.Cmdable(ctx, completeKey)
	if err != nil {
		return report, err
	}
	if err := c.Set(ctx, completeKey, registrationStatusBackfillMarkerVersion, 0).Err(); err != nil {
		return report, fmt.Errorf("redisstore: mark registration status index backfill complete: %w", err)
	}
	return report, nil
}
