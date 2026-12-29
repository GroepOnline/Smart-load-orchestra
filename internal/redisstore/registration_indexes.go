package redisstore

import (
	"context"
	"fmt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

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
func (s *poolScheduleIndexStore) SyncRegistrationStatusIndex(ctx context.Context, id string, status domain.RegistrationStatus) error {
	return s.store.syncDecisionStatusIndex(ctx, "registration", id, status, RegistrationStatusIndexKey)
}

// ListRegistrationStatusIDs returns up to limit registration IDs from the
// same-slot status secondary index ordered lexicographically after cursor.
func (s *poolScheduleIndexStore) ListRegistrationStatusIDs(ctx context.Context, status domain.RegistrationStatus, cursor string, limit int) ([]string, string, error) {
	if cursor != "" {
		if err := checkID("cursor", cursor); err != nil {
			return nil, "", fmt.Errorf("%w: %w", ErrBadInput, err)
		}
	}
	idxKey, err := RegistrationStatusIndexKey(status)
	if err != nil {
		return nil, "", fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	return s.store.scanLexMembers(ctx, idxKey, cursor, limit)
}

// PruneRegistrationStatusIDs lazily removes stale registration IDs from one
// same-slot status secondary index.
func (s *poolScheduleIndexStore) PruneRegistrationStatusIDs(ctx context.Context, status domain.RegistrationStatus, registrationIDs ...string) error {
	if len(registrationIDs) == 0 {
		return nil
	}
	idxKey, err := RegistrationStatusIndexKey(status)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	return s.store.pruneIndexMembers(ctx, idxKey, registrationIDs...)
}

// LoadRegistrationsBatch loads payload and revision for every registration ID
// in ids using same-slot pipelined HMGet commands, preserving positional order.
// Missing hashes are returned with Found=false instead of aborting the batch.
func (s *poolScheduleIndexStore) LoadRegistrationsBatch(ctx context.Context, ids []string) ([]LoadedEntity, error) {
	return s.store.loadEntitiesBatch(ctx, domain.KindRegistration, ids)
}

// BackfillRegistrationStatusIndexes performs a one-time idempotent backfill
// populating {tenant:ctl-registration}:idx:status:<status> from pre-existing
// registrations and records a durable completion marker in the same slot.
func (s *poolScheduleIndexStore) BackfillRegistrationStatusIndexes(ctx context.Context, scanLimit int) (RegistrationStatusIndexMigrationReport, error) {
	scanned, indexed, already, err := s.store.backfillDecisionStatusIndexes(
		ctx,
		domain.KindRegistration,
		"registration",
		RegistrationStatusBackfillCompleteKey(),
		registrationStatusBackfillMarkerVersion,
		scanLimit,
		RegistrationStatusIndexKey,
	)
	return RegistrationStatusIndexMigrationReport{
		ScannedRegistrations: scanned,
		IndexedRegistrations: indexed,
		AlreadyCompleted:     already,
	}, err
}
