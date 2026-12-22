package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

const poolIndexBackfillMarkerVersion = "1"

// PoolIndexMigrationReport summarizes one idempotent backfill pass for the
// same-slot system and rule pool secondary indexes.
type PoolIndexMigrationReport struct {
	ScannedSystems   int
	IndexedSystems   int
	ScannedRules     int
	IndexedRules     int
	AlreadyCompleted bool
}

func (s *EntityStore) syncPoolIndex(
	ctx context.Context,
	entityKind string,
	id, prevPoolID, nextPoolID string,
	keyFn func(string) (string, error),
) error {
	if err := checkID(entityKind, id); err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	if prevPoolID == "" && nextPoolID == "" {
		return fmt.Errorf("%w: empty prev and next pool id for %s %q", ErrBadInput, entityKind, id)
	}
	var prevKey, nextKey string
	var err error
	if prevPoolID != "" {
		prevKey, err = keyFn(prevPoolID)
		if err != nil {
			return fmt.Errorf("%w: %w", ErrBadInput, err)
		}
	}
	if nextPoolID != "" {
		nextKey, err = keyFn(nextPoolID)
		if err != nil {
			return fmt.Errorf("%w: %w", ErrBadInput, err)
		}
	}
	anchorKey := nextKey
	if anchorKey == "" {
		anchorKey = prevKey
	}
	c, err := s.pin.Cmdable(ctx, anchorKey)
	if err != nil {
		return err
	}
	pipe := c.Pipeline()
	if prevKey != "" && prevKey != nextKey {
		pipe.ZRem(ctx, prevKey, id)
	}
	if nextKey != "" {
		pipe.ZAdd(ctx, nextKey, redis.Z{Score: 0, Member: id})
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return fmt.Errorf("redisstore: sync %s pool index %q: %w", entityKind, id, err)
	}
	return nil
}

// SyncSystemPoolIndex updates the same-slot system pool secondary indexes for
// one system in a single pipeline round-trip, removing id from prevPoolID (when
// set and different from nextPoolID) and adding id to nextPoolID (when set).
func (s *EntityStore) SyncSystemPoolIndex(ctx context.Context, id, prevPoolID, nextPoolID string) error {
	return s.syncPoolIndex(ctx, "system", id, prevPoolID, nextPoolID, SystemPoolIndexKey)
}

// ListSystemPoolIDs returns up to limit system IDs from the same-slot pool
// secondary index ordered lexicographically after cursor.
func (s *EntityStore) ListSystemPoolIDs(ctx context.Context, poolID, cursor string, limit int) ([]string, string, error) {
	if cursor != "" {
		if err := checkID("cursor", cursor); err != nil {
			return nil, "", fmt.Errorf("%w: %w", ErrBadInput, err)
		}
	}
	idxKey, err := SystemPoolIndexKey(poolID)
	if err != nil {
		return nil, "", fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	return s.scanLexMembers(ctx, idxKey, cursor, limit)
}

// PruneSystemPoolIDs lazily removes stale system IDs from one same-slot pool
// secondary index.
func (s *EntityStore) PruneSystemPoolIDs(ctx context.Context, poolID string, systemIDs ...string) error {
	if len(systemIDs) == 0 {
		return nil
	}
	idxKey, err := SystemPoolIndexKey(poolID)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	return s.pruneIndexMembers(ctx, idxKey, systemIDs...)
}

// LoadSystemsBatch loads payload and revision for every system ID in ids using
// same-slot pipelined HMGet commands bounded by maxJobBatchLoadChunk,
// preserving positional order. Missing hashes return Found=false.
func (s *EntityStore) LoadSystemsBatch(ctx context.Context, ids []string) ([]LoadedEntity, error) {
	return s.loadEntitiesBatch(ctx, domain.KindSystem, ids)
}

// SyncRulePoolIndex updates the same-slot rule pool secondary indexes for one
// rule in a single pipeline round-trip, removing id from prevPoolID (when set
// and different from nextPoolID) and adding id to nextPoolID (when set).
func (s *EntityStore) SyncRulePoolIndex(ctx context.Context, id, prevPoolID, nextPoolID string) error {
	return s.syncPoolIndex(ctx, "rule", id, prevPoolID, nextPoolID, RulePoolIndexKey)
}

// ListRulePoolIDs returns up to limit rule IDs from the same-slot pool
// secondary index ordered lexicographically after cursor.
func (s *EntityStore) ListRulePoolIDs(ctx context.Context, poolID, cursor string, limit int) ([]string, string, error) {
	if cursor != "" {
		if err := checkID("cursor", cursor); err != nil {
			return nil, "", fmt.Errorf("%w: %w", ErrBadInput, err)
		}
	}
	idxKey, err := RulePoolIndexKey(poolID)
	if err != nil {
		return nil, "", fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	return s.scanLexMembers(ctx, idxKey, cursor, limit)
}

// PruneRulePoolIDs lazily removes stale rule IDs from one same-slot pool
// secondary index.
func (s *EntityStore) PruneRulePoolIDs(ctx context.Context, poolID string, ruleIDs ...string) error {
	if len(ruleIDs) == 0 {
		return nil
	}
	idxKey, err := RulePoolIndexKey(poolID)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	return s.pruneIndexMembers(ctx, idxKey, ruleIDs...)
}

// LoadRulesBatch loads payload and revision for every rule ID in ids using
// same-slot pipelined HMGet commands bounded by maxJobBatchLoadChunk,
// preserving positional order. Missing hashes return Found=false.
func (s *EntityStore) LoadRulesBatch(ctx context.Context, ids []string) ([]LoadedEntity, error) {
	return s.loadEntitiesBatch(ctx, domain.KindRule, ids)
}

func poolIndexBackfillCompleted(ctx context.Context, s *EntityStore, key string) (bool, error) {
	c, err := s.pin.Cmdable(ctx, key)
	if err != nil {
		return false, err
	}
	raw, err := c.Get(ctx, key).Result()
	if errors.Is(err, redis.Nil) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("redisstore: read pool index backfill completion %q: %w", key, err)
	}
	if raw == poolIndexBackfillMarkerVersion {
		return true, nil
	}
	return false, fmt.Errorf("%w: malformed pool index backfill completion marker %q", ErrBadInput, key)
}

func markPoolIndexBackfillComplete(ctx context.Context, s *EntityStore, key string) error {
	c, err := s.pin.Cmdable(ctx, key)
	if err != nil {
		return err
	}
	if err := c.Set(ctx, key, poolIndexBackfillMarkerVersion, 0).Err(); err != nil {
		return fmt.Errorf("redisstore: mark pool index backfill complete %q: %w", key, err)
	}
	return nil
}

func (s *EntityStore) backfillKindPoolIndexes(
	ctx context.Context,
	kind domain.EntityKind,
	completeKey string,
	scanLimit int,
	syncFn func(ctx context.Context, id, prevPoolID, nextPoolID string) error,
) (scanned, indexed int, alreadyCompleted bool, err error) {
	completed, err := poolIndexBackfillCompleted(ctx, s, completeKey)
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
			var rec struct {
				ID     string `json:"id"`
				PoolID string `json:"pool_id"`
			}
			if decErr := json.Unmarshal(raw, &rec); decErr != nil {
				return scanned, indexed, false, fmt.Errorf("%w: decode %s during pool index backfill: %v", ErrBadInput, kind, decErr)
			}
			if rec.ID == "" || rec.PoolID == "" {
				return scanned, indexed, false, fmt.Errorf("%w: %s %q missing id or pool_id during pool index backfill", ErrBadInput, kind, rec.ID)
			}
			if syncErr := syncFn(ctx, rec.ID, "", rec.PoolID); syncErr != nil {
				return scanned, indexed, false, syncErr
			}
			indexed++
		}
		if next == "" {
			break
		}
		cursor = next
	}
	if err := markPoolIndexBackfillComplete(ctx, s, completeKey); err != nil {
		return scanned, indexed, false, err
	}
	return scanned, indexed, false, nil
}

// BackfillPoolIndexes performs a one-time idempotent startup backfill
// populating {tenant:ctl-system}:idx:pool:<poolID> and
// {tenant:ctl-rule}:idx:pool:<poolID> from pre-existing entities and records
// durable completion markers in each entity kind slot.
func (s *EntityStore) BackfillPoolIndexes(ctx context.Context, scanLimit int) (PoolIndexMigrationReport, error) {
	var report PoolIndexMigrationReport
	if scanLimit < 1 {
		return report, ErrBadInput
	}
	sysScanned, sysIndexed, sysDone, err := s.backfillKindPoolIndexes(
		ctx, domain.KindSystem, SystemPoolIndexBackfillCompleteKey(), scanLimit, s.SyncSystemPoolIndex,
	)
	report.ScannedSystems = sysScanned
	report.IndexedSystems = sysIndexed
	if err != nil {
		return report, err
	}
	ruleScanned, ruleIndexed, ruleDone, err := s.backfillKindPoolIndexes(
		ctx, domain.KindRule, RulePoolIndexBackfillCompleteKey(), scanLimit, s.SyncRulePoolIndex,
	)
	report.ScannedRules = ruleScanned
	report.IndexedRules = ruleIndexed
	if err != nil {
		return report, err
	}
	report.AlreadyCompleted = sysDone && ruleDone
	return report, nil
}
