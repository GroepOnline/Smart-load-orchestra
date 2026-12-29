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
	SkippedSystems   int
	ScannedRules     int
	IndexedRules     int
	SkippedRules     int
	AlreadyCompleted bool
}

func (s *poolScheduleIndexStore) syncPoolIndex(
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
	c, err := s.store.pin.Cmdable(ctx, anchorKey)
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
func (s *poolScheduleIndexStore) SyncSystemPoolIndex(ctx context.Context, id, prevPoolID, nextPoolID string) error {
	return s.store.syncPoolIndex(ctx, "system", id, prevPoolID, nextPoolID, SystemPoolIndexKey)
}

// ListSystemPoolIDs returns up to limit system IDs from the same-slot pool
// secondary index ordered lexicographically after cursor.
func (s *poolScheduleIndexStore) ListSystemPoolIDs(ctx context.Context, poolID, cursor string, limit int) ([]string, string, error) {
	if cursor != "" {
		if err := checkID("cursor", cursor); err != nil {
			return nil, "", fmt.Errorf("%w: %w", ErrBadInput, err)
		}
	}
	idxKey, err := SystemPoolIndexKey(poolID)
	if err != nil {
		return nil, "", fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	return s.store.scanLexMembers(ctx, idxKey, cursor, limit)
}

func (s *poolScheduleIndexStore) prunePoolIndex(
	ctx context.Context,
	kind domain.EntityKind,
	poolID string,
	keyFn func(string) (string, error),
	ids ...string,
) error {
	if len(ids) == 0 {
		return nil
	}
	idxKey, err := keyFn(poolID)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	for start := 0; start < len(ids); start += maxJobBatchLoadChunk {
		end := min(start+maxJobBatchLoadChunk, len(ids))
		chunk := ids[start:end]
		keys := make([]string, 0, 1+len(chunk))
		args := make([]any, 0, 1+len(chunk))
		keys = append(keys, idxKey)
		args = append(args, poolID)
		for _, id := range chunk {
			entKey, keyErr := EntitySlotKey(kind, id)
			if keyErr != nil {
				return fmt.Errorf("%w: %w", ErrBadInput, keyErr)
			}
			keys = append(keys, entKey)
			args = append(args, id)
		}
		if _, err := s.store.pin.Run(ctx, ControlPoolIndexPrune, keys, args, s.store.writePin); err != nil {
			return translateControl(err)
		}
	}
	return nil
}

// PruneSystemPoolIDs atomically removes stale system IDs from one same-slot
// pool secondary index, skipping any system whose live record currently
// belongs to poolID.
func (s *poolScheduleIndexStore) PruneSystemPoolIDs(ctx context.Context, poolID string, systemIDs ...string) error {
	return s.store.prunePoolIndex(ctx, domain.KindSystem, poolID, SystemPoolIndexKey, systemIDs...)
}

// LoadSystemsBatch loads payload and revision for every system ID in ids using
// same-slot pipelined HMGet commands bounded by maxJobBatchLoadChunk,
// preserving positional order. Missing hashes return Found=false.
func (s *poolScheduleIndexStore) LoadSystemsBatch(ctx context.Context, ids []string) ([]LoadedEntity, error) {
	return s.store.loadEntitiesBatch(ctx, domain.KindSystem, ids)
}

// SyncRulePoolIndex updates the same-slot rule pool secondary indexes for one
// rule in a single pipeline round-trip, removing id from prevPoolID (when set
// and different from nextPoolID) and adding id to nextPoolID (when set).
func (s *poolScheduleIndexStore) SyncRulePoolIndex(ctx context.Context, id, prevPoolID, nextPoolID string) error {
	return s.store.syncPoolIndex(ctx, "rule", id, prevPoolID, nextPoolID, RulePoolIndexKey)
}

// ListRulePoolIDs returns up to limit rule IDs from the same-slot pool
// secondary index ordered lexicographically after cursor.
func (s *poolScheduleIndexStore) ListRulePoolIDs(ctx context.Context, poolID, cursor string, limit int) ([]string, string, error) {
	if cursor != "" {
		if err := checkID("cursor", cursor); err != nil {
			return nil, "", fmt.Errorf("%w: %w", ErrBadInput, err)
		}
	}
	idxKey, err := RulePoolIndexKey(poolID)
	if err != nil {
		return nil, "", fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	return s.store.scanLexMembers(ctx, idxKey, cursor, limit)
}

// PruneRulePoolIDs atomically removes stale rule IDs from one same-slot pool
// secondary index, skipping any rule whose live record currently belongs to
// poolID.
func (s *poolScheduleIndexStore) PruneRulePoolIDs(ctx context.Context, poolID string, ruleIDs ...string) error {
	return s.store.prunePoolIndex(ctx, domain.KindRule, poolID, RulePoolIndexKey, ruleIDs...)
}

// LoadRulesBatch loads payload and revision for every rule ID in ids using
// same-slot pipelined HMGet commands bounded by maxJobBatchLoadChunk,
// preserving positional order. Missing hashes return Found=false.
func (s *poolScheduleIndexStore) LoadRulesBatch(ctx context.Context, ids []string) ([]LoadedEntity, error) {
	return s.store.loadEntitiesBatch(ctx, domain.KindRule, ids)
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

const (
	poolIndexBackfillDeleted int64 = 0
	poolIndexBackfillIndexed int64 = 1
	poolIndexBackfillRetry   int64 = 2
	poolIndexBackfillSkipped int64 = 3
)

type poolIndexBackfillTarget struct {
	id     string
	poolID string
	entKey string
	idxKey string
}

func resolvePoolIndexBackfillTarget(
	kind domain.EntityKind,
	raw json.RawMessage,
	keyFn func(string) (string, error),
) (poolIndexBackfillTarget, bool) {
	var rec struct {
		ID     string `json:"id"`
		PoolID string `json:"pool_id"`
	}
	if err := json.Unmarshal(raw, &rec); err != nil {
		return poolIndexBackfillTarget{}, false
	}
	if rec.ID == "" || rec.PoolID == "" {
		return poolIndexBackfillTarget{}, false
	}
	entKey, err := EntitySlotKey(kind, rec.ID)
	if err != nil {
		return poolIndexBackfillTarget{}, false
	}
	idxKey, err := keyFn(rec.PoolID)
	if err != nil {
		return poolIndexBackfillTarget{}, false
	}
	return poolIndexBackfillTarget{
		id:     rec.ID,
		poolID: rec.PoolID,
		entKey: entKey,
		idxKey: idxKey,
	}, true
}

func (s *poolScheduleIndexStore) runPoolIndexBackfillAttempt(
	ctx context.Context,
	target poolIndexBackfillTarget,
) (int64, error) {
	reply, err := s.store.pin.Run(
		ctx,
		ControlPoolIndexBackfillEntry,
		[]string{target.entKey, target.idxKey},
		[]any{target.id, target.poolID},
		s.store.writePin,
	)
	if err != nil {
		return 0, translateControl(err)
	}
	code, ok := reply.(int64)
	if !ok {
		return 0, fmt.Errorf("redisstore: malformed pool index backfill reply %T", reply)
	}
	return code, nil
}

func (s *poolScheduleIndexStore) backfillOnePoolIndexEntry(
	ctx context.Context,
	kind domain.EntityKind,
	raw json.RawMessage,
	keyFn func(string) (string, error),
) (indexed, skipped bool, err error) {
	curRaw := raw
	const maxAttempts = 3
	var lastID string
	for attempt := 0; attempt < maxAttempts; attempt++ {
		target, ok := resolvePoolIndexBackfillTarget(kind, curRaw, keyFn)
		if !ok {
			return false, true, nil
		}
		lastID = target.id
		code, runErr := s.store.runPoolIndexBackfillAttempt(ctx, target)
		if runErr != nil {
			return false, false, runErr
		}
		switch code {
		case poolIndexBackfillDeleted:
			return false, false, nil
		case poolIndexBackfillIndexed:
			return true, false, nil
		case poolIndexBackfillSkipped:
			return false, true, nil
		case poolIndexBackfillRetry:
			if attempt+1 == maxAttempts {
				return false, false, fmt.Errorf("%w: %s %s changed pool concurrently during pool index backfill after %d attempts", ErrRevisionMismatch, kind, lastID, maxAttempts)
			}
			reloaded, _, loadErr := s.store.Load(ctx, kind, target.id)
			if errors.Is(loadErr, ErrNotFound) {
				return false, false, nil
			}
			if loadErr != nil {
				return false, false, loadErr
			}
			curRaw = reloaded
		default:
			return false, false, fmt.Errorf("redisstore: unexpected pool index backfill reply code %d", code)
		}
	}
	return false, false, fmt.Errorf("%w: %s %s changed pool concurrently during pool index backfill after %d attempts", ErrRevisionMismatch, kind, lastID, maxAttempts)
}

func (s *poolScheduleIndexStore) backfillKindPoolIndexes(
	ctx context.Context,
	kind domain.EntityKind,
	completeKey string,
	scanLimit int,
	keyFn func(string) (string, error),
) (scanned, indexed, skipped int, alreadyCompleted bool, err error) {
	completed, err := poolIndexBackfillCompleted(ctx, s.store, completeKey)
	if err != nil {
		return 0, 0, 0, false, err
	}
	if completed {
		return 0, 0, 0, true, nil
	}
	cursor := ""
	for {
		raws, next, scanErr := s.store.Scan(ctx, kind, cursor, scanLimit)
		if scanErr != nil {
			return scanned, indexed, skipped, false, scanErr
		}
		for _, raw := range raws {
			scanned++
			didIndex, didSkip, entryErr := s.store.backfillOnePoolIndexEntry(ctx, kind, raw, keyFn)
			if entryErr != nil {
				return scanned, indexed, skipped, false, entryErr
			}
			if didIndex {
				indexed++
			}
			if didSkip {
				skipped++
			}
		}
		if next == "" {
			break
		}
		cursor = next
	}
	if err := markPoolIndexBackfillComplete(ctx, s.store, completeKey); err != nil {
		return scanned, indexed, skipped, false, err
	}
	return scanned, indexed, skipped, false, nil
}

// BackfillPoolIndexes performs a one-time idempotent startup backfill
// populating {tenant:ctl-system}:idx:pool:<poolID> and
// {tenant:ctl-rule}:idx:pool:<poolID> from pre-existing entities and records
// durable completion markers in each entity kind slot.
func (s *poolScheduleIndexStore) BackfillPoolIndexes(ctx context.Context, scanLimit int) (PoolIndexMigrationReport, error) {
	var report PoolIndexMigrationReport
	if scanLimit < 1 {
		return report, ErrBadInput
	}
	sysScanned, sysIndexed, sysSkipped, sysDone, err := s.store.backfillKindPoolIndexes(
		ctx, domain.KindSystem, SystemPoolIndexBackfillCompleteKey(), scanLimit, SystemPoolIndexKey,
	)
	report.ScannedSystems = sysScanned
	report.IndexedSystems = sysIndexed
	report.SkippedSystems = sysSkipped
	if err != nil {
		return report, err
	}
	ruleScanned, ruleIndexed, ruleSkipped, ruleDone, err := s.store.backfillKindPoolIndexes(
		ctx, domain.KindRule, RulePoolIndexBackfillCompleteKey(), scanLimit, RulePoolIndexKey,
	)
	report.ScannedRules = ruleScanned
	report.IndexedRules = ruleIndexed
	report.SkippedRules = ruleSkipped
	if err != nil {
		return report, err
	}
	report.AlreadyCompleted = sysDone && ruleDone
	return report, nil
}
