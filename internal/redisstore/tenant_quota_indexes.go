package redisstore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

const tenantQuotaIndexBackfillMarkerVersion = "1"

// TenantQuotaTenantIndexKey returns the same-slot per-tenant sorted set
// "{tenant:ctl-tenant-quota}:idx:tenant:<sha256>" tracking quota IDs for tenantID.
func TenantQuotaTenantIndexKey(tenantID string) (string, error) {
	if tenantID == "" {
		return "", fmt.Errorf("%w: empty tenant id for tenant quota index", ErrKey)
	}
	base, err := TenantKey("ctl-" + string(domain.KindTenantQuota))
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256([]byte("tenant\x00" + tenantID))
	return base + ":idx:tenant:" + hex.EncodeToString(sum[:]), nil
}

// TenantQuotaTenantIndexBackfillCompleteKey returns the same-slot durable
// completion marker for the one-time tenant quota index startup backfill.
func TenantQuotaTenantIndexBackfillCompleteKey() string {
	return "{tenant:ctl-tenant-quota}:idx-tenant-backfill-complete"
}

// TenantQuotaIndexMigrationReport summarizes one idempotent backfill pass for
// the same-slot tenant quota secondary index.
type TenantQuotaIndexMigrationReport struct {
	Scanned          int
	Indexed          int
	Skipped          int
	AlreadyCompleted bool
}

// tenantQuotaIndexNoneSuffix marks the absent side of a same-slot tenant
// index transition (e.g. a quota being created or deleted without a move).
const tenantQuotaIndexNoneSuffix = ":idx:tenant:none"

// tenantQuotaIndexBase returns the shared {tag} prefix of a tenant index key.
func tenantQuotaIndexBase(key string) (string, error) {
	idx := strings.Index(key, ":idx:tenant:")
	if idx <= 0 {
		return "", fmt.Errorf("%w: malformed tenant quota index key %q", ErrBadInput, key)
	}
	return key[:idx], nil
}

// SyncTenantQuotaTenantIndex atomically moves one quota between the
// same-slot tenant quota secondary indexes for prevTenantID and
// nextTenantID via one write-pinned Lua script, so concurrent readers never
// observe the quota missing from both indexes, and a crash between the two
// updates cannot occur.
func (s *tenantQuotaIndexStore) SyncTenantQuotaTenantIndex(ctx context.Context, id, prevTenantID, nextTenantID string) error {
	if err := checkID("tenant-quota", id); err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	if prevTenantID == "" && nextTenantID == "" {
		return fmt.Errorf("%w: empty prev and next tenant id for tenant quota %q", ErrBadInput, id)
	}
	var prevKey, nextKey string
	var err error
	if prevTenantID != "" {
		prevKey, err = TenantQuotaTenantIndexKey(prevTenantID)
		if err != nil {
			return fmt.Errorf("%w: %w", ErrBadInput, err)
		}
	}
	if nextTenantID != "" {
		nextKey, err = TenantQuotaTenantIndexKey(nextTenantID)
		if err != nil {
			return fmt.Errorf("%w: %w", ErrBadInput, err)
		}
	}
	var base string
	for _, k := range []string{prevKey, nextKey} {
		if k == "" {
			continue
		}
		base, err = tenantQuotaIndexBase(k)
		if err != nil {
			return err
		}
		break
	}
	if prevKey == "" {
		prevKey = base + tenantQuotaIndexNoneSuffix
	}
	if nextKey == "" {
		nextKey = base + tenantQuotaIndexNoneSuffix
	}
	if _, err := s.store.pin.Run(ctx, ControlTenantQuotaIndexSync, []string{prevKey, nextKey}, []any{id}, s.store.writePin); err != nil {
		return translateControl(err)
	}
	return nil
}

// ListTenantQuotaIDs returns up to limit tenant quota IDs from the same-slot
// tenant secondary index ordered lexicographically after cursor.
func (s *tenantQuotaIndexStore) ListTenantQuotaIDs(ctx context.Context, tenantID, cursor string, limit int) ([]string, string, error) {
	if cursor != "" {
		if err := checkID("cursor", cursor); err != nil {
			return nil, "", fmt.Errorf("%w: %w", ErrBadInput, err)
		}
	}
	idxKey, err := TenantQuotaTenantIndexKey(tenantID)
	if err != nil {
		return nil, "", fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	return s.store.scanLexMembers(ctx, idxKey, cursor, limit)
}

// LoadTenantQuotasBatch loads payload and revision for every tenant quota ID in
// ids using same-slot pipelined HMGet commands bounded by maxJobBatchLoadChunk,
// preserving positional order. Missing hashes return Found=false.
func (s *tenantQuotaIndexStore) LoadTenantQuotasBatch(ctx context.Context, ids []string) ([]LoadedEntity, error) {
	return s.store.loadEntitiesBatch(ctx, domain.KindTenantQuota, ids)
}

// PruneTenantQuotaIDs atomically removes stale tenant quota IDs from one
// same-slot tenant secondary index, skipping any quota whose live record
// currently belongs to tenantID.
func (s *tenantQuotaIndexStore) PruneTenantQuotaIDs(ctx context.Context, tenantID string, quotaIDs ...string) error {
	if len(quotaIDs) == 0 {
		return nil
	}
	idxKey, err := TenantQuotaTenantIndexKey(tenantID)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	for start := 0; start < len(quotaIDs); start += maxJobBatchLoadChunk {
		end := min(start+maxJobBatchLoadChunk, len(quotaIDs))
		chunk := quotaIDs[start:end]
		keys := make([]string, 0, 1+len(chunk))
		args := make([]any, 0, 1+len(chunk))
		keys = append(keys, idxKey)
		args = append(args, tenantID)
		for _, id := range chunk {
			entKey, keyErr := EntitySlotKey(domain.KindTenantQuota, id)
			if keyErr != nil {
				return fmt.Errorf("%w: %w", ErrBadInput, keyErr)
			}
			keys = append(keys, entKey)
			args = append(args, id)
		}
		if _, err := s.store.pin.Run(ctx, ControlTenantQuotaIndexPrune, keys, args, s.store.writePin); err != nil {
			return translateControl(err)
		}
	}
	return nil
}

func tenantQuotaIndexBackfillCompleted(ctx context.Context, s *EntityStore, key string) (bool, error) {
	c, err := s.pin.Cmdable(ctx, key)
	if err != nil {
		return false, err
	}
	raw, err := c.Get(ctx, key).Result()
	if errors.Is(err, redis.Nil) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("redisstore: read tenant quota index backfill completion %q: %w", key, err)
	}
	if raw == tenantQuotaIndexBackfillMarkerVersion {
		return true, nil
	}
	return false, fmt.Errorf("%w: malformed tenant quota index backfill completion marker %q", ErrBadInput, key)
}

func markTenantQuotaIndexBackfillComplete(ctx context.Context, s *EntityStore, key string) error {
	if _, err := s.pin.Run(ctx, ControlTenantQuotaIndexBackfillComplete, []string{key}, nil, s.writePin); err != nil {
		return translateControl(err)
	}
	return nil
}

const (
	tenantQuotaBackfillDeleted int64 = 0
	tenantQuotaBackfillIndexed int64 = 1
	tenantQuotaBackfillRetry   int64 = 2
	tenantQuotaBackfillSkipped int64 = 3
)

type tenantQuotaBackfillTarget struct {
	id       string
	tenantID string
	entKey   string
	idxKey   string
}

func resolveTenantQuotaBackfillTarget(raw json.RawMessage) (tenantQuotaBackfillTarget, bool) {
	var rec struct {
		ID       string `json:"id"`
		TenantID string `json:"tenant_id"`
	}
	if err := json.Unmarshal(raw, &rec); err != nil {
		return tenantQuotaBackfillTarget{}, false
	}
	if rec.ID == "" || rec.TenantID == "" {
		return tenantQuotaBackfillTarget{}, false
	}
	entKey, err := EntitySlotKey(domain.KindTenantQuota, rec.ID)
	if err != nil {
		return tenantQuotaBackfillTarget{}, false
	}
	idxKey, err := TenantQuotaTenantIndexKey(rec.TenantID)
	if err != nil {
		return tenantQuotaBackfillTarget{}, false
	}
	return tenantQuotaBackfillTarget{
		id:       rec.ID,
		tenantID: rec.TenantID,
		entKey:   entKey,
		idxKey:   idxKey,
	}, true
}

func (s *tenantQuotaIndexStore) runTenantQuotaBackfillAttempt(
	ctx context.Context,
	target tenantQuotaBackfillTarget,
) (int64, error) {
	reply, err := s.store.pin.Run(
		ctx,
		ControlTenantQuotaIndexBackfillEntry,
		[]string{target.entKey, target.idxKey},
		[]any{target.id, target.tenantID},
		s.store.writePin,
	)
	if err != nil {
		return 0, translateControl(err)
	}
	code, ok := reply.(int64)
	if !ok {
		return 0, fmt.Errorf("redisstore: malformed tenant quota index backfill reply %T", reply)
	}
	return code, nil
}

func (s *tenantQuotaIndexStore) backfillOneTenantQuotaIndexEntry(
	ctx context.Context,
	raw json.RawMessage,
) (indexed, skipped bool, err error) {
	curRaw := raw
	const maxAttempts = 3
	var lastID string
	for attempt := 0; attempt < maxAttempts; attempt++ {
		target, ok := resolveTenantQuotaBackfillTarget(curRaw)
		if !ok {
			return false, true, nil
		}
		lastID = target.id
		code, runErr := s.store.runTenantQuotaBackfillAttempt(ctx, target)
		if runErr != nil {
			return false, false, runErr
		}
		switch code {
		case tenantQuotaBackfillDeleted:
			return false, false, nil
		case tenantQuotaBackfillIndexed:
			return true, false, nil
		case tenantQuotaBackfillSkipped:
			return false, true, nil
		case tenantQuotaBackfillRetry:
			if attempt+1 == maxAttempts {
				return false, false, fmt.Errorf("%w: tenant-quota %s changed tenant concurrently during tenant quota index backfill after %d attempts", ErrRevisionMismatch, lastID, maxAttempts)
			}
			reloaded, _, loadErr := s.store.Load(ctx, domain.KindTenantQuota, target.id)
			if errors.Is(loadErr, ErrNotFound) {
				return false, false, nil
			}
			if loadErr != nil {
				return false, false, loadErr
			}
			curRaw = reloaded
		default:
			return false, false, fmt.Errorf("redisstore: unexpected tenant quota index backfill reply code %d", code)
		}
	}
	return false, false, fmt.Errorf("%w: tenant-quota %s changed tenant concurrently during tenant quota index backfill after %d attempts", ErrRevisionMismatch, lastID, maxAttempts)
}

// BackfillTenantQuotaIndexes performs a one-time idempotent startup backfill
// populating {tenant:ctl-tenant-quota}:idx:tenant:<sha256> from pre-existing
// TenantQuota entities and records a durable completion marker in the
// {tenant:ctl-tenant-quota} hash slot.
func (s *tenantQuotaIndexStore) BackfillTenantQuotaIndexes(ctx context.Context, scanLimit int) (TenantQuotaIndexMigrationReport, error) {
	var report TenantQuotaIndexMigrationReport
	if scanLimit < 1 {
		return report, ErrBadInput
	}
	completeKey := TenantQuotaTenantIndexBackfillCompleteKey()
	completed, err := tenantQuotaIndexBackfillCompleted(ctx, s.store, completeKey)
	if err != nil {
		return report, err
	}
	if completed {
		report.AlreadyCompleted = true
		return report, nil
	}
	cursor := ""
	for {
		raws, next, scanErr := s.store.Scan(ctx, domain.KindTenantQuota, cursor, scanLimit)
		if scanErr != nil {
			return report, scanErr
		}
		for _, raw := range raws {
			report.Scanned++
			didIndex, didSkip, entryErr := s.store.backfillOneTenantQuotaIndexEntry(ctx, raw)
			if entryErr != nil {
				return report, entryErr
			}
			if didIndex {
				report.Indexed++
			}
			if didSkip {
				report.Skipped++
			}
		}
		if next == "" {
			break
		}
		cursor = next
	}
	if err := markTenantQuotaIndexBackfillComplete(ctx, s.store, completeKey); err != nil {
		return report, err
	}
	return report, nil
}
