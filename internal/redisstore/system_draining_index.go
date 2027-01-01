package redisstore

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

//go:embed lua/control_system_draining_index_backfill_entry.lua
var controlSystemDrainingIndexBackfillEntryLua string

//go:embed lua/control_system_draining_index_prune.lua
var controlSystemDrainingIndexPruneLua string

var (
	// ControlSystemDrainingIndexBackfillEntry atomically rechecks a System's live
	// draining status and deadline before backfilling {tenant:ctl-system}:idx:draining.
	ControlSystemDrainingIndexBackfillEntry = newScript(
		"control_system_draining_index_backfill_entry",
		composeLua(controlSystemDrainingIndexBackfillEntryLua, luaLibStripSuffix),
	)
	// ControlSystemDrainingIndexPrune atomically removes stale System IDs from
	// {tenant:ctl-system}:idx:draining unless the live System is still draining
	// with a deadline.
	ControlSystemDrainingIndexPrune = newScript(
		"control_system_draining_index_prune",
		composeLua(controlSystemDrainingIndexPruneLua, luaLibStripSuffix),
	)
)

// SystemDrainingIndexMigrationReport summarizes one idempotent backfill pass
// for the same-slot draining systems secondary index.
type SystemDrainingIndexMigrationReport struct {
	ScannedSystems   int
	IndexedSystems   int
	SkippedSystems   int
	AlreadyCompleted bool
}

// SyncSystemDrainingIndex updates {tenant:ctl-system}:idx:draining for one
// system: adding/updating id -> drain_deadline_ms when status is SystemDraining
// with a non-nil DrainDeadlineAt, and removing id on all other statuses or
// when DrainDeadlineAt is nil.
func (s *systemDrainingIndexStore) SyncSystemDrainingIndex(ctx context.Context, id string, status domain.SystemStatus, drainDeadlineAt *time.Time) error {
	if err := checkID("system", id); err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	idxKey := SystemDrainingIndexKey()
	c, err := s.store.pin.Cmdable(ctx, idxKey)
	if err != nil {
		return err
	}
	if status == domain.SystemDraining && drainDeadlineAt != nil {
		score := float64(drainDeadlineAt.UTC().UnixMilli())
		if err := c.ZAdd(ctx, idxKey, redis.Z{Score: score, Member: id}).Err(); err != nil {
			return fmt.Errorf("redisstore: sync system draining index %q: %w", id, err)
		}
		return nil
	}
	if err := c.ZRem(ctx, idxKey, id).Err(); err != nil && !errors.Is(err, redis.Nil) {
		return fmt.Errorf("redisstore: remove system draining index %q: %w", id, err)
	}
	return nil
}

// IsSystemDrainingIndexReady reports whether the one-time draining system index
// startup backfill completion marker is present and valid.
func (s *systemDrainingIndexStore) IsSystemDrainingIndexReady(ctx context.Context) (bool, error) {
	return poolIndexBackfillCompleted(ctx, s.store, SystemDrainingIndexBackfillCompleteKey())
}

// ListDueDrainingSystemIDs returns up to limit draining system IDs from
// {tenant:ctl-system}:idx:draining whose drain_deadline_ms <= now.UnixMilli(),
// starting at offset.
func (s *systemDrainingIndexStore) ListDueDrainingSystemIDs(ctx context.Context, now time.Time, offset int64, limit int) ([]string, error) {
	if offset < 0 || limit < 1 {
		return nil, ErrBadInput
	}
	idxKey := SystemDrainingIndexKey()
	c, err := s.store.pin.Cmdable(ctx, idxKey)
	if err != nil {
		return nil, err
	}
	ids, err := c.ZRangeArgs(ctx, redis.ZRangeArgs{
		Key:     idxKey,
		Start:   "-inf",
		Stop:    strconv.FormatInt(now.UTC().UnixMilli(), 10),
		ByScore: true,
		Offset:  offset,
		Count:   int64(limit),
	}).Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		return nil, fmt.Errorf("redisstore: list due draining systems: %w", err)
	}
	return ids, nil
}

func pruneControlIndexIDs(ctx context.Context, store *EntityStore, kind domain.EntityKind, idxKey string, script *Script, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	for start := 0; start < len(ids); start += maxJobBatchLoadChunk {
		end := min(start+maxJobBatchLoadChunk, len(ids))
		chunk := ids[start:end]
		keys := make([]string, 0, 1+len(chunk))
		args := make([]any, 0, len(chunk))
		keys = append(keys, idxKey)
		for _, id := range chunk {
			entKey, keyErr := EntitySlotKey(kind, id)
			if keyErr != nil {
				return fmt.Errorf("%w: %w", ErrBadInput, keyErr)
			}
			keys = append(keys, entKey)
			args = append(args, id)
		}
		if _, err := store.pin.Run(ctx, script, keys, args, store.writePin); err != nil {
			return translateControl(err)
		}
	}
	return nil
}

// PruneDrainingSystemIDs atomically removes stale system IDs from
// {tenant:ctl-system}:idx:draining, skipping any system whose live record is
// currently draining with a drain deadline.
func (s *systemDrainingIndexStore) PruneDrainingSystemIDs(ctx context.Context, systemIDs ...string) error {
	return pruneControlIndexIDs(ctx, s.store, domain.KindSystem, SystemDrainingIndexKey(), ControlSystemDrainingIndexPrune, systemIDs)
}

type drainingIndexBackfillTarget struct {
	id           string
	entKey       string
	deadlineText string
	deadlineMs   int64
}

func resolveDrainingIndexBackfillTarget(raw json.RawMessage) (drainingIndexBackfillTarget, bool, bool) {
	var rec struct {
		ID              string              `json:"id"`
		Status          domain.SystemStatus `json:"status"`
		DrainDeadlineAt string              `json:"drain_deadline_at"`
	}
	if err := json.Unmarshal(raw, &rec); err != nil || rec.ID == "" {
		return drainingIndexBackfillTarget{}, false, true
	}
	if rec.Status != domain.SystemDraining || rec.DrainDeadlineAt == "" {
		return drainingIndexBackfillTarget{}, false, false
	}
	parsed, err := time.Parse(time.RFC3339Nano, rec.DrainDeadlineAt)
	if err != nil {
		return drainingIndexBackfillTarget{}, false, true
	}
	entKey, err := EntitySlotKey(domain.KindSystem, rec.ID)
	if err != nil {
		return drainingIndexBackfillTarget{}, false, true
	}
	return drainingIndexBackfillTarget{
		id:           rec.ID,
		entKey:       entKey,
		deadlineText: rec.DrainDeadlineAt,
		deadlineMs:   parsed.UTC().UnixMilli(),
	}, true, false
}

func (s *systemDrainingIndexStore) backfillOneDrainingSystemEntry(ctx context.Context, raw json.RawMessage) (indexed, skipped bool, err error) {
	curRaw := raw
	const maxAttempts = 3
	idxKey := SystemDrainingIndexKey()
	var lastID string
	for attempt := range maxAttempts {
		target, shouldIndex, malformed := resolveDrainingIndexBackfillTarget(curRaw)
		if malformed {
			return false, true, nil
		}
		if !shouldIndex {
			return false, false, nil
		}
		lastID = target.id
		reply, runErr := s.store.pin.Run(
			ctx,
			ControlSystemDrainingIndexBackfillEntry,
			[]string{target.entKey, idxKey},
			[]any{target.id, target.deadlineText, target.deadlineMs},
			s.store.writePin,
		)
		if runErr != nil {
			return false, false, translateControl(runErr)
		}
		code, ok := reply.(int64)
		if !ok {
			return false, false, fmt.Errorf("redisstore: malformed draining index backfill reply %T", reply)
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
				return false, false, fmt.Errorf("%w: system %s changed drain deadline concurrently during backfill after %d attempts", ErrRevisionMismatch, lastID, maxAttempts)
			}
			reloaded, _, loadErr := s.store.Load(ctx, domain.KindSystem, target.id)
			if errors.Is(loadErr, ErrNotFound) {
				return false, false, nil
			}
			if loadErr != nil {
				return false, false, loadErr
			}
			curRaw = reloaded
		default:
			return false, false, fmt.Errorf("redisstore: unexpected draining index backfill reply code %d", code)
		}
	}
	return false, false, fmt.Errorf("%w: system %s changed drain deadline concurrently during backfill after %d attempts", ErrRevisionMismatch, lastID, maxAttempts)
}

// BackfillSystemDrainingIndex performs a one-time idempotent startup backfill
// populating {tenant:ctl-system}:idx:draining from pre-existing draining
// systems with a DrainDeadlineAt and records a durable completion marker in
// {tenant:ctl-system}:idx-draining-backfill-complete.
func (s *systemDrainingIndexStore) BackfillSystemDrainingIndex(ctx context.Context, scanLimit int) (SystemDrainingIndexMigrationReport, error) {
	var report SystemDrainingIndexMigrationReport
	if scanLimit < 1 {
		return report, ErrBadInput
	}
	completeKey := SystemDrainingIndexBackfillCompleteKey()
	completed, err := poolIndexBackfillCompleted(ctx, s.store, completeKey)
	if err != nil {
		return report, err
	}
	if completed {
		report.AlreadyCompleted = true
		return report, nil
	}
	cursor := ""
	for {
		raws, next, scanErr := s.store.Scan(ctx, domain.KindSystem, cursor, scanLimit)
		if scanErr != nil {
			return report, scanErr
		}
		for _, raw := range raws {
			report.ScannedSystems++
			didIndex, didSkip, entryErr := s.backfillOneDrainingSystemEntry(ctx, raw)
			if entryErr != nil {
				return report, entryErr
			}
			if didIndex {
				report.IndexedSystems++
			}
			if didSkip {
				report.SkippedSystems++
			}
		}
		if next == "" {
			break
		}
		cursor = next
	}
	if err := markPoolIndexBackfillComplete(ctx, s.store, completeKey); err != nil {
		return report, err
	}
	return report, nil
}
