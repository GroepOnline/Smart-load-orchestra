package drainindex

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// SystemDrainingIndexMigrationReport summarizes one idempotent backfill pass
// for the same-slot {tenant:ctl-system}:idx:draining secondary index.
type SystemDrainingIndexMigrationReport struct {
	ScannedSystems   int
	IndexedSystems   int
	SkippedSystems   int
	AlreadyCompleted bool
}

// PoolSystemLeasesMigrationReport summarizes one idempotent backfill pass
// populating {pool:<pid>}:sys:<sid>:leases from existing {pool:<pid>}:leases.
type PoolSystemLeasesMigrationReport struct {
	ScannedPools     int
	BackfilledPools  int
	ScannedLeases    int
	IndexedLeases    int
	SkippedLeases    int
	AlreadyCompleted bool
}

// Ops wires Valkey commands, key builders, and sentinel errors from package
// redisstore without creating an import cycle.
type Ops struct {
	Cmdable                  func(ctx context.Context, key string) (redis.Cmdable, error)
	Scan                     func(ctx context.Context, kind domain.EntityKind, cursor string, limit int) ([]json.RawMessage, string, error)
	RunPrune                 func(ctx context.Context, keys []string, args []any) error
	BackfillCompleted        func(ctx context.Context, completeKey string) (bool, error)
	MarkBackfillComplete     func(ctx context.Context, completeKey string) error
	CheckSystemID            func(id string) error
	SystemEntityKey          func(id string) (string, error)
	DrainingIndexKey         func() string
	DrainingBackfillKey      func() string
	PoolLeasesKey            func(poolID string) (string, error)
	PoolSystemLeasesKey      func(poolID, sysID string) (string, error)
	PoolAttemptKey           func(poolID, attID string) (string, error)
	PoolSysLeasesBackfillKey func(poolID string) (string, error)
	ChunkLimit               int
	ErrBadInput              error
}

// SyncSystemDrainingIndex updates "{tenant:ctl-system}:idx:draining" for one
// system. When status is draining with a non-nil drainDeadlineAt, id is added
// with score drainDeadlineAt.UTC().UnixMilli(); otherwise id is removed.
func SyncSystemDrainingIndex(ctx context.Context, ops Ops, id string, status domain.SystemStatus, drainDeadlineAt *time.Time) error {
	if err := ops.CheckSystemID(id); err != nil {
		return fmt.Errorf("%w: %w", ops.ErrBadInput, err)
	}
	idxKey := ops.DrainingIndexKey()
	c, err := ops.Cmdable(ctx, idxKey)
	if err != nil {
		return err
	}
	if status == domain.SystemDraining && drainDeadlineAt != nil {
		score := float64(drainDeadlineAt.UTC().UnixMilli())
		if err := c.ZAdd(ctx, idxKey, redis.Z{Score: score, Member: id}).Err(); err != nil {
			return fmt.Errorf("redisstore: upsert draining system index %q: %w", id, err)
		}
		return nil
	}
	if err := c.ZRem(ctx, idxKey, id).Err(); err != nil && !errors.Is(err, redis.Nil) {
		return fmt.Errorf("redisstore: remove draining system index %q: %w", id, err)
	}
	return nil
}

// ListDueDrainingSystemIDs returns up to limit system IDs from
// "{tenant:ctl-system}:idx:draining" whose drain deadline is <= now.UTC().UnixMilli().
func ListDueDrainingSystemIDs(ctx context.Context, ops Ops, now time.Time, offset, limit int) ([]string, error) {
	if offset < 0 || limit < 1 {
		return nil, fmt.Errorf("%w: draining system list offset/limit invalid", ops.ErrBadInput)
	}
	idxKey := ops.DrainingIndexKey()
	c, err := ops.Cmdable(ctx, idxKey)
	if err != nil {
		return nil, err
	}
	ids, err := c.ZRangeByScore(ctx, idxKey, &redis.ZRangeBy{
		Min:    "-inf",
		Max:    strconv.FormatInt(now.UTC().UnixMilli(), 10),
		Offset: int64(offset),
		Count:  int64(limit),
	}).Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		return nil, fmt.Errorf("redisstore: list due draining systems: %w", err)
	}
	if len(ids) > limit {
		ids = ids[:limit]
	}
	return ids, nil
}

// PruneSystemDrainingIDs atomically removes stale system IDs from
// "{tenant:ctl-system}:idx:draining".
func PruneSystemDrainingIDs(ctx context.Context, ops Ops, systemIDs ...string) error {
	if len(systemIDs) == 0 {
		return nil
	}
	idxKey := ops.DrainingIndexKey()
	chunkLimit := max(ops.ChunkLimit, 1)
	for start := 0; start < len(systemIDs); start += chunkLimit {
		end := min(start+chunkLimit, len(systemIDs))
		chunk := systemIDs[start:end]
		keys := make([]string, 0, 1+len(chunk))
		args := make([]any, 0, len(chunk))
		keys = append(keys, idxKey)
		for _, id := range chunk {
			entKey, keyErr := ops.SystemEntityKey(id)
			if keyErr != nil {
				return fmt.Errorf("%w: %w", ops.ErrBadInput, keyErr)
			}
			keys = append(keys, entKey)
			args = append(args, id)
		}
		if err := ops.RunPrune(ctx, keys, args); err != nil {
			return err
		}
	}
	return nil
}

// SystemDrainingIndexBackfillCompleted reports whether the durable completion
// marker "{tenant:ctl-system}:idx-draining-backfill-complete" has been written.
func SystemDrainingIndexBackfillCompleted(ctx context.Context, ops Ops, ready *atomic.Bool) (bool, error) {
	if ready != nil && ready.Load() {
		return true, nil
	}
	completed, err := ops.BackfillCompleted(ctx, ops.DrainingBackfillKey())
	if err != nil {
		return false, err
	}
	if completed && ready != nil {
		ready.Store(true)
	}
	return completed, nil
}

// BackfillSystemDrainingIndex performs a one-time idempotent startup backfill
// populating "{tenant:ctl-system}:idx:draining" from pre-existing draining systems.
func BackfillSystemDrainingIndex(ctx context.Context, ops Ops, ready *atomic.Bool, scanLimit int) (SystemDrainingIndexMigrationReport, error) {
	var report SystemDrainingIndexMigrationReport
	if scanLimit < 1 {
		return report, ops.ErrBadInput
	}
	completeKey := ops.DrainingBackfillKey()
	completed, err := ops.BackfillCompleted(ctx, completeKey)
	if err != nil {
		return report, err
	}
	if completed {
		if ready != nil {
			ready.Store(true)
		}
		report.AlreadyCompleted = true
		return report, nil
	}
	for cursor := ""; ; {
		raws, next, scanErr := ops.Scan(ctx, domain.KindSystem, cursor, scanLimit)
		if scanErr != nil {
			return report, scanErr
		}
		if err := backfillSystemDrainingPage(ctx, ops, raws, &report); err != nil {
			return report, err
		}
		if next == "" {
			break
		}
		cursor = next
	}
	if err := ops.MarkBackfillComplete(ctx, completeKey); err != nil {
		return report, err
	}
	if ready != nil {
		ready.Store(true)
	}
	return report, nil
}

func backfillSystemDrainingPage(ctx context.Context, ops Ops, raws []json.RawMessage, report *SystemDrainingIndexMigrationReport) error {
	for _, raw := range raws {
		report.ScannedSystems++
		var sys domain.System
		if decErr := json.Unmarshal(raw, &sys); decErr != nil || sys.ID == "" {
			report.SkippedSystems++
			continue
		}
		if sys.Status == domain.SystemDraining && sys.DrainDeadlineAt != nil {
			if syncErr := SyncSystemDrainingIndex(ctx, ops, sys.ID, sys.Status, sys.DrainDeadlineAt); syncErr != nil {
				return syncErr
			}
			report.IndexedSystems++
		}
	}
	return nil
}

// BackfillPoolSystemLeasesIndex performs an idempotent startup backfill for one
// pool, populating "{pool:<pid>}:sys:<sid>:leases" from "{pool:<pid>}:leases".
func BackfillPoolSystemLeasesIndex(ctx context.Context, ops Ops, poolID string, scanLimit int) (PoolSystemLeasesMigrationReport, error) {
	var report PoolSystemLeasesMigrationReport
	if scanLimit < 1 {
		return report, ops.ErrBadInput
	}
	completeKey, err := ops.PoolSysLeasesBackfillKey(poolID)
	if err != nil {
		return report, fmt.Errorf("%w: %w", ops.ErrBadInput, err)
	}
	leasesKey, err := ops.PoolLeasesKey(poolID)
	if err != nil {
		return report, fmt.Errorf("%w: %w", ops.ErrBadInput, err)
	}
	completed, err := ops.BackfillCompleted(ctx, completeKey)
	if err != nil {
		return report, err
	}
	if completed {
		report.AlreadyCompleted = true
		return report, nil
	}
	c, err := ops.Cmdable(ctx, leasesKey)
	if err != nil {
		return report, err
	}
	if err := backfillPoolLeasesPages(ctx, ops, c, poolID, leasesKey, scanLimit, &report); err != nil {
		return report, err
	}
	if err := ops.MarkBackfillComplete(ctx, completeKey); err != nil {
		return report, err
	}
	report.BackfilledPools = 1
	return report, nil
}

func backfillPoolLeasesPages(ctx context.Context, ops Ops, c redis.Cmdable, poolID, leasesKey string, scanLimit int, report *PoolSystemLeasesMigrationReport) error {
	var offset int64
	for {
		entries, err := c.ZRangeArgsWithScores(ctx, redis.ZRangeArgs{
			Key: leasesKey, Start: "-inf", Stop: "+inf", ByScore: true, Offset: offset, Count: int64(scanLimit),
		}).Result()
		if err != nil && !errors.Is(err, redis.Nil) {
			return fmt.Errorf("redisstore: scan pool %q leases for backfill: %w", poolID, err)
		}
		if len(entries) == 0 {
			return nil
		}
		if err := backfillPoolLeasesPage(ctx, ops, c, poolID, entries, report); err != nil {
			return err
		}
		if len(entries) < scanLimit {
			return nil
		}
		offset += int64(len(entries))
	}
}

func backfillPoolLeasesPage(ctx context.Context, ops Ops, c redis.Cmdable, poolID string, entries []redis.Z, report *PoolSystemLeasesMigrationReport) error {
	pipe := c.Pipeline()
	cmds := make([]*redis.StringCmd, len(entries))
	aids := make([]string, len(entries))
	queued := 0
	for i, z := range entries {
		report.ScannedLeases++
		aid, ok := z.Member.(string)
		if !ok {
			report.SkippedLeases++
			continue
		}
		attKey, err := ops.PoolAttemptKey(poolID, aid)
		if err != nil {
			report.SkippedLeases++
			continue
		}
		aids[i] = aid
		cmds[i] = pipe.HGet(ctx, attKey, "sys")
		queued++
	}
	if queued == 0 {
		return nil
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return fmt.Errorf("redisstore: read attempt holders for pool %q backfill: %w", poolID, err)
	}
	writePipe := c.Pipeline()
	writes := 0
	for i, cmd := range cmds {
		if cmd == nil {
			continue
		}
		sysID, err := cmd.Result()
		if err != nil || sysID == "" {
			report.SkippedLeases++
			continue
		}
		sysLeasesKey, keyErr := ops.PoolSystemLeasesKey(poolID, sysID)
		if keyErr != nil {
			report.SkippedLeases++
			continue
		}
		writePipe.ZAdd(ctx, sysLeasesKey, redis.Z{Score: entries[i].Score, Member: aids[i]})
		writes++
	}
	if writes == 0 {
		return nil
	}
	if _, err := writePipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return fmt.Errorf("redisstore: write per-system leases for pool %q backfill: %w", poolID, err)
	}
	report.IndexedLeases += writes
	return nil
}

// BackfillPoolSystemLeasesIndexes scans all configured pools and runs
// BackfillPoolSystemLeasesIndex for each pool.
func BackfillPoolSystemLeasesIndexes(ctx context.Context, ops Ops, scanLimit int) (PoolSystemLeasesMigrationReport, error) {
	var total PoolSystemLeasesMigrationReport
	if scanLimit < 1 {
		return total, ops.ErrBadInput
	}
	allCompleted := true
	cursor := ""
	for {
		raws, next, scanErr := ops.Scan(ctx, domain.KindPool, cursor, scanLimit)
		if scanErr != nil {
			return total, scanErr
		}
		for _, raw := range raws {
			var pool struct {
				ID string `json:"id"`
			}
			if err := json.Unmarshal(raw, &pool); err != nil || pool.ID == "" {
				continue
			}
			total.ScannedPools++
			sub, err := BackfillPoolSystemLeasesIndex(ctx, ops, pool.ID, scanLimit)
			if err != nil {
				return total, err
			}
			total.BackfilledPools += sub.BackfilledPools
			total.ScannedLeases += sub.ScannedLeases
			total.IndexedLeases += sub.IndexedLeases
			total.SkippedLeases += sub.SkippedLeases
			if !sub.AlreadyCompleted {
				allCompleted = false
			}
		}
		if next == "" {
			break
		}
		cursor = next
	}
	total.AlreadyCompleted = allCompleted
	return total, nil
}
