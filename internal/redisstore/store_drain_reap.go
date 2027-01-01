package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

const poolSystemLeasesBackfillMarkerVersion = "1"

// PoolSystemLeasesMigrationReport summarizes one idempotent backfill pass for
// a pool's per-system active leases secondary indexes.
type PoolSystemLeasesMigrationReport struct {
	ScannedLeases    int
	IndexedLeases    int
	SkippedLeases    int
	AlreadyCompleted bool
}

// ReapDrainingSystemLeases fences active leases held by a draining system in
// poolID regardless of each lease's remaining TTL. Claimed and running
// attempts advance to a fresh fence generation in state "reconciling" with
// drain_reaped=1; offered attempts settle as cancelled with evicted (or
// cancelled when user cancellation was already requested).
func (s *Store) ReapDrainingSystemLeases(ctx context.Context, poolID, sysID string, batch int, pin Pin) ([]string, error) {
	if batch < 1 {
		return nil, ErrBadInput
	}
	ctr, leases, actions, sysKey, sysLeasesKey, err := drainReapKeys(poolID, sysID)
	if err != nil {
		return nil, err
	}
	slots, ok := s.pin.(SlotClientProvider)
	if !ok || slots == nil {
		return nil, fmt.Errorf("redisstore: durability pin does not support slot client reads")
	}
	c, err := slots.Cmdable(ctx, leases)
	if err != nil {
		return nil, err
	}
	indexedReady, err := s.isPoolSystemLeasesReady(ctx, c, poolID)
	if err != nil {
		return nil, err
	}
	var candidates []string
	if indexedReady {
		candidates, err = findSystemLeaseCandidates(ctx, c, sysLeasesKey, batch)
	} else {
		candidates, err = findSystemLeaseCandidatesLegacy(ctx, c, poolID, leases, sysID, batch)
	}
	if err != nil {
		return nil, err
	}
	if len(candidates) == 0 {
		return []string{}, nil
	}
	keys, args := buildDrainReapScriptArgs(poolID, sysID, s.nowMs(), ctr, leases, actions, sysKey, sysLeasesKey, candidates)
	if len(keys) == 5 {
		return []string{}, nil
	}
	reply, err := s.pin.Run(ctx, ReapDrainingSystemLeases, keys, args, pin)
	if err != nil {
		return nil, translate(err)
	}
	return decodeDrainReapReply(reply)
}

func (s *Store) isPoolSystemLeasesReady(ctx context.Context, c redis.Cmdable, poolID string) (bool, error) {
	if _, ready := s.sysLeasesReady.Load(poolID); ready {
		return true, nil
	}
	completeKey, err := PoolSystemLeasesBackfillCompleteKey(poolID)
	if err != nil {
		return false, err
	}
	raw, err := c.Get(ctx, completeKey).Result()
	if errors.Is(err, redis.Nil) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("redisstore: read pool system leases backfill completion %q: %w", completeKey, err)
	}
	if raw == poolSystemLeasesBackfillMarkerVersion {
		s.sysLeasesReady.Store(poolID, struct{}{})
		return true, nil
	}
	return false, fmt.Errorf("%w: malformed pool system leases backfill completion marker %q", ErrBadInput, completeKey)
}

func drainReapKeys(poolID, sysID string) (ctr, leases, actions, sysKey, sysLeasesKey string, err error) {
	if ctr, err = PoolCtrKey(poolID); err != nil {
		return "", "", "", "", "", err
	}
	if leases, err = PoolLeasesKey(poolID); err != nil {
		return "", "", "", "", "", err
	}
	if actions, err = PoolBudgetActionsKey(poolID); err != nil {
		return "", "", "", "", "", err
	}
	if sysKey, err = PoolSystemKey(poolID, sysID); err != nil {
		return "", "", "", "", "", err
	}
	if sysLeasesKey, err = PoolSystemLeasesKey(poolID, sysID); err != nil {
		return "", "", "", "", "", err
	}
	return ctr, leases, actions, sysKey, sysLeasesKey, nil
}

func buildDrainReapScriptArgs(poolID, sysID string, nowMs int64, ctr, leases, actions, sysKey, sysLeasesKey string, candidates []string) ([]string, []any) {
	keys := make([]string, 0, len(candidates)+5)
	keys = append(keys, ctr, leases, actions, sysKey, sysLeasesKey)
	args := make([]any, 0, len(candidates)+2)
	args = append(args, nowMs, sysID)
	for _, aid := range candidates {
		attKey, keyErr := PoolAttemptKey(poolID, aid)
		if keyErr != nil {
			continue
		}
		keys = append(keys, attKey)
		args = append(args, aid)
	}
	return keys, args
}

func decodeDrainReapReply(reply any) ([]string, error) {
	items, ok := reply.([]any)
	if !ok {
		return nil, fmt.Errorf("redisstore: malformed drain reap reply %T", reply)
	}
	reaped := make([]string, 0, len(items))
	for _, item := range items {
		aid, ok := item.(string)
		if !ok {
			return nil, fmt.Errorf("redisstore: non-string drain reaped attempt id %T", item)
		}
		reaped = append(reaped, aid)
	}
	return reaped, nil
}

func findSystemLeaseCandidates(ctx context.Context, c redis.Cmdable, sysLeasesKey string, batch int) ([]string, error) {
	ids, err := c.ZRangeArgs(ctx, redis.ZRangeArgs{
		Key:     sysLeasesKey,
		Start:   "-inf",
		Stop:    "+inf",
		ByScore: true,
		Offset:  0,
		Count:   int64(batch),
	}).Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		return nil, err
	}
	return ids, nil
}

func findSystemLeaseCandidatesLegacy(ctx context.Context, c redis.Cmdable, poolID, leasesKey, sysID string, batch int) ([]string, error) {
	const scanMultiplier = 4
	pageSize := max(batch*scanMultiplier, 64)
	var (
		offset     int64
		candidates []string
	)
	for len(candidates) < batch {
		ids, err := c.ZRangeArgs(ctx, redis.ZRangeArgs{
			Key:     leasesKey,
			Start:   "-inf",
			Stop:    "+inf",
			ByScore: true,
			Offset:  offset,
			Count:   int64(pageSize),
		}).Result()
		if err != nil {
			return nil, err
		}
		if len(ids) == 0 {
			break
		}
		matched, err := filterAttemptsBySystem(ctx, c, poolID, sysID, ids, batch-len(candidates))
		if err != nil {
			return nil, err
		}
		candidates = append(candidates, matched...)
		if len(ids) < pageSize {
			break
		}
		offset += int64(len(ids))
	}
	return candidates, nil
}

func filterAttemptsBySystem(ctx context.Context, c redis.Cmdable, poolID, sysID string, ids []string, limit int) ([]string, error) {
	pipe := c.Pipeline()
	cmds := make([]*redis.StringCmd, len(ids))
	queued := 0
	for i, aid := range ids {
		attKey, err := PoolAttemptKey(poolID, aid)
		if err != nil {
			continue
		}
		cmds[i] = pipe.HGet(ctx, attKey, "sys")
		queued++
	}
	if queued == 0 {
		return nil, nil
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil, err
	}
	out := make([]string, 0, min(limit, len(ids)))
	for i, aid := range ids {
		if cmds[i] == nil {
			continue
		}
		holder, err := cmds[i].Result()
		if err != nil || holder != sysID {
			continue
		}
		out = append(out, aid)
		if len(out) >= limit {
			break
		}
	}
	return out, nil
}

func checkPoolSystemLeasesBackfillComplete(ctx context.Context, c redis.Cmdable, completeKey string) (bool, error) {
	raw, err := c.Get(ctx, completeKey).Result()
	if errors.Is(err, redis.Nil) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("redisstore: read pool system leases backfill completion %q: %w", completeKey, err)
	}
	if raw == poolSystemLeasesBackfillMarkerVersion {
		return true, nil
	}
	return false, fmt.Errorf("%w: malformed pool system leases backfill completion marker %q", ErrBadInput, completeKey)
}

// BackfillPoolSystemLeases performs a one-time idempotent backfill populating
// {pool:<pid>}:sys:<sid>:leases from pre-existing active leases in
// {pool:<pid>}:leases and records a durable completion marker in the pool slot.
func (s *systemDrainingIndexStore) BackfillPoolSystemLeases(ctx context.Context, poolID string, scanLimit int) (PoolSystemLeasesMigrationReport, error) {
	var report PoolSystemLeasesMigrationReport
	if scanLimit < 1 {
		return report, ErrBadInput
	}
	leasesKey, err := PoolLeasesKey(poolID)
	if err != nil {
		return report, fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	completeKey, err := PoolSystemLeasesBackfillCompleteKey(poolID)
	if err != nil {
		return report, fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	c, err := s.store.pin.Cmdable(ctx, leasesKey)
	if err != nil {
		return report, err
	}
	done, err := checkPoolSystemLeasesBackfillComplete(ctx, c, completeKey)
	if err != nil || done {
		report.AlreadyCompleted = done
		return report, err
	}
	var offset int64
	for {
		entries, err := c.ZRangeArgsWithScores(ctx, redis.ZRangeArgs{
			Key:     leasesKey,
			Start:   "-inf",
			Stop:    "+inf",
			ByScore: true,
			Offset:  offset,
			Count:   int64(scanLimit),
		}).Result()
		if err != nil && !errors.Is(err, redis.Nil) {
			return report, fmt.Errorf("redisstore: scan pool leases %q: %w", leasesKey, err)
		}
		if len(entries) == 0 {
			break
		}
		indexed, skipped, err := backfillPoolLeasePage(ctx, c, poolID, entries)
		report.ScannedLeases += len(entries)
		report.IndexedLeases += indexed
		report.SkippedLeases += skipped
		if err != nil {
			return report, err
		}
		if len(entries) < scanLimit {
			break
		}
		offset += int64(len(entries))
	}
	if err := c.Set(ctx, completeKey, poolSystemLeasesBackfillMarkerVersion, 0).Err(); err != nil {
		return report, fmt.Errorf("redisstore: mark pool system leases backfill complete %q: %w", completeKey, err)
	}
	return report, nil
}

func backfillPoolLeasePage(ctx context.Context, c redis.Cmdable, poolID string, entries []redis.Z) (indexed, skipped int, err error) {
	pipe := c.Pipeline()
	cmds := make([]*redis.StringCmd, len(entries))
	aids := make([]string, len(entries))
	queued := 0
	for i, entry := range entries {
		aid, ok := entry.Member.(string)
		if !ok {
			skipped++
			continue
		}
		attKey, keyErr := PoolAttemptKey(poolID, aid)
		if keyErr != nil {
			skipped++
			continue
		}
		aids[i] = aid
		cmds[i] = pipe.HGet(ctx, attKey, "sys")
		queued++
	}
	if queued == 0 {
		return 0, skipped, nil
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return 0, skipped, fmt.Errorf("redisstore: read pool lease holders: %w", err)
	}
	writePipe := c.Pipeline()
	writes := 0
	for i, cmd := range cmds {
		if cmd == nil {
			continue
		}
		sysID, cmdErr := cmd.Result()
		if cmdErr != nil || sysID == "" {
			skipped++
			continue
		}
		sysLeasesKey, keyErr := PoolSystemLeasesKey(poolID, sysID)
		if keyErr != nil {
			skipped++
			continue
		}
		writePipe.ZAdd(ctx, sysLeasesKey, redis.Z{Score: entries[i].Score, Member: aids[i]})
		writes++
	}
	if writes == 0 {
		return 0, skipped, nil
	}
	if _, err := writePipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return 0, skipped, fmt.Errorf("redisstore: write pool system leases index: %w", err)
	}
	return writes, skipped, nil
}

// BackfillAllPoolSystemLeases scans configured pools and runs the idempotent
// per-pool system leases backfill for each pool.
func (s *systemDrainingIndexStore) BackfillAllPoolSystemLeases(ctx context.Context, scanLimit int) error {
	if scanLimit < 1 {
		return ErrBadInput
	}
	cursor := ""
	for {
		raws, next, err := s.store.Scan(ctx, domain.KindPool, cursor, scanLimit)
		if err != nil {
			return err
		}
		for _, raw := range raws {
			var pool struct {
				ID string `json:"id"`
			}
			if json.Unmarshal(raw, &pool) != nil || pool.ID == "" {
				continue
			}
			if _, err := s.BackfillPoolSystemLeases(ctx, pool.ID, scanLimit); err != nil {
				return err
			}
		}
		if next == "" {
			break
		}
		cursor = next
	}
	return nil
}
