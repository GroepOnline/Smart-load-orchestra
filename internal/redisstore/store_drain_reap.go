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
	if indexedReady {
		reaped, ok, err := reapDrainingSystemLeasesIndexed(ctx, s, c, poolID, sysID, batch, ctr, leases, actions, sysKey, sysLeasesKey, pin)
		if err != nil {
			return nil, err
		}
		if ok {
			return reaped, nil
		}
	}
	candidates, err := findSystemLeaseCandidatesLegacy(ctx, c, poolID, leases, sysID, batch)
	if err != nil {
		return nil, err
	}
	if len(candidates) == 0 {
		return []string{}, nil
	}
	return runDrainReapCandidates(ctx, s, poolID, sysID, ctr, leases, actions, sysKey, sysLeasesKey, candidates, pin)
}

func reapDrainingSystemLeasesIndexed(
	ctx context.Context,
	s *Store,
	c redis.Cmdable,
	poolID, sysID string,
	batch int,
	ctr, leases, actions, sysKey, sysLeasesKey string,
	pin Pin,
) ([]string, bool, error) {
	candidates, err := findSystemLeaseCandidates(ctx, c, sysLeasesKey, batch)
	if err != nil {
		return nil, false, err
	}
	if len(candidates) == 0 {
		return nil, false, nil
	}
	reaped, err := runDrainReapCandidates(ctx, s, poolID, sysID, ctr, leases, actions, sysKey, sysLeasesKey, candidates, pin)
	if err != nil {
		return nil, false, err
	}
	if len(reaped) == 0 {
		return nil, false, nil
	}
	return reaped, true, nil
}

func runDrainReapCandidates(
	ctx context.Context,
	s *Store,
	poolID, sysID string,
	ctr, leases, actions, sysKey, sysLeasesKey string,
	candidates []string,
	pin Pin,
) ([]string, error) {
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

func uniqueZScanMembers(raw []string, seen map[string]struct{}) []string {
	if len(raw) == 0 {
		return nil
	}
	out := make([]string, 0, len(raw)/2)
	for i := 0; i < len(raw); i += 2 {
		aid := raw[i]
		if _, dup := seen[aid]; dup {
			continue
		}
		seen[aid] = struct{}{}
		out = append(out, aid)
	}
	return out
}

func findSystemLeaseCandidatesLegacy(ctx context.Context, c redis.Cmdable, poolID, leasesKey, sysID string, batch int) ([]string, error) {
	const scanMultiplier = 4
	pageSize := max(batch*scanMultiplier, 64)
	var (
		cursor     uint64
		candidates []string
	)
	seen := make(map[string]struct{})
	for len(candidates) < batch {
		raw, next, err := c.ZScan(ctx, leasesKey, cursor, "", int64(pageSize)).Result()
		if err != nil && !errors.Is(err, redis.Nil) {
			return nil, err
		}
		ids := uniqueZScanMembers(raw, seen)
		if len(ids) > 0 {
			matched, err := filterAttemptsBySystem(ctx, c, poolID, sysID, ids, batch-len(candidates))
			if err != nil {
				return nil, err
			}
			candidates = append(candidates, matched...)
		}
		if next == 0 {
			break
		}
		cursor = next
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
	var cursor uint64
	seen := make(map[string]struct{})
	for {
		raw, next, err := c.ZScan(ctx, leasesKey, cursor, "", int64(scanLimit)).Result()
		if err != nil && !errors.Is(err, redis.Nil) {
			return report, fmt.Errorf("redisstore: scan pool leases %q: %w", leasesKey, err)
		}
		pageIDs := uniqueZScanMembers(raw, seen)
		if len(pageIDs) > 0 {
			indexed, skipped, err := s.backfillPoolLeasePage(ctx, c, poolID, leasesKey, pageIDs)
			report.ScannedLeases += len(pageIDs)
			report.IndexedLeases += indexed
			report.SkippedLeases += skipped
			if err != nil {
				return report, err
			}
		}
		if next == 0 {
			break
		}
		cursor = next
	}
	if err := c.Set(ctx, completeKey, poolSystemLeasesBackfillMarkerVersion, 0).Err(); err != nil {
		return report, fmt.Errorf("redisstore: mark pool system leases backfill complete %q: %w", completeKey, err)
	}
	return report, nil
}

func (s *systemDrainingIndexStore) backfillPoolLeasePage(ctx context.Context, c redis.Cmdable, poolID, leasesKey string, aids []string) (indexed, skipped int, err error) {
	pipe := c.Pipeline()
	cmds := make([]*redis.StringCmd, len(aids))
	attKeys := make([]string, len(aids))
	queued := 0
	for i, aid := range aids {
		attKey, keyErr := PoolAttemptKey(poolID, aid)
		if keyErr != nil {
			skipped++
			continue
		}
		attKeys[i] = attKey
		cmds[i] = pipe.HGet(ctx, attKey, "sys")
		queued++
	}
	if queued == 0 {
		return 0, skipped, nil
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return 0, skipped, fmt.Errorf("redisstore: read pool lease holders: %w", err)
	}
	for i, cmd := range cmds {
		if cmd == nil {
			continue
		}
		sysID, cmdErr := cmd.Result()
		if cmdErr != nil || sysID == "" {
			skipped++
			continue
		}
		didIndex, didSkip, entryErr := s.backfillOnePoolLeaseEntry(ctx, c, poolID, leasesKey, aids[i], attKeys[i], sysID)
		if entryErr != nil {
			return indexed, skipped, entryErr
		}
		if didIndex {
			indexed++
		}
		if didSkip {
			skipped++
		}
	}
	return indexed, skipped, nil
}

func validPoolSystemLeasesKey(poolID, sysID string) (string, bool) {
	key, err := PoolSystemLeasesKey(poolID, sysID)
	if err != nil {
		return "", false
	}
	return key, true
}

func (s *systemDrainingIndexStore) backfillOnePoolLeaseEntry(
	ctx context.Context,
	c redis.Cmdable,
	poolID, leasesKey, aid, attKey, initialSysID string,
) (indexed, skipped bool, err error) {
	const maxAttempts = 3
	curSysID := initialSysID
	for attempt := range maxAttempts {
		sysLeasesKey, ok := validPoolSystemLeasesKey(poolID, curSysID)
		if !ok {
			return false, true, nil
		}
		reply, runErr := s.store.pin.Run(
			ctx,
			PoolSystemLeasesBackfillEntry,
			[]string{leasesKey, attKey, sysLeasesKey},
			[]any{aid, curSysID},
			s.store.writePin,
		)
		if runErr != nil {
			return false, false, translate(runErr)
		}
		code, ok := reply.(int64)
		if !ok {
			return false, false, fmt.Errorf("redisstore: malformed pool system leases backfill reply %T", reply)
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
				return false, false, fmt.Errorf("%w: attempt %s changed holder concurrently during backfill after %d attempts", ErrRevisionMismatch, aid, maxAttempts)
			}
			reloaded, loadErr := c.HGet(ctx, attKey, "sys").Result()
			if errors.Is(loadErr, redis.Nil) || reloaded == "" {
				return false, true, nil
			}
			if loadErr != nil {
				return false, false, fmt.Errorf("redisstore: reload pool lease holder %q: %w", aid, loadErr)
			}
			curSysID = reloaded
		default:
			return false, false, fmt.Errorf("redisstore: unexpected pool system leases backfill reply code %d", code)
		}
	}
	return false, false, fmt.Errorf("%w: attempt %s changed holder concurrently during backfill after %d attempts", ErrRevisionMismatch, aid, maxAttempts)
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
