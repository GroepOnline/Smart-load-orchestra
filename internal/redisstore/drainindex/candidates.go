package drainindex

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/redis/go-redis/v9"
)

// FindSystemLeaseCandidates resolves up to batch lease attempt IDs held by
// sysID in poolID. Once completeKey holds markerVersion, it reads directly from
// sysLeasesKey in O(batch) without scanning leasesKey or issuing HGET sys.
func FindSystemLeaseCandidates(
	ctx context.Context,
	c redis.Cmdable,
	readyCache *sync.Map,
	poolID, leasesKey, sysLeasesKey, completeKey, markerVersion, sysID string,
	batch int,
	attemptKeyFn func(poolID, aid string) (string, error),
) ([]string, error) {
	if readyCache != nil {
		if _, ready := readyCache.Load(poolID); ready {
			return readSystemLeaseIndex(ctx, c, sysLeasesKey, batch)
		}
	}
	pipe := c.Pipeline()
	markerCmd := pipe.Get(ctx, completeKey)
	idxCmd := pipe.ZRangeArgs(ctx, redis.ZRangeArgs{
		Key: sysLeasesKey, Start: "-inf", Stop: "+inf", ByScore: true, Offset: 0, Count: int64(batch),
	})
	if _, execErr := pipe.Exec(ctx); execErr != nil && !errors.Is(execErr, redis.Nil) {
		return nil, execErr
	}
	marker, markerErr := markerCmd.Result()
	if markerErr != nil && !errors.Is(markerErr, redis.Nil) {
		return nil, markerErr
	}
	candidates, idxErr := idxCmd.Result()
	if idxErr != nil && !errors.Is(idxErr, redis.Nil) {
		return nil, idxErr
	}
	if marker == markerVersion {
		if readyCache != nil {
			readyCache.Store(poolID, struct{}{})
		}
		return candidates, nil
	}
	if len(candidates) >= batch {
		return candidates[:batch], nil
	}
	return findSystemLeaseCandidatesFallback(ctx, c, poolID, leasesKey, sysID, candidates, batch, attemptKeyFn)
}

func readSystemLeaseIndex(ctx context.Context, c redis.Cmdable, sysLeasesKey string, batch int) ([]string, error) {
	ids, err := c.ZRangeArgs(ctx, redis.ZRangeArgs{
		Key: sysLeasesKey, Start: "-inf", Stop: "+inf", ByScore: true, Offset: 0, Count: int64(batch),
	}).Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		return nil, err
	}
	return ids, nil
}

func findSystemLeaseCandidatesFallback(
	ctx context.Context,
	c redis.Cmdable,
	poolID, leasesKey, sysID string,
	initial []string,
	batch int,
	attemptKeyFn func(poolID, aid string) (string, error),
) ([]string, error) {
	const scanMultiplier = 4
	pageSize := max(batch*scanMultiplier, 64)
	seen := make(map[string]struct{}, batch)
	candidates := make([]string, 0, batch)
	for _, aid := range initial {
		seen[aid] = struct{}{}
		candidates = append(candidates, aid)
	}
	var offset int64
	for len(candidates) < batch {
		ids, err := c.ZRangeArgs(ctx, redis.ZRangeArgs{
			Key: leasesKey, Start: "-inf", Stop: "+inf", ByScore: true, Offset: offset, Count: int64(pageSize),
		}).Result()
		if err != nil {
			return nil, err
		}
		if len(ids) == 0 {
			break
		}
		matched, err := filterAttemptsBySystem(ctx, c, poolID, sysID, ids, seen, batch-len(candidates), attemptKeyFn)
		if err != nil {
			return nil, err
		}
		for _, aid := range matched {
			seen[aid] = struct{}{}
			candidates = append(candidates, aid)
			if len(candidates) >= batch {
				break
			}
		}
		if len(ids) < pageSize {
			break
		}
		offset += int64(len(ids))
	}
	return candidates, nil
}

func filterAttemptsBySystem(
	ctx context.Context,
	c redis.Cmdable,
	poolID, sysID string,
	ids []string,
	seen map[string]struct{},
	limit int,
	attemptKeyFn func(poolID, aid string) (string, error),
) ([]string, error) {
	pipe := c.Pipeline()
	cmds := make([]*redis.StringCmd, len(ids))
	queued := 0
	for i, aid := range ids {
		if _, dup := seen[aid]; dup {
			continue
		}
		attKey, err := attemptKeyFn(poolID, aid)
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

// ResolveDrainReapKeys derives all 6 same-slot keys required by
// Store.ReapDrainingSystemLeases using the caller's key builders.
func ResolveDrainReapKeys(
	poolID, sysID string,
	ctrFn, leasesFn, actionsFn, completeFn func(string) (string, error),
	sysFn, sysLeasesFn func(string, string) (string, error),
) (ctr, leases, actions, sysKey, sysLeases, completeKey string, err error) {
	if ctr, err = ctrFn(poolID); err != nil {
		return "", "", "", "", "", "", err
	}
	if leases, err = leasesFn(poolID); err != nil {
		return "", "", "", "", "", "", err
	}
	if actions, err = actionsFn(poolID); err != nil {
		return "", "", "", "", "", "", err
	}
	if sysKey, err = sysFn(poolID, sysID); err != nil {
		return "", "", "", "", "", "", err
	}
	if sysLeases, err = sysLeasesFn(poolID, sysID); err != nil {
		return "", "", "", "", "", "", err
	}
	if completeKey, err = completeFn(poolID); err != nil {
		return "", "", "", "", "", "", err
	}
	return ctr, leases, actions, sysKey, sysLeases, completeKey, nil
}

// BuildDrainReapScriptArgs builds the KEYS and ARGV slices for reap_draining_system_leases.lua.
func BuildDrainReapScriptArgs(
	poolID, sysID string,
	nowMs int64,
	ctr, leases, actions, sysKey, sysLeases string,
	candidates []string,
	attemptKeyFn func(poolID, aid string) (string, error),
) ([]string, []any) {
	keys := make([]string, 0, len(candidates)+5)
	keys = append(keys, ctr, leases, actions, sysKey, sysLeases)
	args := make([]any, 0, len(candidates)+2)
	args = append(args, nowMs, sysID)
	for _, aid := range candidates {
		attKey, keyErr := attemptKeyFn(poolID, aid)
		if keyErr != nil {
			continue
		}
		keys = append(keys, attKey)
		args = append(args, aid)
	}
	return keys, args
}

// DecodeDrainReapReply decodes the array of reaped attempt IDs returned by
// reap_draining_system_leases.lua.
func DecodeDrainReapReply(reply any) ([]string, error) {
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

// ResolveExpiredAttemptSystemLeaseKeys pipelines HGET sys on attKeys and
// returns deduplicated "{pool:<pid>}:sys:<sid>:leases" keys for reap_expired_leases.lua.
func ResolveExpiredAttemptSystemLeaseKeys(
	ctx context.Context,
	c redis.Cmdable,
	poolID string,
	attKeys []string,
	sysLeasesKeyFn func(poolID, sysID string) (string, error),
) ([]string, error) {
	if len(attKeys) == 0 {
		return nil, nil
	}
	pipe := c.Pipeline()
	cmds := make([]*redis.StringCmd, len(attKeys))
	for i, attKey := range attKeys {
		cmds[i] = pipe.HGet(ctx, attKey, "sys")
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil, err
	}
	seen := make(map[string]struct{}, len(attKeys))
	out := make([]string, 0, len(attKeys))
	for _, cmd := range cmds {
		sysID, cmdErr := cmd.Result()
		if cmdErr != nil || sysID == "" {
			continue
		}
		if _, dup := seen[sysID]; dup {
			continue
		}
		sysLeasesKey, keyErr := sysLeasesKeyFn(poolID, sysID)
		if keyErr != nil {
			continue
		}
		seen[sysID] = struct{}{}
		out = append(out, sysLeasesKey)
	}
	return out, nil
}
