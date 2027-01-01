package redisstore

import (
	"context"
	"errors"
	"fmt"

	"github.com/redis/go-redis/v9"
)

// ReapDrainingSystemLeases fences active leases held by a draining system in
// poolID regardless of each lease's remaining TTL. Claimed and running
// attempts advance to a fresh fence generation in state "reconciling" with
// drain_reaped=1; offered attempts settle as cancelled with evicted (or
// cancelled when user cancellation was already requested).
func (s *Store) ReapDrainingSystemLeases(ctx context.Context, poolID, sysID string, batch int, pin Pin) ([]string, error) {
	if batch < 1 {
		return nil, ErrBadInput
	}
	ctr, leases, actions, sysKey, err := drainReapKeys(poolID, sysID)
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
	candidates, err := findSystemLeaseCandidates(ctx, c, poolID, leases, sysID, batch)
	if err != nil {
		return nil, err
	}
	if len(candidates) == 0 {
		return []string{}, nil
	}
	keys, args := buildDrainReapScriptArgs(poolID, sysID, s.nowMs(), ctr, leases, actions, sysKey, candidates)
	if len(keys) == 4 {
		return []string{}, nil
	}
	reply, err := s.pin.Run(ctx, ReapDrainingSystemLeases, keys, args, pin)
	if err != nil {
		return nil, translate(err)
	}
	return decodeDrainReapReply(reply)
}

func drainReapKeys(poolID, sysID string) (ctr, leases, actions, sysKey string, err error) {
	if ctr, err = PoolCtrKey(poolID); err != nil {
		return "", "", "", "", err
	}
	if leases, err = PoolLeasesKey(poolID); err != nil {
		return "", "", "", "", err
	}
	if actions, err = PoolBudgetActionsKey(poolID); err != nil {
		return "", "", "", "", err
	}
	if sysKey, err = PoolSystemKey(poolID, sysID); err != nil {
		return "", "", "", "", err
	}
	return ctr, leases, actions, sysKey, nil
}

func buildDrainReapScriptArgs(poolID, sysID string, nowMs int64, ctr, leases, actions, sysKey string, candidates []string) ([]string, []any) {
	keys := make([]string, 0, len(candidates)+4)
	keys = append(keys, ctr, leases, actions, sysKey)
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

func findSystemLeaseCandidates(ctx context.Context, c redis.Cmdable, poolID, leasesKey, sysID string, batch int) ([]string, error) {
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
