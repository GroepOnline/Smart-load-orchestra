package redisstore

import (
	"context"
	"fmt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore/drainindex"
)

// ReapDrainingSystemLeases fences active leases held by a draining system in poolID.
func (s *Store) ReapDrainingSystemLeases(ctx context.Context, poolID, sysID string, batch int, pin Pin) ([]string, error) {
	if batch < 1 {
		return nil, ErrBadInput
	}
	ctr, leases, actions, sysKey, sysLeases, completeKey, err := drainindex.ResolveDrainReapKeys(poolID, sysID, PoolCtrKey, PoolLeasesKey, PoolBudgetActionsKey, PoolSystemLeasesBackfillCompleteKey, PoolSystemKey, PoolSystemLeasesKey)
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
	candidates, err := drainindex.FindSystemLeaseCandidates(ctx, c, &s.sysLeasesBackfillReady, poolID, leases, sysLeases, completeKey, poolIndexBackfillMarkerVersion, sysID, batch, PoolAttemptKey)
	if err != nil {
		return nil, err
	}
	keys, args := drainindex.BuildDrainReapScriptArgs(poolID, sysID, s.nowMs(), ctr, leases, actions, sysKey, sysLeases, candidates, PoolAttemptKey)
	if len(keys) == 5 {
		return []string{}, nil
	}
	reply, err := s.pin.Run(ctx, ReapDrainingSystemLeases, keys, args, pin)
	if err != nil {
		return nil, translate(err)
	}
	return drainindex.DecodeDrainReapReply(reply)
}
