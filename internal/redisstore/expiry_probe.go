package redisstore

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/redis/go-redis/v9"
)

// ExpiryBatchProber is optionally implemented by a DurabilityPin to probe a
// slice of expiry zsets for members scored at most maxScore in a single
// pipelined round-trip (per shard on clusters).
//
// Returned slices are index-aligned with keys: expired[i] reports whether
// keys[i] contains at least one member with score <= maxScore, and errs[i]
// records any per-key failure without aborting healthy keys in the same batch.
type ExpiryBatchProber interface {
	BatchHasExpiredMembers(ctx context.Context, keys []string, maxScore int64) ([]bool, []error)
}

var (
	_ ExpiryBatchProber = (*StandalonePin)(nil)
	_ ExpiryBatchProber = (*ClusterPin)(nil)
)

// BudgetExpiryProbeError reports a key-validation or Valkey read-probe error
// for a single budget during Store.FilterBudgetsWithExpiredReservations.
type BudgetExpiryProbeError struct {
	BudgetID string
	Err      error
}

// Error formats the per-budget probe error.
func (e *BudgetExpiryProbeError) Error() string {
	return fmt.Sprintf("redisstore: probe budget %q: %v", e.BudgetID, e.Err)
}

// Unwrap returns the underlying validation or Valkey error.
func (e *BudgetExpiryProbeError) Unwrap() error { return e.Err }

// PoolExpiryProbeError reports a key-validation or Valkey read-probe error
// for a single pool during Store.FilterPoolsWithExpiredLeases.
type PoolExpiryProbeError struct {
	PoolID string
	Err    error
}

// Error formats the per-pool probe error.
func (e *PoolExpiryProbeError) Error() string {
	return fmt.Sprintf("redisstore: probe pool %q: %v", e.PoolID, e.Err)
}

// Unwrap returns the underlying validation or Valkey error.
func (e *PoolExpiryProbeError) Unwrap() error { return e.Err }

// BatchHasExpiredMembers probes every key in keys using a single standalone
// pipeline of read-only ZRANGEBYSCORE key -inf maxScore LIMIT 0 1 commands.
func (p *StandalonePin) BatchHasExpiredMembers(ctx context.Context, keys []string, maxScore int64) ([]bool, []error) {
	if len(keys) == 0 {
		return nil, nil
	}
	if p == nil || p.client == nil {
		return uniformProbeErrors(len(keys), fmt.Errorf("%w: nil standalone client", ErrPinConfig))
	}
	return batchHasExpiredMembersOnClient(ctx, p.client, keys, maxScore)
}

// BatchHasExpiredMembers probes every key in keys in slot-grouped read-only
// pipelines (one batch per cluster shard) while isolating per-shard and
// per-key errors.
func (p *ClusterPin) BatchHasExpiredMembers(ctx context.Context, keys []string, maxScore int64) ([]bool, []error) {
	if len(keys) == 0 {
		return nil, nil
	}
	if err := p.checkConfigured(); err != nil {
		return uniformProbeErrors(len(keys), err)
	}
	if p.cluster != nil {
		return batchHasExpiredMembersOnClient(ctx, p.cluster, keys, maxScore)
	}
	return p.batchHasExpiredMembersByResolver(ctx, keys, maxScore)
}

func (p *ClusterPin) batchHasExpiredMembersByResolver(ctx context.Context, keys []string, maxScore int64) ([]bool, []error) {
	type shardBatch struct {
		client  *redis.Client
		indices []int
		keys    []string
	}
	expired := make([]bool, len(keys))
	errs := make([]error, len(keys))
	groupIdx := make(map[*redis.Client]int)
	var groups []shardBatch

	for i, key := range keys {
		master, err := p.resolver.MasterForKey(ctx, key)
		if err != nil {
			errs[i] = fmt.Errorf("redisstore: resolve master for %q: %w", key, err)
			continue
		}
		gi, ok := groupIdx[master]
		if !ok {
			gi = len(groups)
			groupIdx[master] = gi
			groups = append(groups, shardBatch{client: master})
		}
		groups[gi].indices = append(groups[gi].indices, i)
		groups[gi].keys = append(groups[gi].keys, key)
	}

	for _, grp := range groups {
		subExpired, subErrs := batchHasExpiredMembersOnClient(ctx, grp.client, grp.keys, maxScore)
		for j, origIdx := range grp.indices {
			expired[origIdx] = subExpired[j]
			errs[origIdx] = subErrs[j]
		}
	}
	return expired, errs
}

func uniformProbeErrors(n int, err error) ([]bool, []error) {
	expired := make([]bool, n)
	errs := make([]error, n)
	for i := range errs {
		errs[i] = err
	}
	return expired, errs
}

func batchHasExpiredMembersOnClient(ctx context.Context, c redis.Cmdable, keys []string, maxScore int64) ([]bool, []error) {
	expired := make([]bool, len(keys))
	errs := make([]error, len(keys))
	maxScoreStr := strconv.FormatInt(maxScore, 10)
	zrangeOpt := &redis.ZRangeBy{
		Min:    "-inf",
		Max:    maxScoreStr,
		Offset: 0,
		Count:  1,
	}
	pipe := c.Pipeline()
	cmds := make([]*redis.StringSliceCmd, len(keys))
	for i, key := range keys {
		cmds[i] = pipe.ZRangeByScore(ctx, key, zrangeOpt)
	}
	// Read per-command results individually so a single shard or key failure
	// does not discard healthy results from the same pipeline.
	_, _ = pipe.Exec(ctx)
	for i, cmd := range cmds {
		members, err := cmd.Result()
		if err != nil && !errors.Is(err, redis.Nil) {
			errs[i] = fmt.Errorf("redisstore: range %q: %w", keys[i], err)
			continue
		}
		expired[i] = len(members) > 0
	}
	return expired, errs
}

// FilterBudgetsWithExpiredReservations validates each budgetID and probes its
// {bud:<bid>}:resv_exp zset for reservations expired at the store clock's now.
// When the underlying DurabilityPin implements ExpiryBatchProber, all valid
// budgets are probed in a single pipelined batch; otherwise it falls back to
// RangeByScore. Validation and per-key probe errors are joined into the
// returned error without skipping remaining budgets.
func (s *Store) FilterBudgetsWithExpiredReservations(ctx context.Context, budgetIDs []string) ([]string, error) {
	return s.filterExpiredEntities(ctx, budgetIDs, BudgetReservationExpiryKey, func(id string, err error) error {
		return &BudgetExpiryProbeError{BudgetID: id, Err: err}
	})
}

// FilterPoolsWithExpiredLeases validates each poolID and probes its
// {pool:<pid>}:leases zset for leases expired at the store clock's now.
// When the underlying DurabilityPin implements ExpiryBatchProber, all valid
// pools are probed in a single pipelined batch (per shard on clusters);
// otherwise it falls back to RangeByScore. Validation and per-key probe errors
// are joined into the returned error without skipping remaining pools.
func (s *Store) FilterPoolsWithExpiredLeases(ctx context.Context, poolIDs []string) ([]string, error) {
	return s.filterExpiredEntities(ctx, poolIDs, PoolLeasesKey, func(id string, err error) error {
		return &PoolExpiryProbeError{PoolID: id, Err: err}
	})
}

func (s *Store) filterExpiredEntities(
	ctx context.Context,
	ids []string,
	keyFn func(string) (string, error),
	wrapErr func(string, error) error,
) ([]string, error) {
	if len(ids) == 0 {
		return []string{}, nil
	}
	validIDs := make([]string, 0, len(ids))
	validKeys := make([]string, 0, len(ids))
	var probeErr error
	for _, id := range ids {
		expKey, err := keyFn(id)
		if err != nil {
			probeErr = errors.Join(probeErr, wrapErr(id, err))
			continue
		}
		validIDs = append(validIDs, id)
		validKeys = append(validKeys, expKey)
	}
	if len(validKeys) == 0 {
		return []string{}, probeErr
	}

	now := s.nowMs()
	if prober, ok := s.pin.(ExpiryBatchProber); ok {
		hasExpired, errs := prober.BatchHasExpiredMembers(ctx, validKeys, now)
		expired := make([]string, 0, len(validIDs))
		for i, id := range validIDs {
			if i < len(errs) && errs[i] != nil {
				probeErr = errors.Join(probeErr, wrapErr(id, errs[i]))
				continue
			}
			if i < len(hasExpired) && hasExpired[i] {
				expired = append(expired, id)
			}
		}
		return expired, probeErr
	}

	expired := make([]string, 0, len(validIDs))
	for i, id := range validIDs {
		members, err := s.pin.RangeByScore(ctx, validKeys[i], now, 1)
		if err != nil {
			probeErr = errors.Join(probeErr, wrapErr(id, err))
			continue
		}
		if len(members) > 0 {
			expired = append(expired, id)
		}
	}
	return expired, probeErr
}
