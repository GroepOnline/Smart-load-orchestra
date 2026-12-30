package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"

	"github.com/redis/go-redis/v9"
)

// PoolBacklogEntry describes one queued job entry read from a pool's same-slot
// Valkey priority backlog.
type PoolBacklogEntry struct {
	JobID             string
	TenantID          string
	EnqueuedAtMs      int64
	FrontOfTier       bool
	AttemptGeneration int64
	PreemptionCount   int64
}

// PreemptionRecord records an in-flight graceful preemption of one active
// attempt in {pool:<pid>}:backlog:preempt so terminal reconciliation re-queues
// the victim instead of marking it terminally cancelled.
type PreemptionRecord struct {
	AttemptID      string `json:"attempt_id"`
	JobID          string `json:"job_id"`
	PreemptorJobID string `json:"preemptor_job_id"`
	NextGeneration int64  `json:"next_generation"`
	PreemptCount   int64  `json:"preempt_count"`
	RequestedAtMs  int64  `json:"requested_at_ms"`
}

// JobBacklogState holds durable per-job attempt generation and preemption
// counters stored inside {pool:<pid>}:backlog:preempt.
type JobBacklogState struct {
	AttemptGeneration int64 `json:"attempt_generation"`
	PreemptionCount   int64 `json:"preemption_count"`
	FrontOfTier       bool  `json:"front_of_tier,omitempty"`
}

const (
	backlogPriorityClamp = int64(1_000_000)
	backlogPriorityScale = int64(1_000_000)
	backlogNormalOffset  = int64(500_000)
)

// backlogSortScore maps (priority, frontOfTier, nowMs) into an exact int64
// within IEEE-754 float64 precision (|score| < 2^53) so smaller scores sort
// first in Valkey ZSETs: higher priority first, front-of-tier victims ahead of
// normal jobs in the same priority tier, then oldest enqueue timestamp.
func backlogSortScore(priority int64, frontOfTier bool, nowMs int64) int64 {
	p := max(-backlogPriorityClamp, min(backlogPriorityClamp, priority))
	tierBase := -p * backlogPriorityScale
	offset := int64(0)
	if !frontOfTier {
		offset = backlogNormalOffset
	}
	timeMod := int64(0)
	if nowMs > 0 {
		timeMod = nowMs % backlogNormalOffset
	}
	return tierBase + offset + timeMod
}

func poolBacklogScriptKeys(poolID, tenantID string) ([]string, error) {
	backlogKey, err := PoolBacklogKey(poolID)
	if err != nil {
		return nil, err
	}
	enqueuedKey, err := PoolBacklogEnqueuedKey(poolID)
	if err != nil {
		return nil, err
	}
	tenantsKey, err := PoolBacklogTenantsKey(poolID)
	if err != nil {
		return nil, err
	}
	tenantKey, err := PoolBacklogTenantKey(poolID, tenantID)
	if err != nil {
		return nil, err
	}
	preemptKey, err := PoolBacklogPreemptKey(poolID)
	if err != nil {
		return nil, err
	}
	return []string{backlogKey, enqueuedKey, tenantsKey, tenantKey, preemptKey}, nil
}

// EnqueuePoolBacklog atomically records a capacity-blocked job in the pool's
// same-slot backlog keys and marks the pool active in the pool backlog index.
func (s *poolBacklogStore) EnqueuePoolBacklog(ctx context.Context, poolID, jobID, tenantID string, priority int64, frontOfTier bool) (bool, error) {
	if err := checkID("job", jobID); err != nil {
		return false, fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	keys, err := poolBacklogScriptKeys(poolID, tenantID)
	if err != nil {
		return false, fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	nowMs := s.store.nowMs()
	frontFlag := "0"
	if frontOfTier {
		frontFlag = "1"
	}
	score := backlogSortScore(priority, frontOfTier, nowMs)
	reply, err := s.store.pin.Run(ctx, ControlPoolBacklogEnqueue, keys, []any{nowMs, jobID, tenantID, score, frontFlag}, s.store.writePin)
	if err != nil {
		return false, translateControl(err)
	}
	added, err := int64Reply(reply)
	if err != nil {
		return false, err
	}
	if err := s.markActiveBacklogPool(ctx, poolID, nowMs); err != nil {
		return added == 1, err
	}
	return added == 1, nil
}

// RemovePoolBacklog atomically removes a job from the pool's same-slot backlog
// keys and decrements its tenant counter.
func (s *poolBacklogStore) RemovePoolBacklog(ctx context.Context, poolID, jobID, tenantID string) (bool, error) {
	if err := checkID("job", jobID); err != nil {
		return false, fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	if err := checkID("tenant", tenantID); err != nil {
		return false, fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	enqueuedKey, err := PoolBacklogEnqueuedKey(poolID)
	if err != nil {
		return false, fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	c, err := s.store.pin.Cmdable(ctx, enqueuedKey)
	if err != nil {
		return false, translateControl(err)
	}
	if _, err := c.HGet(ctx, enqueuedKey, jobID).Result(); errors.Is(err, redis.Nil) {
		return false, nil
	} else if err != nil {
		return false, translateControl(err)
	}
	keys, err := poolBacklogScriptKeys(poolID, tenantID)
	if err != nil {
		return false, fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	reply, err := s.store.pin.Run(ctx, ControlPoolBacklogRemove, keys, []any{jobID, tenantID}, s.store.writePin)
	if err != nil {
		return false, translateControl(err)
	}
	removed, err := int64Reply(reply)
	if err != nil {
		return false, err
	}
	return removed == 1, nil
}

// ListPoolBacklogCandidates fetches up to perTenantLimit queued jobs per active
// tenant in poolID (capped at totalLimit) using single-slot pipelines inside
// {pool:<pid>}, avoiding noisy-tenant head-of-line starvation.
func (s *poolBacklogStore) ListPoolBacklogCandidates(ctx context.Context, poolID string, perTenantLimit, totalLimit int) ([]PoolBacklogEntry, error) {
	if perTenantLimit < 1 || totalLimit < 1 {
		return nil, ErrBadInput
	}
	tenantsKey, err := PoolBacklogTenantsKey(poolID)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	enqueuedKey, err := PoolBacklogEnqueuedKey(poolID)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	preemptKey, err := PoolBacklogPreemptKey(poolID)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	c, err := s.store.pin.Cmdable(ctx, tenantsKey)
	if err != nil {
		return nil, err
	}
	tenantCounts, err := c.HGetAll(ctx, tenantsKey).Result()
	if err != nil {
		return nil, fmt.Errorf("redisstore: read backlog tenants for %q: %w", poolID, err)
	}
	if len(tenantCounts) == 0 {
		return []PoolBacklogEntry{}, nil
	}
	tenants := make([]string, 0, len(tenantCounts))
	for tid, rawCount := range tenantCounts {
		if n, parseErr := strconv.ParseInt(rawCount, 10, 64); parseErr == nil && n > 0 {
			tenants = append(tenants, tid)
		}
	}
	slices.Sort(tenants)
	if len(tenants) == 0 {
		return []PoolBacklogEntry{}, nil
	}
	return s.loadTenantBacklogWindow(ctx, c, poolID, tenants, enqueuedKey, preemptKey, perTenantLimit, totalLimit)
}

type backlogJobTenantPair struct {
	jobID    string
	tenantID string
}

func (s *poolBacklogStore) collectTenantBacklogPairs(
	ctx context.Context,
	c redis.Cmdable,
	poolID string,
	tenants []string,
	perTenantLimit, totalLimit int,
) ([]backlogJobTenantPair, error) {
	pipe := c.Pipeline()
	zCmds := make([]*redis.StringSliceCmd, len(tenants))
	for i, tid := range tenants {
		tk, err := PoolBacklogTenantKey(poolID, tid)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrBadInput, err)
		}
		zCmds[i] = pipe.ZRangeByScore(ctx, tk, &redis.ZRangeBy{Min: "-inf", Max: "+inf", Offset: 0, Count: int64(perTenantLimit)})
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil, fmt.Errorf("redisstore: load tenant backlog slices for %q: %w", poolID, err)
	}
	perTenant := make([][]string, len(tenants))
	maxDepth := 0
	for i, cmd := range zCmds {
		ids, err := cmd.Result()
		if err != nil && !errors.Is(err, redis.Nil) {
			return nil, fmt.Errorf("redisstore: tenant backlog range: %w", err)
		}
		if len(ids) > perTenantLimit {
			ids = ids[:perTenantLimit]
		}
		perTenant[i] = ids
		if len(ids) > maxDepth {
			maxDepth = len(ids)
		}
	}
	pairs := make([]backlogJobTenantPair, 0, min(totalLimit, len(tenants)*perTenantLimit))
	for depth := 0; depth < maxDepth; depth++ {
		for i, ids := range perTenant {
			if depth >= len(ids) {
				continue
			}
			pairs = append(pairs, backlogJobTenantPair{jobID: ids[depth], tenantID: tenants[i]})
			if len(pairs) >= totalLimit {
				return pairs, nil
			}
		}
	}
	return pairs, nil
}

func decodePoolBacklogEntry(p backlogJobTenantPair, enqVal, frontVal, stateVal any) PoolBacklogEntry {
	entry := PoolBacklogEntry{JobID: p.jobID, TenantID: p.tenantID}
	if raw, ok := enqVal.(string); ok {
		if ts, err := strconv.ParseInt(raw, 10, 64); err == nil {
			entry.EnqueuedAtMs = ts
		}
	}
	if raw, ok := frontVal.(string); ok && raw == "1" {
		entry.FrontOfTier = true
	}
	if raw, ok := stateVal.(string); ok && raw != "" {
		var st JobBacklogState
		if json.Unmarshal([]byte(raw), &st) == nil {
			entry.AttemptGeneration = st.AttemptGeneration
			entry.PreemptionCount = st.PreemptionCount
		}
	}
	return entry
}

func (s *poolBacklogStore) loadTenantBacklogWindow(
	ctx context.Context,
	c redis.Cmdable,
	poolID string,
	tenants []string,
	enqueuedKey, preemptKey string,
	perTenantLimit, totalLimit int,
) ([]PoolBacklogEntry, error) {
	pairs, err := s.collectTenantBacklogPairs(ctx, c, poolID, tenants, perTenantLimit, totalLimit)
	if err != nil || len(pairs) == 0 {
		return []PoolBacklogEntry{}, err
	}
	jobIDs := make([]string, len(pairs))
	frontFields := make([]string, len(pairs))
	stateFields := make([]string, len(pairs))
	for i, p := range pairs {
		jobIDs[i] = p.jobID
		frontFields[i] = "front:" + p.jobID
		stateFields[i] = "job:" + p.jobID
	}
	metaPipe := c.Pipeline()
	enqCmd := metaPipe.HMGet(ctx, enqueuedKey, jobIDs...)
	frontCmd := metaPipe.HMGet(ctx, preemptKey, frontFields...)
	stateCmd := metaPipe.HMGet(ctx, preemptKey, stateFields...)
	if _, err := metaPipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil, fmt.Errorf("redisstore: load backlog metadata for %q: %w", poolID, err)
	}
	enqVals, _ := enqCmd.Result()
	frontVals, _ := frontCmd.Result()
	stateVals, _ := stateCmd.Result()
	out := make([]PoolBacklogEntry, len(pairs))
	for i, p := range pairs {
		var enqVal, frontVal, stateVal any
		if i < len(enqVals) {
			enqVal = enqVals[i]
		}
		if i < len(frontVals) {
			frontVal = frontVals[i]
		}
		if i < len(stateVals) {
			stateVal = stateVals[i]
		}
		out[i] = decodePoolBacklogEntry(p, enqVal, frontVal, stateVal)
	}
	return out, nil
}

func (s *poolBacklogStore) markActiveBacklogPool(ctx context.Context, poolID string, nowMs int64) error {
	key := PoolBacklogActivePoolsKey()
	c, err := s.store.pin.Cmdable(ctx, key)
	if err != nil {
		return err
	}
	if err := c.ZAdd(ctx, key, redis.Z{Score: float64(nowMs), Member: poolID}).Err(); err != nil {
		return fmt.Errorf("redisstore: mark active backlog pool %q: %w", poolID, err)
	}
	return nil
}

// ClearActiveBacklogPoolIfEmpty removes poolID from the active backlog pool
// index when {pool:<pid>}:backlog has zero remaining entries.
func (s *poolBacklogStore) ClearActiveBacklogPoolIfEmpty(ctx context.Context, poolID string) error {
	backlogKey, err := PoolBacklogKey(poolID)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	pc, err := s.store.pin.Cmdable(ctx, backlogKey)
	if err != nil {
		return err
	}
	n, err := pc.ZCard(ctx, backlogKey).Result()
	if err != nil {
		return fmt.Errorf("redisstore: check backlog cardinality for %q: %w", poolID, err)
	}
	if n > 0 {
		return nil
	}
	activeKey := PoolBacklogActivePoolsKey()
	ac, err := s.store.pin.Cmdable(ctx, activeKey)
	if err != nil {
		return err
	}
	return ac.ZRem(ctx, activeKey, poolID).Err()
}

// SignalPoolCapacityWake records an immediate wake signal for poolID in the
// durable wake index so the leased backlog dispatcher drains it promptly.
func (s *poolBacklogStore) SignalPoolCapacityWake(ctx context.Context, poolID string) error {
	if err := checkID("pool", poolID); err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	key := PoolBacklogWakePoolsKey()
	c, err := s.store.pin.Cmdable(ctx, key)
	if err != nil {
		return err
	}
	if err := c.ZAdd(ctx, key, redis.Z{Score: float64(s.store.nowMs()), Member: poolID}).Err(); err != nil {
		return fmt.Errorf("redisstore: signal pool capacity wake %q: %w", poolID, err)
	}
	return nil
}

// PopPoolCapacityWakes returns up to limit woken pool IDs and clears them from
// the wake index.
func (s *poolBacklogStore) PopPoolCapacityWakes(ctx context.Context, limit int) ([]string, error) {
	if limit < 1 {
		return nil, ErrBadInput
	}
	key := PoolBacklogWakePoolsKey()
	c, err := s.store.pin.Cmdable(ctx, key)
	if err != nil {
		return nil, err
	}
	pools, err := c.ZRangeByScore(ctx, key, &redis.ZRangeBy{Min: "-inf", Max: "+inf", Offset: 0, Count: int64(limit)}).Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		return nil, fmt.Errorf("redisstore: read pool capacity wakes: %w", err)
	}
	if len(pools) == 0 {
		return []string{}, nil
	}
	members := make([]any, len(pools))
	for i, p := range pools {
		members[i] = p
	}
	if err := c.ZRem(ctx, key, members...).Err(); err != nil {
		return nil, fmt.Errorf("redisstore: clear pool capacity wakes: %w", err)
	}
	return pools, nil
}

// ListActiveBacklogPools returns pool IDs currently tracked as having backlog
// entries for bounded periodic fallback sweeps.
func (s *poolBacklogStore) ListActiveBacklogPools(ctx context.Context, limit int) ([]string, error) {
	if limit < 1 {
		return nil, ErrBadInput
	}
	key := PoolBacklogActivePoolsKey()
	c, err := s.store.pin.Cmdable(ctx, key)
	if err != nil {
		return nil, err
	}
	pools, err := c.ZRangeByScore(ctx, key, &redis.ZRangeBy{Min: "-inf", Max: "+inf", Offset: 0, Count: int64(limit)}).Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		return nil, fmt.Errorf("redisstore: list active backlog pools: %w", err)
	}
	return pools, nil
}
