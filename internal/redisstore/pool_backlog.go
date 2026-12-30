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

func (s *poolBacklogStore) loadTenantBacklogWindow(
	ctx context.Context,
	c redis.Cmdable,
	poolID string,
	tenants []string,
	enqueuedKey, preemptKey string,
	perTenantLimit, totalLimit int,
) ([]PoolBacklogEntry, error) {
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
	type pair struct{ jobID, tenantID string }
	pairs := make([]pair, 0, min(totalLimit, len(tenants)*perTenantLimit))
	for i, cmd := range zCmds {
		ids, err := cmd.Result()
		if err != nil && !errors.Is(err, redis.Nil) {
			return nil, fmt.Errorf("redisstore: tenant backlog range: %w", err)
		}
		if len(ids) > perTenantLimit {
			ids = ids[:perTenantLimit]
		}
		for _, jid := range ids {
			pairs = append(pairs, pair{jobID: jid, tenantID: tenants[i]})
			if len(pairs) >= totalLimit {
				break
			}
		}
		if len(pairs) >= totalLimit {
			break
		}
	}
	if len(pairs) == 0 {
		return []PoolBacklogEntry{}, nil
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
		entry := PoolBacklogEntry{JobID: p.jobID, TenantID: p.tenantID}
		if i < len(enqVals) {
			if raw, ok := enqVals[i].(string); ok {
				if ts, err := strconv.ParseInt(raw, 10, 64); err == nil {
					entry.EnqueuedAtMs = ts
				}
			}
		}
		if i < len(frontVals) {
			if raw, ok := frontVals[i].(string); ok && raw == "1" {
				entry.FrontOfTier = true
			}
		}
		if i < len(stateVals) {
			if raw, ok := stateVals[i].(string); ok && raw != "" {
				var st JobBacklogState
				if json.Unmarshal([]byte(raw), &st) == nil {
					entry.AttemptGeneration = st.AttemptGeneration
					entry.PreemptionCount = st.PreemptionCount
				}
			}
		}
		out[i] = entry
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

// RecordAttemptPreemption atomically records an in-flight preemption marker for
// attemptID in {pool:<pid>}:backlog:preempt using HSETNX so concurrent
// high-priority jobs cannot double-preempt the same victim attempt.
func (s *poolBacklogStore) RecordAttemptPreemption(ctx context.Context, poolID, attemptID string, rec PreemptionRecord) (bool, error) {
	if err := checkID("attempt", attemptID); err != nil {
		return false, fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	key, err := PoolBacklogPreemptKey(poolID)
	if err != nil {
		return false, fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	raw, err := json.Marshal(rec)
	if err != nil {
		return false, err
	}
	reply, err := s.store.pin.Run(ctx, ControlPoolBacklogPreempt, []string{key}, []any{"att:" + attemptID, string(raw)}, s.store.writePin)
	if err != nil {
		return false, translateControl(err)
	}
	created, err := int64Reply(reply)
	if err != nil {
		return false, err
	}
	return created == 1, nil
}

// LoadAttemptPreemption reads the in-flight preemption record for attemptID if present.
func (s *poolBacklogStore) LoadAttemptPreemption(ctx context.Context, poolID, attemptID string) (PreemptionRecord, bool, error) {
	var zero PreemptionRecord
	if err := checkID("attempt", attemptID); err != nil {
		return zero, false, fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	key, err := PoolBacklogPreemptKey(poolID)
	if err != nil {
		return zero, false, fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	c, err := s.store.pin.Cmdable(ctx, key)
	if err != nil {
		return zero, false, err
	}
	raw, err := c.HGet(ctx, key, "att:"+attemptID).Result()
	if errors.Is(err, redis.Nil) {
		return zero, false, nil
	}
	if err != nil {
		return zero, false, fmt.Errorf("redisstore: load attempt preemption %q: %w", attemptID, err)
	}
	var rec PreemptionRecord
	if err := json.Unmarshal([]byte(raw), &rec); err != nil {
		return zero, false, fmt.Errorf("redisstore: decode attempt preemption %q: %w", attemptID, err)
	}
	return rec, true, nil
}

// CompleteAttemptPreemption clears the in-flight preemption marker for
// attemptID and persists the victim job's incremented attempt generation and
// preemption count inside {pool:<pid>}:backlog:preempt.
func (s *poolBacklogStore) CompleteAttemptPreemption(ctx context.Context, poolID, attemptID, jobID string, nextGen, preemptCount int64) error {
	if err := checkID("attempt", attemptID); err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	if err := checkID("job", jobID); err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	key, err := PoolBacklogPreemptKey(poolID)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	raw, err := json.Marshal(JobBacklogState{
		AttemptGeneration: nextGen,
		PreemptionCount:   preemptCount,
		FrontOfTier:       true,
	})
	if err != nil {
		return err
	}
	c, err := s.store.pin.Cmdable(ctx, key)
	if err != nil {
		return err
	}
	pipe := c.Pipeline()
	pipe.HSet(ctx, key, "job:"+jobID, string(raw))
	pipe.HDel(ctx, key, "att:"+attemptID)
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return fmt.Errorf("redisstore: complete attempt preemption %q: %w", attemptID, err)
	}
	return nil
}

// LoadJobBacklogState returns the durable attempt generation and preemption
// count for jobID inside {pool:<pid>}:backlog:preempt.
func (s *poolBacklogStore) LoadJobBacklogState(ctx context.Context, poolID, jobID string) (JobBacklogState, error) {
	var zero JobBacklogState
	if err := checkID("job", jobID); err != nil {
		return zero, fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	key, err := PoolBacklogPreemptKey(poolID)
	if err != nil {
		return zero, fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	c, err := s.store.pin.Cmdable(ctx, key)
	if err != nil {
		return zero, err
	}
	raw, err := c.HGet(ctx, key, "job:"+jobID).Result()
	if errors.Is(err, redis.Nil) {
		return zero, nil
	}
	if err != nil {
		return zero, fmt.Errorf("redisstore: load job backlog state %q: %w", jobID, err)
	}
	var st JobBacklogState
	if err := json.Unmarshal([]byte(raw), &st); err != nil {
		return zero, fmt.Errorf("redisstore: decode job backlog state %q: %w", jobID, err)
	}
	return st, nil
}
