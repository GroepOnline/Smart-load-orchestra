package control

import (
	"cmp"
	"context"
	"encoding/json"
	"slices"
	"sync"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type memBacklogState struct {
	mu          sync.Mutex
	entries     map[string]map[string]redisstore.PoolBacklogEntry
	priorities  map[string]map[string]int64
	activePools map[string]int64
	wakePools   map[string]int64
	preemptAtt  map[string]redisstore.PreemptionRecord
	jobState    map[string]redisstore.JobBacklogState
}

var memBacklogRegistry sync.Map

func (m *memStore) backlog() *memBacklogState {
	if v, ok := memBacklogRegistry.Load(m); ok {
		return v.(*memBacklogState)
	}
	st := &memBacklogState{
		entries:     map[string]map[string]redisstore.PoolBacklogEntry{},
		priorities:  map[string]map[string]int64{},
		activePools: map[string]int64{},
		wakePools:   map[string]int64{},
		preemptAtt:  map[string]redisstore.PreemptionRecord{},
		jobState:    map[string]redisstore.JobBacklogState{},
	}
	actual, _ := memBacklogRegistry.LoadOrStore(m, st)
	return actual.(*memBacklogState)
}

func (m *memStore) EnqueuePoolBacklog(_ context.Context, poolID, jobID, tenantID string, priority int64, frontOfTier bool) (bool, error) {
	b := m.backlog()
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.entries[poolID] == nil {
		b.entries[poolID] = map[string]redisstore.PoolBacklogEntry{}
		b.priorities[poolID] = map[string]int64{}
	}
	nowMs := m.clock.Now().UnixMilli()
	b.activePools[poolID] = nowMs
	b.priorities[poolID][jobID] = priority
	if existing, ok := b.entries[poolID][jobID]; ok {
		if frontOfTier {
			existing.FrontOfTier = true
		}
		b.entries[poolID][jobID] = existing
		return false, nil
	}
	jst := b.jobState[poolID+":"+jobID]
	b.entries[poolID][jobID] = redisstore.PoolBacklogEntry{
		JobID:             jobID,
		TenantID:          tenantID,
		EnqueuedAtMs:      nowMs,
		FrontOfTier:       frontOfTier || jst.FrontOfTier,
		AttemptGeneration: jst.AttemptGeneration,
		PreemptionCount:   jst.PreemptionCount,
	}
	return true, nil
}

func (m *memStore) RemovePoolBacklog(_ context.Context, poolID, jobID, _ string) (bool, error) {
	b := m.backlog()
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.entries[poolID] == nil {
		return false, nil
	}
	if _, ok := b.entries[poolID][jobID]; !ok {
		return false, nil
	}
	delete(b.entries[poolID], jobID)
	delete(b.priorities[poolID], jobID)
	return true, nil
}

func (m *memStore) ListPoolBacklogCandidates(_ context.Context, poolID string, perTenantLimit, totalLimit int) ([]redisstore.PoolBacklogEntry, error) {
	b := m.backlog()
	b.mu.Lock()
	defer b.mu.Unlock()
	byTenant := map[string][]redisstore.PoolBacklogEntry{}
	for jid, entry := range b.entries[poolID] {
		jst := b.jobState[poolID+":"+jid]
		entry.AttemptGeneration = jst.AttemptGeneration
		entry.PreemptionCount = jst.PreemptionCount
		byTenant[entry.TenantID] = append(byTenant[entry.TenantID], entry)
	}
	tenants := make([]string, 0, len(byTenant))
	for tid := range byTenant {
		tenants = append(tenants, tid)
	}
	slices.Sort(tenants)
	var out []redisstore.PoolBacklogEntry
	for _, tid := range tenants {
		items := byTenant[tid]
		slices.SortFunc(items, func(a, c redisstore.PoolBacklogEntry) int {
			pa := b.priorities[poolID][a.JobID]
			pc := b.priorities[poolID][c.JobID]
			if d := cmp.Compare(pc, pa); d != 0 {
				return d
			}
			if a.FrontOfTier != c.FrontOfTier {
				if a.FrontOfTier {
					return -1
				}
				return 1
			}
			if d := cmp.Compare(a.EnqueuedAtMs, c.EnqueuedAtMs); d != 0 {
				return d
			}
			return cmp.Compare(a.JobID, c.JobID)
		})
		if len(items) > perTenantLimit {
			items = items[:perTenantLimit]
		}
		for _, it := range items {
			out = append(out, it)
			if len(out) >= totalLimit {
				return out, nil
			}
		}
	}
	return out, nil
}

func (m *memStore) ClearActiveBacklogPoolIfEmpty(_ context.Context, poolID string) error {
	b := m.backlog()
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.entries[poolID]) == 0 {
		delete(b.activePools, poolID)
	}
	return nil
}

func (m *memStore) SignalPoolCapacityWake(_ context.Context, poolID string) error {
	b := m.backlog()
	b.mu.Lock()
	defer b.mu.Unlock()
	b.wakePools[poolID] = m.clock.Now().UnixMilli()
	return nil
}

func (m *memStore) PopPoolCapacityWakes(_ context.Context, limit int) ([]string, error) {
	b := m.backlog()
	b.mu.Lock()
	defer b.mu.Unlock()
	pools := make([]string, 0, len(b.wakePools))
	for pid := range b.wakePools {
		pools = append(pools, pid)
	}
	slices.Sort(pools)
	if len(pools) > limit {
		pools = pools[:limit]
	}
	for _, pid := range pools {
		delete(b.wakePools, pid)
	}
	return pools, nil
}

func (m *memStore) ListActiveBacklogPools(_ context.Context, limit int) ([]string, error) {
	b := m.backlog()
	b.mu.Lock()
	defer b.mu.Unlock()
	pools := make([]string, 0, len(b.activePools))
	for pid := range b.activePools {
		pools = append(pools, pid)
	}
	slices.Sort(pools)
	if len(pools) > limit {
		pools = pools[:limit]
	}
	return pools, nil
}

func (m *memStore) RecordAttemptPreemption(_ context.Context, poolID, attemptID string, rec redisstore.PreemptionRecord) (bool, error) {
	b := m.backlog()
	b.mu.Lock()
	defer b.mu.Unlock()
	key := poolID + ":" + attemptID
	if _, exists := b.preemptAtt[key]; exists {
		return false, nil
	}
	b.preemptAtt[key] = rec
	return true, nil
}

func (m *memStore) LoadAttemptPreemption(_ context.Context, poolID, attemptID string) (redisstore.PreemptionRecord, bool, error) {
	b := m.backlog()
	b.mu.Lock()
	defer b.mu.Unlock()
	rec, ok := b.preemptAtt[poolID+":"+attemptID]
	return rec, ok, nil
}

func (m *memStore) ClearAttemptPreemption(_ context.Context, poolID, attemptID string) error {
	b := m.backlog()
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.preemptAtt, poolID+":"+attemptID)
	return nil
}

func (m *memStore) CompleteAttemptPreemption(_ context.Context, poolID, attemptID, jobID string, nextGen, preemptCount int64) error {
	b := m.backlog()
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.preemptAtt, poolID+":"+attemptID)
	b.jobState[poolID+":"+jobID] = redisstore.JobBacklogState{
		AttemptGeneration: nextGen,
		PreemptionCount:   preemptCount,
		FrontOfTier:       true,
	}
	return nil
}

func (m *memStore) LoadJobBacklogState(_ context.Context, poolID, jobID string) (redisstore.JobBacklogState, error) {
	b := m.backlog()
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.jobState[poolID+":"+jobID], nil
}

func (m *memStore) LoadPreemptionStateBatch(_ context.Context, poolID string, jobIDs, attemptIDs []string) (redisstore.PreemptionStateBatch, error) {
	b := m.backlog()
	b.mu.Lock()
	defer b.mu.Unlock()
	out := redisstore.PreemptionStateBatch{
		JobStates:          make(map[string]redisstore.JobBacklogState, len(jobIDs)),
		AttemptPreemptions: make(map[string]redisstore.PreemptionRecord, len(attemptIDs)),
	}
	for _, jobID := range jobIDs {
		if st, ok := b.jobState[poolID+":"+jobID]; ok {
			out.JobStates[jobID] = st
		}
	}
	for _, attID := range attemptIDs {
		if rec, ok := b.preemptAtt[poolID+":"+attID]; ok {
			out.AttemptPreemptions[attID] = rec
		}
	}
	return out, nil
}

func (m *memStore) ListActiveAttempts(_ context.Context, cursor string, limit int) ([]json.RawMessage, string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	ents := m.entities[domain.KindAttempt]
	ids := make([]string, 0, len(ents))
	for id, ent := range ents {
		if cursor != "" && id <= cursor {
			continue
		}
		var att domain.Attempt
		if json.Unmarshal(ent.payload, &att) != nil {
			continue
		}
		if att.State == domain.AttemptOffered || att.State == domain.AttemptClaimed || att.State == domain.AttemptRunning {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	next := ""
	if len(ids) > limit {
		ids = ids[:limit]
		next = ids[len(ids)-1]
	}
	out := make([]json.RawMessage, len(ids))
	for i, id := range ids {
		out[i] = append(json.RawMessage(nil), ents[id].payload...)
	}
	return out, next, nil
}
