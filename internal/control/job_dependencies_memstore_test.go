package control

import (
	"context"
	"encoding/json"
	"slices"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func (m *memStore) CreateJobBatchAdmission(_ context.Context, tenantID string, maxQueued int64, items []redisstore.JobBatchAdmissionItem) error {
	if tenantID == "" || maxQueued < 0 || len(items) == 0 {
		return redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.entities[domain.KindJob] == nil {
		m.entities[domain.KindJob] = make(map[string]memEntry)
	}
	decoded := make([]domain.Job, len(items))
	seen := make(map[string]struct{}, len(items))
	for i, item := range items {
		job, err := decodeMemJobPayload(item.Payload)
		if err != nil || job.ID == "" {
			return redisstore.ErrBadInput
		}
		if _, dup := seen[job.ID]; dup {
			return redisstore.ErrBadInput
		}
		seen[job.ID] = struct{}{}
		if _, exists := m.entities[domain.KindJob][job.ID]; exists {
			return redisstore.ErrAlreadyExists
		}
		if job.Impact != nil && job.Impact.SourceEvent != nil && job.Impact.SourceEvent.EventType == "pull_request" {
			barrierKey, err := redisstore.PullRequestAdmissionBarrierKey(job.Impact.RepositoryID, int64(job.Impact.SourceEvent.PullNumber))
			if err != nil {
				return redisstore.ErrBadInput
			}
			if barrier, ok := m.prBarriers[barrierKey]; ok && barrier.expiresAt.After(m.clock.Now()) {
				return redisstore.ErrAdmissionBarrierHeld
			}
		}
		decoded[i] = job
	}
	counts := m.jobAdmissionCounts(tenantID)
	if maxQueued > 0 && counts["queued"]+int64(len(items)) > maxQueued {
		return redisstore.ErrTenantQuotaExceeded
	}
	if m.jobDepsWaiting == nil {
		m.jobDepsWaiting = make(map[string]struct{})
	}
	if m.jobDepsDownstream == nil {
		m.jobDepsDownstream = make(map[string]map[string]struct{})
	}
	for i, item := range items {
		job := decoded[i]
		m.entities[domain.KindJob][job.ID] = memEntry{rev: 1, payload: append(json.RawMessage(nil), item.Payload...), lifecycle: m.nextLifecycleLocked(domain.KindJob, job.ID)}
		m.addJobFilterIndexesLocked(job)
		if prKey, ok := memJobPRIndexKey(job); ok {
			m.addSetMemberLocked(m.jobPRIdx, prKey, job.ID)
		}
		if dedupeKey, ok := memJobDedupeIndexKey(job); ok {
			m.addSetMemberLocked(m.jobDedupeIdx, dedupeKey, job.ID)
		}
		if len(item.UpstreamJobIDs) > 0 {
			for _, upID := range item.UpstreamJobIDs {
				if m.jobDepsDownstream[upID] == nil {
					m.jobDepsDownstream[upID] = make(map[string]struct{})
				}
				m.jobDepsDownstream[upID][job.ID] = struct{}{}
			}
			m.jobDepsWaiting[job.ID] = struct{}{}
		}
	}
	counts["queued"] += int64(len(items))
	m.writes++
	return nil
}

func (m *memStore) RegisterJobDependencies(_ context.Context, jobID string, upstreamJobIDs []string) error {
	if len(upstreamJobIDs) == 0 {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	ent, ok := m.entities[domain.KindJob][jobID]
	if !ok {
		return redisstore.ErrNotFound
	}
	var job domain.Job
	if err := json.Unmarshal(ent.payload, &job); err != nil {
		return redisstore.ErrBadInput
	}
	if m.jobDepsWaiting == nil {
		m.jobDepsWaiting = make(map[string]struct{})
	}
	if m.jobDepsDownstream == nil {
		m.jobDepsDownstream = make(map[string]map[string]struct{})
	}
	if job.State != domain.JobQueued {
		return nil
	}
	for _, upID := range upstreamJobIDs {
		if m.jobDepsDownstream[upID] == nil {
			m.jobDepsDownstream[upID] = make(map[string]struct{})
		}
		m.jobDepsDownstream[upID][jobID] = struct{}{}
	}
	m.jobDepsWaiting[jobID] = struct{}{}
	return nil
}

func (m *memStore) PruneWaitingDependentJob(_ context.Context, jobID string, upstreamJobIDs []string, force bool) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !force {
		if ent, ok := m.entities[domain.KindJob][jobID]; ok {
			var job domain.Job
			if err := json.Unmarshal(ent.payload, &job); err == nil && job.State == domain.JobQueued {
				return false, nil
			}
		}
	}
	for _, upID := range upstreamJobIDs {
		if set := m.jobDepsDownstream[upID]; set != nil {
			delete(set, jobID)
			if len(set) == 0 {
				delete(m.jobDepsDownstream, upID)
			}
		}
	}
	if m.jobDepsWaiting == nil {
		return false, nil
	}
	if _, exists := m.jobDepsWaiting[jobID]; !exists {
		return false, nil
	}
	delete(m.jobDepsWaiting, jobID)
	return true, nil
}

func (m *memStore) ScanWaitingDependentJobIDs(_ context.Context, cursor string, limit int) ([]string, string, error) {
	if limit < 1 {
		return nil, "", redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return memSortedSetPage(m.jobDepsWaiting, cursor, limit), memSortedSetNextCursor(m.jobDepsWaiting, cursor, limit), nil
}

func (m *memStore) ListDependentJobIDs(_ context.Context, upstreamJobID, cursor string, limit int) ([]string, string, error) {
	if limit < 1 {
		return nil, "", redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	set := m.jobDepsDownstream[upstreamJobID]
	return memSortedSetPage(set, cursor, limit), memSortedSetNextCursor(set, cursor, limit), nil
}

func (m *memStore) markDirtyJobUpstreamLocked(upstreamJobID string) {
	if len(m.jobDepsDownstream[upstreamJobID]) == 0 {
		return
	}
	if m.jobDepsDirty == nil {
		m.jobDepsDirty = make(map[string]struct{})
	}
	m.jobDepsDirty[upstreamJobID] = struct{}{}
}

func (m *memStore) ScanDirtyDependencyUpstreamIDs(_ context.Context, cursor string, limit int) ([]string, string, error) {
	if limit < 1 {
		return nil, "", redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return memSortedSetPage(m.jobDepsDirty, cursor, limit), memSortedSetNextCursor(m.jobDepsDirty, cursor, limit), nil
}

func (m *memStore) ClearDirtyDependencyUpstreamIDs(_ context.Context, upstreamJobIDs ...string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, id := range upstreamJobIDs {
		delete(m.jobDepsDirty, id)
	}
	return nil
}

func memSortedSetMembers(set map[string]struct{}, cursor string) []string {
	if len(set) == 0 {
		return nil
	}
	ids := make([]string, 0, len(set))
	for id := range set {
		if cursor == "" || id > cursor {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids
}

func memSortedSetPage(set map[string]struct{}, cursor string, limit int) []string {
	ids := memSortedSetMembers(set, cursor)
	if len(ids) > limit {
		return ids[:limit]
	}
	return ids
}

func memSortedSetNextCursor(set map[string]struct{}, cursor string, limit int) string {
	ids := memSortedSetMembers(set, cursor)
	if len(ids) > limit {
		return ids[limit-1]
	}
	return ""
}
