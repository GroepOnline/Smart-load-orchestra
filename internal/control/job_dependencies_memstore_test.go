package control

import (
	"context"
	"encoding/json"
	"slices"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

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
	for _, upID := range upstreamJobIDs {
		if m.jobDepsDownstream[upID] == nil {
			m.jobDepsDownstream[upID] = make(map[string]struct{})
		}
		m.jobDepsDownstream[upID][jobID] = struct{}{}
	}
	if job.State == domain.JobQueued {
		m.jobDepsWaiting[jobID] = struct{}{}
	}
	return nil
}

func (m *memStore) PruneWaitingDependentJob(_ context.Context, jobID string, force bool) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.jobDepsWaiting == nil {
		return false, nil
	}
	if _, exists := m.jobDepsWaiting[jobID]; !exists {
		return false, nil
	}
	if !force {
		if ent, ok := m.entities[domain.KindJob][jobID]; ok {
			var job domain.Job
			if err := json.Unmarshal(ent.payload, &job); err == nil && job.State == domain.JobQueued {
				return false, nil
			}
		}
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
