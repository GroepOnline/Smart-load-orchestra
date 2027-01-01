package control

import (
	"context"
	"encoding/json"
	"slices"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func (m *memStore) CreateJobBatchAdmission(_ context.Context, tenantID string, maxQueued, maxActive int64, entries []redisstore.JobBatchAdmissionEntry) error {
	if tenantID == "" || maxQueued < 0 || maxActive < 0 || len(entries) == 0 || len(entries) > MaxJobBatchSize {
		return redisstore.ErrBadInput
	}
	m.mu.Lock()
	hook := m.beforeBatchAdmission
	m.mu.Unlock()
	if hook != nil {
		if err := hook(tenantID, entries); err != nil {
			return err
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.entities[domain.KindJob] == nil {
		m.entities[domain.KindJob] = make(map[string]memEntry)
	}
	if m.jobDepsWaiting == nil {
		m.jobDepsWaiting = make(map[string]struct{})
	}
	if m.jobDepsDownstream == nil {
		m.jobDepsDownstream = make(map[string]map[string]struct{})
	}
	if m.jobDepsLineage == nil {
		m.jobDepsLineage = make(map[string]map[string]struct{})
	}
	decoded := make([]domain.Job, len(entries))
	seenIDs := make(map[string]struct{}, len(entries))
	for i, entry := range entries {
		job, err := decodeMemJobPayload(entry.Payload)
		if err != nil || job.ID == "" || job.TenantID != tenantID || job.State != domain.JobQueued {
			return redisstore.ErrBadInput
		}
		if _, dup := seenIDs[job.ID]; dup {
			return redisstore.ErrBadInput
		}
		seenIDs[job.ID] = struct{}{}
		if _, exists := m.entities[domain.KindJob][job.ID]; exists {
			return redisstore.ErrAlreadyExists
		}
		decoded[i] = job
	}
	counts := m.jobAdmissionCounts(tenantID)
	if maxActive > 0 && counts["active"] >= maxActive {
		return redisstore.ErrTenantQuotaExceeded
	}
	if maxQueued > 0 && counts["queued"]+int64(len(entries)) > maxQueued {
		return redisstore.ErrTenantQuotaExceeded
	}
	for i, entry := range entries {
		job := decoded[i]
		m.entities[domain.KindJob][job.ID] = memEntry{
			rev:       1,
			payload:   append(json.RawMessage(nil), entry.Payload...),
			lifecycle: m.nextLifecycleLocked(domain.KindJob, job.ID),
		}
		m.addJobFilterIndexesLocked(job)
		if prKey, ok := memJobPRIndexKey(job); ok {
			m.addSetMemberLocked(m.jobPRIdx, prKey, job.ID)
		}
		if dedupeKey, ok := memJobDedupeIndexKey(job); ok {
			m.addSetMemberLocked(m.jobDedupeIdx, dedupeKey, job.ID)
		}
		if len(entry.UpstreamJobIDs) > 0 {
			m.jobDepsWaiting[job.ID] = struct{}{}
			for _, upID := range entry.UpstreamJobIDs {
				if m.jobDepsDownstream[upID] == nil {
					m.jobDepsDownstream[upID] = make(map[string]struct{})
				}
				m.jobDepsDownstream[upID][job.ID] = struct{}{}
				if m.jobDepsLineage[upID] == nil {
					m.jobDepsLineage[upID] = make(map[string]struct{})
				}
				m.jobDepsLineage[upID][job.ID] = struct{}{}
			}
		}
	}
	counts["queued"] += int64(len(entries))
	m.recordMemMatrixGroupsLocked(decoded)
	m.writes++
	return nil
}

func (m *memStore) recordMemMatrixGroupsLocked(decoded []domain.Job) {
	if m.jobMatrixGroups == nil {
		m.jobMatrixGroups = make(map[string]redisstore.JobMatrixGroupState)
	}
	if m.jobMatrixActive == nil {
		m.jobMatrixActive = make(map[string]struct{})
	}
	var order []string
	byID := make(map[string]*redisstore.JobMatrixGroupState)
	for _, job := range decoded {
		if job.MatrixGroupID == nil || *job.MatrixGroupID == "" {
			continue
		}
		gid := *job.MatrixGroupID
		grp, ok := byID[gid]
		if !ok {
			var mp int64
			if job.MaxParallel != nil {
				mp = *job.MaxParallel
			}
			grp = &redisstore.JobMatrixGroupState{
				GroupID:     gid,
				FailFast:    job.FailFast != nil && *job.FailFast,
				MaxParallel: mp,
				Found:       true,
			}
			byID[gid] = grp
			order = append(order, gid)
		}
		grp.Members = append(grp.Members, job.ID)
	}
	for _, gid := range order {
		grp := byID[gid]
		if grp.MaxParallel > 0 {
			limit := min(int(grp.MaxParallel), len(grp.Members))
			grp.Active = append([]string{}, grp.Members[:limit]...)
			grp.Pending = append([]string{}, grp.Members[limit:]...)
		}
		m.jobMatrixGroups[gid] = *grp
		if grp.FailFast || grp.MaxParallel > 0 {
			m.jobMatrixActive[gid] = struct{}{}
		}
	}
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
	if m.jobDepsLineage == nil {
		m.jobDepsLineage = make(map[string]map[string]struct{})
	}
	if job.State != domain.JobQueued {
		return nil
	}
	for _, upID := range upstreamJobIDs {
		if m.jobDepsDownstream[upID] == nil {
			m.jobDepsDownstream[upID] = make(map[string]struct{})
		}
		m.jobDepsDownstream[upID][jobID] = struct{}{}
		if m.jobDepsLineage[upID] == nil {
			m.jobDepsLineage[upID] = make(map[string]struct{})
		}
		m.jobDepsLineage[upID][jobID] = struct{}{}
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

func (m *memStore) ListJobDependencyLineage(_ context.Context, upstreamJobID, cursor string, limit int) ([]string, string, error) {
	if limit < 1 {
		return nil, "", redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	set := m.jobDepsLineage[upstreamJobID]
	return memSortedSetPage(set, cursor, limit), memSortedSetNextCursor(set, cursor, limit), nil
}

func (m *memStore) ListJobDependencyIndexBatch(_ context.Context, reqs []redisstore.JobDependencyScanRequest) ([]redisstore.JobDependencyScanPage, error) {
	if len(reqs) == 0 {
		return nil, nil
	}
	for _, req := range reqs {
		if req.Limit < 1 {
			return nil, redisstore.ErrBadInput
		}
		switch req.Kind {
		case redisstore.JobDependencyIndexLineage, redisstore.JobDependencyIndexDownstream:
		default:
			return nil, redisstore.ErrBadInput
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	pages := make([]redisstore.JobDependencyScanPage, len(reqs))
	for i, req := range reqs {
		var set map[string]struct{}
		if req.Kind == redisstore.JobDependencyIndexLineage {
			set = m.jobDepsLineage[req.UpstreamJobID]
		} else {
			set = m.jobDepsDownstream[req.UpstreamJobID]
		}
		pages[i] = redisstore.JobDependencyScanPage{
			Members:    memSortedSetPage(set, req.Cursor, req.Limit),
			NextCursor: memSortedSetNextCursor(set, req.Cursor, req.Limit),
		}
	}
	return pages, nil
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

func (m *memStore) LoadJobMatrixGroupState(_ context.Context, groupID string) (redisstore.JobMatrixGroupState, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	st, ok := m.jobMatrixGroups[groupID]
	if !ok {
		return redisstore.JobMatrixGroupState{GroupID: groupID, Found: false}, nil
	}
	cp := st
	cp.Members = slices.Clone(st.Members)
	cp.Active = slices.Clone(st.Active)
	cp.Pending = slices.Clone(st.Pending)
	return cp, nil
}

func (m *memStore) ScanActiveJobMatrixGroups(_ context.Context, cursor string, limit int) ([]string, string, error) {
	if limit < 1 {
		return nil, "", redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return memSortedSetPage(m.jobMatrixActive, cursor, limit), memSortedSetNextCursor(m.jobMatrixActive, cursor, limit), nil
}

func (m *memStore) ReconcileJobMatrixGroupSlots(_ context.Context, groupID string, terminalIDs []string, pruneGroup bool) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	st, ok := m.jobMatrixGroups[groupID]
	if !ok {
		if pruneGroup {
			delete(m.jobMatrixActive, groupID)
		}
		return nil, nil
	}
	term := make(map[string]struct{}, len(terminalIDs))
	for _, id := range terminalIDs {
		term[id] = struct{}{}
	}
	nextActive := make([]string, 0, len(st.Active))
	for _, id := range st.Active {
		if _, done := term[id]; !done {
			nextActive = append(nextActive, id)
		}
	}
	nextPending := make([]string, 0, len(st.Pending))
	for _, id := range st.Pending {
		if _, done := term[id]; !done {
			nextPending = append(nextPending, id)
		}
	}
	var promoted []string
	if !pruneGroup && st.MaxParallel > 0 {
		for int64(len(nextActive)) < st.MaxParallel && len(nextPending) > 0 {
			cand := nextPending[0]
			nextPending = nextPending[1:]
			nextActive = append(nextActive, cand)
			promoted = append(promoted, cand)
		}
	}
	st.Active = nextActive
	st.Pending = nextPending
	m.jobMatrixGroups[groupID] = st
	if pruneGroup {
		delete(m.jobMatrixActive, groupID)
	}
	return promoted, nil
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
