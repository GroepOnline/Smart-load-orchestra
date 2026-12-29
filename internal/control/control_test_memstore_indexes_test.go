package control

import (
	"context"
	"encoding/json"
	"slices"
	"strconv"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func (m *memStore) addSetMemberLocked(buckets map[string]map[string]struct{}, key, id string) {
	if key == "" || id == "" {
		return
	}
	bucket := buckets[key]
	if bucket == nil {
		bucket = make(map[string]struct{})
		buckets[key] = bucket
	}
	bucket[id] = struct{}{}
}

func (m *memStore) removeSetMemberLocked(buckets map[string]map[string]struct{}, key, id string) {
	if key == "" || id == "" {
		return
	}
	bucket := buckets[key]
	if bucket == nil {
		return
	}
	delete(bucket, id)
	if len(bucket) == 0 {
		delete(buckets, key)
	}
}

func (m *memStore) removeJobSecondaryIndexesLocked(job domain.Job) {
	if prKey, ok := memJobPRIndexKey(job); ok {
		m.removeSetMemberLocked(m.jobPRIdx, prKey, job.ID)
	}
	if dedupeKey, ok := memJobDedupeIndexKey(job); ok {
		m.removeSetMemberLocked(m.jobDedupeIdx, dedupeKey, job.ID)
	}
}

func memJobFilterKeys(job domain.Job) []string {
	keys := make([]string, 0, 4)
	if job.State != "" {
		if k, err := redisstore.JobStateIndexKey(job.State); err == nil {
			keys = append(keys, k)
		}
	}
	if job.TenantID != "" {
		if k, err := redisstore.JobTenantIndexKey(job.TenantID); err == nil {
			keys = append(keys, k)
		}
	}
	if job.Impact != nil && job.Impact.RepositoryID >= 1 {
		if k, err := redisstore.JobRepositoryIndexKey(job.Impact.RepositoryID); err == nil {
			keys = append(keys, k)
		}
	}
	if job.PoolID != "" {
		if k, err := redisstore.JobPoolIndexKey(job.PoolID); err == nil {
			keys = append(keys, k)
		}
	}
	return keys
}

func (m *memStore) addJobFilterIndexesLocked(job domain.Job) {
	for _, key := range memJobFilterKeys(job) {
		m.addSetMemberLocked(m.jobFilterIdx, key, job.ID)
	}
}

func (m *memStore) removeJobFilterIndexesLocked(job domain.Job) {
	for _, key := range memJobFilterKeys(job) {
		m.removeSetMemberLocked(m.jobFilterIdx, key, job.ID)
	}
}

func memJobFilterIndexKey(idx redisstore.JobFilterIndex) (string, error) {
	switch idx.Kind {
	case redisstore.JobFilterState:
		return redisstore.JobStateIndexKey(idx.State)
	case redisstore.JobFilterTenant:
		return redisstore.JobTenantIndexKey(idx.TenantID)
	case redisstore.JobFilterRepository:
		return redisstore.JobRepositoryIndexKey(idx.RepositoryID)
	case redisstore.JobFilterPool:
		return redisstore.JobPoolIndexKey(idx.PoolID)
	default:
		return "", redisstore.ErrBadInput
	}
}

func (m *memStore) syncJobConcQueuedAfterReleaseLocked(job domain.Job) {
	member, ok := memJobConcQueuedMember(job)
	if !ok {
		return
	}
	key, ok := memJobConcurrencyKey(job)
	if !ok {
		return
	}
	state := m.jobConcurrency[key]
	if state.Holder == "" && len(state.Pending) == 0 {
		delete(m.jobConcQueued, member)
		return
	}
	m.jobConcQueued[member] = struct{}{}
}

func (m *memStore) releaseJobConcurrencyKeyLocked(key, id string) {
	state := copyJobConcurrencyState(m.jobConcurrency[key])
	state.Pending = removeMemPendingJob(state.Pending, id)
	if state.Holder == id {
		if len(state.Pending) > 0 {
			state.Holder = state.Pending[0].ID
			state.Pending = state.Pending[1:]
		} else {
			state.Holder = ""
		}
	}
	m.jobConcurrency[key] = state
}

func (m *memStore) releaseJobConcurrencyJobLocked(job domain.Job) {
	if key, ok := memJobConcurrencyKey(job); ok {
		m.releaseJobConcurrencyKeyLocked(key, job.ID)
		m.syncJobConcQueuedAfterReleaseLocked(job)
		return
	}
	for key := range m.jobConcurrency {
		m.releaseJobConcurrencyKeyLocked(key, job.ID)
	}
}

func (m *memStore) LoadJobConcurrencyState(_ context.Context, repositoryID int64, group string) (redisstore.JobConcurrencyState, error) {
	if repositoryID < 1 || repositoryID > 9007199254740991 {
		return redisstore.JobConcurrencyState{}, redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return copyJobConcurrencyState(m.jobConcurrency[strconv.FormatInt(repositoryID, 10)+"\x00"+strings.ToLower(group)]), nil
}

func (m *memStore) PromoteJobConcurrency(_ context.Context, repositoryID int64, group string) (string, error) {
	if repositoryID < 1 || repositoryID > 9007199254740991 {
		return "", redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	key := strconv.FormatInt(repositoryID, 10) + "\x00" + strings.ToLower(group)
	state := copyJobConcurrencyState(m.jobConcurrency[key])
	member, _ := redisstore.JobConcurrencyQueuedMember(repositoryID, group)
	if state.Holder != "" || len(state.Pending) == 0 {
		if state.Holder == "" && len(state.Pending) == 0 && member != "" {
			delete(m.jobConcQueued, member)
		}
		return "", nil
	}
	promoted := state.Pending[0].ID
	state.Holder = promoted
	state.Pending = state.Pending[1:]
	m.jobConcurrency[key] = state
	if member != "" {
		m.jobConcQueued[member] = struct{}{}
	}
	return promoted, nil
}

func (m *memStore) ReleaseStaleJobConcurrencyHolder(_ context.Context, repositoryID int64, group, expectedHolderID string) (string, error) {
	if repositoryID < 1 || repositoryID > 9007199254740991 || expectedHolderID == "" {
		return "", redisstore.ErrBadInput
	}
	member, err := redisstore.JobConcurrencyQueuedMember(repositoryID, group)
	if err != nil {
		return "", err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	key := strconv.FormatInt(repositoryID, 10) + "\x00" + strings.ToLower(group)
	state := copyJobConcurrencyState(m.jobConcurrency[key])
	if state.Holder != "" && state.Holder != expectedHolderID {
		return "", nil
	}
	if len(state.Pending) == 0 {
		delete(m.jobConcurrency, key)
		delete(m.jobConcQueued, member)
		return "", nil
	}
	promoted := state.Pending[0].ID
	state.Holder = promoted
	state.Pending = state.Pending[1:]
	m.jobConcurrency[key] = state
	m.jobConcQueued[member] = struct{}{}
	return promoted, nil
}

func scanMemStringSet(set map[string]struct{}, cursor string, limit int) ([]string, string, error) {
	if limit < 1 {
		return nil, "", redisstore.ErrBadInput
	}
	if strings.ContainsAny(cursor, "{}") {
		return nil, "", redisstore.ErrBadInput
	}
	members := make([]string, 0, len(set))
	for item := range set {
		if cursor == "" || item > cursor {
			members = append(members, item)
		}
	}
	slices.Sort(members)
	out := make([]string, 0, min(limit, len(members)))
	var next string
	for i, item := range members {
		if i == limit {
			next = members[i-1]
			break
		}
		out = append(out, item)
	}
	return out, next, nil
}

func (m *memStore) ScanQueuedJobConcurrencyGroups(_ context.Context, cursor string, limit int) ([]redisstore.JobConcurrencyGroupRef, string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	members, next, err := scanMemStringSet(m.jobConcQueued, cursor, limit)
	if err != nil {
		return nil, "", err
	}
	refs := make([]redisstore.JobConcurrencyGroupRef, 0, len(members))
	for _, member := range members {
		repoID, group, err := redisstore.ParseJobConcurrencyQueuedMember(member)
		if err != nil {
			continue
		}
		refs = append(refs, redisstore.JobConcurrencyGroupRef{RepositoryID: repoID, Group: group})
	}
	return refs, next, nil
}

func (m *memStore) PruneQueuedJobConcurrencyGroup(ctx context.Context, repositoryID int64, group string) error {
	return m.PruneIdleJobConcurrencyGroup(ctx, repositoryID, group, "")
}

func (m *memStore) PruneIdleJobConcurrencyGroup(_ context.Context, repositoryID int64, group, activeHolderID string) error {
	member, err := redisstore.JobConcurrencyQueuedMember(repositoryID, group)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	key := strconv.FormatInt(repositoryID, 10) + "\x00" + strings.ToLower(group)
	state := m.jobConcurrency[key]
	if len(state.Pending) > 0 {
		return nil
	}
	if state.Holder == "" || (activeHolderID != "" && state.Holder == activeHolderID) {
		delete(m.jobConcQueued, member)
	}
	return nil
}

func (m *memStore) ListPullRequestJobIDs(_ context.Context, repositoryID, pullNumber int64, cursor string, limit int) ([]string, string, error) {
	key, err := redisstore.JobPullRequestIndexKey(repositoryID, pullNumber)
	if err != nil {
		return nil, "", err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return scanMemStringSet(m.jobPRIdx[key], cursor, limit)
}

func (m *memStore) PrunePullRequestJobIDs(_ context.Context, repositoryID, pullNumber int64, jobIDs ...string) error {
	key, err := redisstore.JobPullRequestIndexKey(repositoryID, pullNumber)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, id := range jobIDs {
		m.removeSetMemberLocked(m.jobPRIdx, key, id)
	}
	return nil
}

func memDedupeIndexKeyForQuery(tenantID, impactIdentitySHA256, idempotencyKey string, isImpact bool) (string, error) {
	if isImpact {
		return redisstore.JobDedupeImpactIndexKey(tenantID, impactIdentitySHA256)
	}
	return redisstore.JobDedupeIdempotencyIndexKey(tenantID, idempotencyKey)
}

func (m *memStore) ListJobDedupeIDs(_ context.Context, tenantID, impactIdentitySHA256, idempotencyKey string, isImpact bool, cursor string, limit int) ([]string, string, error) {
	key, err := memDedupeIndexKeyForQuery(tenantID, impactIdentitySHA256, idempotencyKey, isImpact)
	if err != nil {
		return nil, "", err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return scanMemStringSet(m.jobDedupeIdx[key], cursor, limit)
}

func (m *memStore) PruneJobDedupeIDs(_ context.Context, tenantID, impactIdentitySHA256, idempotencyKey string, isImpact bool, jobIDs ...string) error {
	key, err := memDedupeIndexKeyForQuery(tenantID, impactIdentitySHA256, idempotencyKey, isImpact)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.pruneDedupeErr != nil {
		return m.pruneDedupeErr
	}
	for _, id := range jobIDs {
		m.removeSetMemberLocked(m.jobDedupeIdx, key, id)
	}
	return nil
}

func (m *memStore) ListJobFilterIDs(_ context.Context, idx redisstore.JobFilterIndex, cursor string, limit int) ([]string, string, error) {
	key, err := memJobFilterIndexKey(idx)
	if err != nil {
		return nil, "", err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return scanMemStringSet(m.jobFilterIdx[key], cursor, limit)
}

func (m *memStore) JobFilterIndexCardinalities(_ context.Context, indexes []redisstore.JobFilterIndex) ([]int64, error) {
	if len(indexes) == 0 {
		return nil, nil
	}
	keys := make([]string, len(indexes))
	for i, idx := range indexes {
		key, err := memJobFilterIndexKey(idx)
		if err != nil {
			return nil, err
		}
		keys[i] = key
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	counts := make([]int64, len(keys))
	for i, key := range keys {
		counts[i] = int64(len(m.jobFilterIdx[key]))
	}
	return counts, nil
}

func (m *memStore) LoadJobsBatch(_ context.Context, ids []string) ([]redisstore.LoadedEntity, error) {
	return m.loadEntitiesBatch(domain.KindJob, ids)
}

func (m *memStore) loadEntitiesBatch(kind domain.EntityKind, ids []string) ([]redisstore.LoadedEntity, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	for _, id := range ids {
		if _, err := redisstore.EntitySlotKey(kind, id); err != nil {
			return nil, err
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	bucket := m.entities[kind]
	out := make([]redisstore.LoadedEntity, len(ids))
	for i, id := range ids {
		entry, ok := bucket[id]
		if !ok {
			out[i] = redisstore.LoadedEntity{ID: id, Found: false}
			continue
		}
		payload := make(json.RawMessage, len(entry.payload))
		copy(payload, entry.payload)
		out[i] = redisstore.LoadedEntity{
			ID:       id,
			Payload:  payload,
			Revision: entry.rev,
			Found:    true,
		}
	}
	return out, nil
}

func (m *memStore) PruneJobFilterIDs(_ context.Context, idx redisstore.JobFilterIndex, jobIDs ...string) error {
	key, err := memJobFilterIndexKey(idx)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, id := range jobIDs {
		m.removeSetMemberLocked(m.jobFilterIdx, key, id)
	}
	return nil
}

func (m *memStore) SyncRegistrationStatusIndex(_ context.Context, id string, status domain.RegistrationStatus) error {
	if _, err := redisstore.EntitySlotKey(domain.KindRegistration, id); err != nil {
		return err
	}
	if !status.Valid() {
		return redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, s := range []domain.RegistrationStatus{domain.RegistrationPending, domain.RegistrationApproved, domain.RegistrationRejected} {
		if s == status {
			if m.regStatusIdx[s] == nil {
				m.regStatusIdx[s] = make(map[string]struct{})
			}
			m.regStatusIdx[s][id] = struct{}{}
			continue
		}
		if set := m.regStatusIdx[s]; set != nil {
			delete(set, id)
		}
	}
	return nil
}

func (m *memStore) ListRegistrationStatusIDs(_ context.Context, status domain.RegistrationStatus, cursor string, limit int) ([]string, string, error) {
	if !status.Valid() {
		return nil, "", redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return scanMemStringSet(m.regStatusIdx[status], cursor, limit)
}

func (m *memStore) LoadRegistrationsBatch(_ context.Context, ids []string) ([]redisstore.LoadedEntity, error) {
	return m.loadEntitiesBatch(domain.KindRegistration, ids)
}

func (m *memStore) PruneRegistrationStatusIDs(_ context.Context, status domain.RegistrationStatus, registrationIDs ...string) error {
	if !status.Valid() {
		return redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if set := m.regStatusIdx[status]; set != nil {
		for _, id := range registrationIDs {
			delete(set, id)
		}
	}
	return nil
}

func (m *memStore) backfillMemDecisionStatusIndexes(kind domain.EntityKind, idx map[domain.DecisionStatus]map[string]struct{}, backfilled *bool, cursor *string, scanLimit int) (scanned, indexed int, already bool, err error) {
	if scanLimit < 1 {
		return 0, 0, false, redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if *backfilled {
		return 0, 0, true, nil
	}
	entities := m.entities[kind]
	ids := make([]string, 0, len(entities))
	for id := range entities {
		if *cursor == "" || id > *cursor {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	hasMore := len(ids) > scanLimit
	if hasMore {
		ids = ids[:scanLimit]
	}
	for _, id := range ids {
		entry := entities[id]
		scanned++
		var doc struct {
			Status domain.DecisionStatus `json:"status"`
		}
		if err := json.Unmarshal(entry.payload, &doc); err != nil {
			return scanned, indexed, false, err
		}
		if !doc.Status.Valid() {
			return scanned, indexed, false, redisstore.ErrBadInput
		}
		for _, s := range []domain.DecisionStatus{domain.DecisionPending, domain.DecisionApproved, domain.DecisionRejected} {
			if s == doc.Status {
				if idx[s] == nil {
					idx[s] = make(map[string]struct{})
				}
				idx[s][id] = struct{}{}
				continue
			}
			if set := idx[s]; set != nil {
				delete(set, id)
			}
		}
		indexed++
	}
	if hasMore {
		*cursor = ids[len(ids)-1]
		return scanned, indexed, false, nil
	}
	*cursor = ""
	*backfilled = true
	return scanned, indexed, false, nil
}

func (m *memStore) BackfillRegistrationStatusIndexes(_ context.Context, scanLimit int) (redisstore.RegistrationStatusIndexMigrationReport, error) {
	scanned, indexed, already, err := m.backfillMemDecisionStatusIndexes(domain.KindRegistration, m.regStatusIdx, &m.regStatusBackfilled, &m.regStatusBackfillCursor, scanLimit)
	return redisstore.RegistrationStatusIndexMigrationReport{
		ScannedRegistrations: scanned,
		IndexedRegistrations: indexed,
		AlreadyCompleted:     already,
	}, err
}

func memApprovalActiveKey(action domain.ApprovalAction, resourceID string) string {
	return string(action) + "\x00" + resourceID
}

func (m *memStore) syncApprovalIndexesLocked(id string, oldPayload, newPayload json.RawMessage) {
	if len(oldPayload) > 0 {
		var prev domain.Approval
		if json.Unmarshal(oldPayload, &prev) == nil {
			key := memApprovalActiveKey(prev.Action, prev.ResourceID)
			if set := m.approvalActiveIdx[key]; set != nil {
				delete(set, id)
			}
			if prev.Consumption != nil && prev.Consumption.Token != "" && m.approvalConsumedIdx[prev.Consumption.Token] == id {
				delete(m.approvalConsumedIdx, prev.Consumption.Token)
			}
		}
	}
	if len(newPayload) == 0 {
		return
	}
	var cur domain.Approval
	if json.Unmarshal(newPayload, &cur) != nil {
		return
	}
	if cur.Consumption == nil && (cur.Status == domain.ApprovalPending || cur.Status == domain.ApprovalApproved) {
		key := memApprovalActiveKey(cur.Action, cur.ResourceID)
		if m.approvalActiveIdx[key] == nil {
			m.approvalActiveIdx[key] = make(map[string]struct{})
		}
		m.approvalActiveIdx[key][id] = struct{}{}
	}
	if cur.Consumption != nil && cur.Consumption.Token != "" && cur.Status == domain.ApprovalApproved {
		m.approvalConsumedIdx[cur.Consumption.Token] = id
	}
}

func (m *memStore) LookupConsumedApprovalID(_ context.Context, token string) (string, bool, error) {
	if token == "" {
		return "", false, redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	id, ok := m.approvalConsumedIdx[token]
	return id, ok, nil
}

func (m *memStore) ListActiveApprovalIDs(_ context.Context, action domain.ApprovalAction, resourceID, cursor string, limit int) ([]string, string, error) {
	if !action.Valid() || resourceID == "" || limit < 1 {
		return nil, "", redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	set := m.approvalActiveIdx[memApprovalActiveKey(action, resourceID)]
	ids := make([]string, 0, len(set))
	for id := range set {
		if cursor == "" || id > cursor {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	if len(ids) > limit {
		page := ids[:limit]
		return page, page[len(page)-1], nil
	}
	return ids, "", nil
}

func (m *memStore) LoadApprovalsBatch(_ context.Context, ids []string) ([]redisstore.LoadedEntity, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]redisstore.LoadedEntity, len(ids))
	for i, id := range ids {
		ent, ok := m.entities[domain.KindApproval][id]
		if !ok {
			out[i] = redisstore.LoadedEntity{ID: id, Found: false}
			continue
		}
		out[i] = redisstore.LoadedEntity{
			ID:       id,
			Payload:  append(json.RawMessage(nil), ent.payload...),
			Revision: ent.rev,
			Found:    true,
		}
	}
	return out, nil
}

func (m *memStore) PruneActiveApprovalIDs(_ context.Context, action domain.ApprovalAction, resourceID string, approvalIDs ...string) error {
	if !action.Valid() || resourceID == "" {
		return redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if set := m.approvalActiveIdx[memApprovalActiveKey(action, resourceID)]; set != nil {
		for _, id := range approvalIDs {
			delete(set, id)
		}
	}
	return nil
}

func (m *memStore) BackfillApprovalSecondaryIndexes(_ context.Context, scanLimit int) (redisstore.ApprovalSecondaryIndexMigrationReport, error) {
	var report redisstore.ApprovalSecondaryIndexMigrationReport
	if scanLimit < 1 {
		return report, redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.approvalBackfilled {
		report.AlreadyCompleted = true
		return report, nil
	}
	for id, entry := range m.entities[domain.KindApproval] {
		report.ScannedApprovals++
		var a domain.Approval
		if err := json.Unmarshal(entry.payload, &a); err != nil {
			return report, err
		}
		if a.Consumption == nil && (a.Status == domain.ApprovalPending || a.Status == domain.ApprovalApproved) {
			key := memApprovalActiveKey(a.Action, a.ResourceID)
			if m.approvalActiveIdx[key] == nil {
				m.approvalActiveIdx[key] = make(map[string]struct{})
			}
			m.approvalActiveIdx[key][id] = struct{}{}
			report.IndexedActiveApprovals++
		} else if a.Consumption != nil && a.Consumption.Token != "" && a.Status == domain.ApprovalApproved {
			m.approvalConsumedIdx[a.Consumption.Token] = id
			report.IndexedConsumedTokens++
		}
	}
	m.approvalBackfilled = true
	return report, nil
}

func (m *memStore) SyncApprovalStatusIndex(_ context.Context, id string, status domain.ApprovalStatus) error {
	if id == "" || !status.Valid() {
		return redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, s := range []domain.ApprovalStatus{domain.ApprovalPending, domain.ApprovalApproved, domain.ApprovalRejected} {
		if s == status {
			if m.approvalStatusIdx[s] == nil {
				m.approvalStatusIdx[s] = make(map[string]struct{})
			}
			m.approvalStatusIdx[s][id] = struct{}{}
			continue
		}
		if set := m.approvalStatusIdx[s]; set != nil {
			delete(set, id)
		}
	}
	return nil
}

func (m *memStore) RemoveApprovalStatusIndex(_ context.Context, id string) error {
	if id == "" {
		return redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, s := range []domain.ApprovalStatus{domain.ApprovalPending, domain.ApprovalApproved, domain.ApprovalRejected} {
		if set := m.approvalStatusIdx[s]; set != nil {
			delete(set, id)
		}
	}
	return nil
}

func (m *memStore) ListApprovalStatusIDs(_ context.Context, status domain.ApprovalStatus, cursor string, limit int) ([]string, string, error) {
	if !status.Valid() {
		return nil, "", redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return scanMemStringSet(m.approvalStatusIdx[status], cursor, limit)
}

func (m *memStore) PruneApprovalStatusIDs(_ context.Context, status domain.ApprovalStatus, approvalIDs ...string) error {
	if !status.Valid() {
		return redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if set := m.approvalStatusIdx[status]; set != nil {
		for _, id := range approvalIDs {
			delete(set, id)
		}
	}
	return nil
}

func (m *memStore) BackfillApprovalStatusIndexes(_ context.Context, scanLimit int) (redisstore.ApprovalStatusIndexMigrationReport, error) {
	scanned, indexed, already, err := m.backfillMemDecisionStatusIndexes(domain.KindApproval, m.approvalStatusIdx, &m.approvalStatusBackfilled, &m.approvalStatusBackfillCursor, scanLimit)
	return redisstore.ApprovalStatusIndexMigrationReport{
		ScannedApprovals: scanned,
		IndexedApprovals: indexed,
		AlreadyCompleted: already,
	}, err
}
