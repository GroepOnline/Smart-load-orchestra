package control

import (
	"context"
	"encoding/json"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type memSupersedeEntry struct {
	mutation redisstore.JobSupersedeMutation
	entry    memEntry
	oldClass string
}

func (m *memStore) checkPRAdmissionBarrierLocked(admitted domain.Job) error {
	if admitted.Impact == nil || admitted.Impact.SourceEvent == nil || admitted.Impact.SourceEvent.EventType != "pull_request" {
		return nil
	}
	if admitted.Impact.RepositoryID < 1 || admitted.Impact.SourceEvent.PullNumber < 1 {
		return redisstore.ErrBadInput
	}
	barrierKey, err := redisstore.PullRequestAdmissionBarrierKey(admitted.Impact.RepositoryID, int64(admitted.Impact.SourceEvent.PullNumber))
	if err != nil {
		return redisstore.ErrBadInput
	}
	if barrier, ok := m.prBarriers[barrierKey]; ok && barrier.expiresAt.After(m.clock.Now()) {
		return redisstore.ErrAdmissionBarrierHeld
	}
	return nil
}

func isActiveOrQueuedJobState(state domain.JobState) bool {
	return state == domain.JobQueued || state == domain.JobAwaitingApproval || state == domain.JobDispatching || state == domain.JobRunning || state == domain.JobReconciling || state == domain.JobRetryWait
}

func memJobCancelInProgress(job domain.Job, hasConcurrency bool) bool {
	if !hasConcurrency {
		return false
	}
	return job.Impact.SourceEvent.Concurrency.CancelInProgress
}

func (m *memStore) validateSupersedeConcurrencyLocked(oldJob, newJob domain.Job, mutationID string, concEnabled bool, concKey string, newCancel bool) error {
	oldConcurrencyKey, oldHasConcurrency := memJobConcurrencyKey(oldJob)
	mutationConcurrencyKey, mutationHasConcurrency := memJobConcurrencyKey(newJob)
	oldRepositoryKey, oldRepositoryValid := memJobRepositoryKey(oldJob.Impact)
	mutationRepositoryKey, mutationRepositoryValid := memJobRepositoryKey(newJob.Impact)
	if !oldRepositoryValid || !mutationRepositoryValid {
		return redisstore.ErrBadInput
	}
	if oldHasConcurrency != mutationHasConcurrency || oldRepositoryKey != mutationRepositoryKey ||
		oldConcurrencyKey != mutationConcurrencyKey ||
		memJobCancelInProgress(oldJob, oldHasConcurrency) != memJobCancelInProgress(newJob, mutationHasConcurrency) {
		return redisstore.ErrRevisionMismatch
	}
	if !oldHasConcurrency {
		return nil
	}
	mutationConc := copyJobConcurrencyState(m.jobConcurrency[oldConcurrencyKey])
	isHolder := mutationConc.Holder == mutationID
	isPending := memPendingHas(mutationConc.Pending, mutationID)
	if !isHolder && !isPending {
		return redisstore.ErrConcurrencyConflict
	}
	if concEnabled && oldConcurrencyKey == concKey && isHolder && !newCancel {
		return redisstore.ErrConcurrencyConflict
	}
	return nil
}

func (m *memStore) validateSupersedeMutationLocked(admittedID, tenantID string, concEnabled bool, concKey string, newCancel bool, mutation redisstore.JobSupersedeMutation, seen map[string]struct{}) (memSupersedeEntry, error) {
	if mutation.ID == "" || mutation.ID == admittedID || mutation.TenantID != tenantID || mutation.IfMatch < 1 || mutation.Payload == "" {
		return memSupersedeEntry{}, redisstore.ErrBadInput
	}
	if _, duplicate := seen[mutation.ID]; duplicate {
		return memSupersedeEntry{}, redisstore.ErrBadInput
	}
	seen[mutation.ID] = struct{}{}
	entry, exists := m.entities[domain.KindJob][mutation.ID]
	if !exists {
		return memSupersedeEntry{}, redisstore.ErrNotFound
	}
	if entry.rev != mutation.IfMatch {
		return memSupersedeEntry{}, redisstore.ErrRevisionMismatch
	}
	oldJob, err := decodeMemJobPayload(entry.payload)
	if err != nil {
		return memSupersedeEntry{}, redisstore.ErrBadInput
	}
	newJob, err := decodeMemJobPayload(json.RawMessage(mutation.Payload))
	if err != nil {
		return memSupersedeEntry{}, redisstore.ErrBadInput
	}
	if oldJob.ID != mutation.ID || oldJob.TenantID != tenantID || !isActiveOrQueuedJobState(oldJob.State) ||
		newJob.ID != mutation.ID || newJob.TenantID != tenantID || newJob.State != domain.JobCancelled || newJob.Revision != mutation.IfMatch+1 {
		return memSupersedeEntry{}, redisstore.ErrRevisionMismatch
	}
	if err := m.validateSupersedeConcurrencyLocked(oldJob, newJob, mutation.ID, concEnabled, concKey, newCancel); err != nil {
		return memSupersedeEntry{}, err
	}
	return memSupersedeEntry{mutation: mutation, entry: entry, oldClass: jobAdmissionClass(oldJob.State)}, nil
}

func (m *memStore) validateSupersedeSetLocked(admittedID, tenantID string, concEnabled bool, concKey string, newCancel bool, initialConc redisstore.JobConcurrencyState, superseded []redisstore.JobSupersedeMutation) ([]memSupersedeEntry, int64, int64, error) {
	entries := make([]memSupersedeEntry, 0, len(superseded))
	entryByID := make(map[string]memSupersedeEntry, len(superseded))
	seen := make(map[string]struct{}, len(superseded))
	var supersededQueued, supersededActive int64
	for _, mutation := range superseded {
		item, err := m.validateSupersedeMutationLocked(admittedID, tenantID, concEnabled, concKey, newCancel, mutation, seen)
		if err != nil {
			return nil, 0, 0, err
		}
		switch item.oldClass {
		case "queued":
			supersededQueued++
		case "active":
			supersededActive++
		}
		entries = append(entries, item)
		entryByID[mutation.ID] = item
	}
	if concEnabled {
		for _, pending := range initialConc.Pending {
			if _, ok := entryByID[pending.ID]; !ok {
				return nil, 0, 0, redisstore.ErrConcurrencyConflict
			}
		}
		if initialConc.Holder != "" && newCancel {
			if _, ok := entryByID[initialConc.Holder]; !ok {
				return nil, 0, 0, redisstore.ErrConcurrencyConflict
			}
		}
	}
	return entries, supersededQueued, supersededActive, nil
}

func (m *memStore) applyJobAdmissionLocked(admitted domain.Job, payload json.RawMessage, tenantID, admissionClass string, concEnabled bool, concKey string, initialConc redisstore.JobConcurrencyState, entries []memSupersedeEntry, counts map[string]int64) {
	for _, item := range entries {
		m.entities[domain.KindJob][item.mutation.ID] = memEntry{rev: item.mutation.IfMatch + 1, payload: append(json.RawMessage(nil), item.mutation.Payload...), lifecycle: item.entry.lifecycle}
		if item.oldClass != "none" {
			m.moveJobAdmissionLocked(tenantID, item.oldClass, "none")
		}
		if oldJob, err := decodeMemJobPayload(item.entry.payload); err == nil {
			m.removeJobSecondaryIndexesLocked(oldJob)
			m.removeJobFilterIndexesLocked(oldJob)
			m.releaseJobConcurrencyJobLocked(oldJob)
		}
		if newJob, err := decodeMemJobPayload(json.RawMessage(item.mutation.Payload)); err == nil {
			m.addJobFilterIndexesLocked(newJob)
		}
	}
	m.entities[domain.KindJob][admitted.ID] = memEntry{rev: 1, payload: append(json.RawMessage(nil), payload...), lifecycle: m.nextLifecycleLocked(domain.KindJob, admitted.ID)}
	m.addJobFilterIndexesLocked(admitted)
	counts[admissionClass]++
	if prKey, ok := memJobPRIndexKey(admitted); ok {
		m.addSetMemberLocked(m.jobPRIdx, prKey, admitted.ID)
	}
	if admissionClass == "queued" {
		if dedupeKey, ok := memJobDedupeIndexKey(admitted); ok {
			m.addSetMemberLocked(m.jobDedupeIdx, dedupeKey, admitted.ID)
		}
	}
	if concEnabled {
		state := copyJobConcurrencyState(m.jobConcurrency[concKey])
		if initialConc.Holder != "" || len(initialConc.Pending) > 0 {
			state.Pending = insertMemPendingJob(state.Pending, redisstore.JobConcurrencyPendingEntry{ID: admitted.ID, SinceMS: m.clock.Now().UnixMilli()})
		} else {
			state.Holder = admitted.ID
		}
		m.jobConcurrency[concKey] = state
		if member, ok := memJobConcQueuedMember(admitted); ok && (admissionClass == "queued" || len(state.Pending) > 0) {
			m.jobConcQueued[member] = struct{}{}
		}
	}
	m.writes++
}

func (m *memStore) CreateJobAdmission(_ context.Context, payload json.RawMessage, tenantID, admissionClass string, maxQueued, maxActive int64, superseded []redisstore.JobSupersedeMutation) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	admitted, err := decodeMemJobPayload(payload)
	if err != nil || admitted.ID == "" || tenantID == "" || (admissionClass != "queued" && admissionClass != "active") {
		return redisstore.ErrBadInput
	}
	if m.entities[domain.KindJob] == nil {
		m.entities[domain.KindJob] = make(map[string]memEntry)
	}
	if err := m.checkPRAdmissionBarrierLocked(admitted); err != nil {
		return err
	}
	if _, exists := m.entities[domain.KindJob][admitted.ID]; exists {
		return redisstore.ErrAlreadyExists
	}
	concKey, concEnabled := memJobConcurrencyKey(admitted)
	initialConc := redisstore.JobConcurrencyState{}
	newCancel := false
	if concEnabled {
		initialConc = copyJobConcurrencyState(m.jobConcurrency[concKey])
		newCancel = admitted.Impact.SourceEvent.Concurrency.CancelInProgress
	}
	entries, supersededQueued, supersededActive, err := m.validateSupersedeSetLocked(admitted.ID, tenantID, concEnabled, concKey, newCancel, initialConc, superseded)
	if err != nil {
		return err
	}
	counts := m.jobAdmissionCounts(tenantID)
	effectiveQueued := max(counts["queued"]-supersededQueued, 0)
	effectiveActive := max(counts["active"]-supersededActive, 0)
	if maxActive > 0 && effectiveActive >= maxActive {
		return redisstore.ErrTenantQuotaExceeded
	}
	if admissionClass == "queued" && maxQueued > 0 && effectiveQueued+1 > maxQueued {
		return redisstore.ErrTenantQuotaExceeded
	}
	m.applyJobAdmissionLocked(admitted, payload, tenantID, admissionClass, concEnabled, concKey, initialConc, entries, counts)
	return nil
}

func (m *memStore) SaveJobAdmission(_ context.Context, payload json.RawMessage, ifMatch int64, tenantID, oldClass, newClass string) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if ifMatch < 1 {
		return 0, redisstore.ErrPreconditionRequired
	}
	job, err := decodeMemJobPayload(payload)
	if err != nil || job.ID == "" || tenantID == "" {
		return 0, redisstore.ErrBadInput
	}
	env := struct{ ID string }{ID: job.ID}
	ent, ok := m.entities[domain.KindJob][env.ID]
	if !ok {
		return 0, redisstore.ErrNotFound
	}
	if ent.rev != ifMatch {
		return 0, redisstore.ErrRevisionMismatch
	}
	prevJob, _ := decodeMemJobPayload(ent.payload)
	next := ifMatch + 1
	m.entities[domain.KindJob][env.ID] = memEntry{rev: next, payload: append(json.RawMessage(nil), payload...), lifecycle: ent.lifecycle}
	m.removeJobFilterIndexesLocked(prevJob)
	m.addJobFilterIndexesLocked(job)
	m.moveJobAdmissionLocked(tenantID, oldClass, newClass)
	if newClass == "none" {
		m.removeJobSecondaryIndexesLocked(job)
		m.releaseJobConcurrencyJobLocked(job)
		if jobRetryableTerminal(job.State) {
			m.markDirtyJobUpstreamLocked(job.ID)
		}
	} else if newClass != "queued" {
		if dedupeKey, ok := memJobDedupeIndexKey(job); ok {
			m.removeSetMemberLocked(m.jobDedupeIdx, dedupeKey, job.ID)
		}
		if member, ok := memJobConcQueuedMember(job); ok {
			if key, ok := memJobConcurrencyKey(job); ok {
				state := m.jobConcurrency[key]
				if state.Holder == job.ID && len(state.Pending) == 0 {
					delete(m.jobConcQueued, member)
				}
			}
		}
	} else {
		if dedupeKey, ok := memJobDedupeIndexKey(job); ok {
			m.addSetMemberLocked(m.jobDedupeIdx, dedupeKey, job.ID)
		}
		if member, ok := memJobConcQueuedMember(job); ok {
			m.jobConcQueued[member] = struct{}{}
		}
	}
	m.writes++
	return next, nil
}

func (m *memStore) RemoveJobAdmission(_ context.Context, id string, ifMatch int64, tenantID, oldClass string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if ifMatch < 1 {
		return redisstore.ErrPreconditionRequired
	}
	ent, ok := m.entities[domain.KindJob][id]
	if !ok {
		return redisstore.ErrNotFound
	}
	if ent.rev != ifMatch {
		return redisstore.ErrRevisionMismatch
	}
	job, _ := decodeMemJobPayload(ent.payload)
	job.ID = id
	delete(m.entities[domain.KindJob], id)
	m.moveJobAdmissionLocked(tenantID, oldClass, "none")
	m.removeJobSecondaryIndexesLocked(job)
	m.removeJobFilterIndexesLocked(job)
	m.releaseJobConcurrencyJobLocked(job)
	m.markDirtyJobUpstreamLocked(id)
	m.writes++
	return nil
}

func (m *memStore) SaveJobAdmissionWithJournal(_ context.Context, payload json.RawMessage, ifMatch int64, tenantID, oldClass, newClass, mutationID string, journal json.RawMessage, journalTTL time.Duration, lifecycle string) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if ifMatch < 1 {
		return 0, redisstore.ErrPreconditionRequired
	}
	if tenantID == "" || mutationID == "" || len(journal) == 0 || journalTTL < time.Millisecond {
		return 0, redisstore.ErrBadInput
	}
	job, err := decodeMemJobPayload(payload)
	if err != nil || job.ID == "" {
		return 0, redisstore.ErrBadInput
	}
	env := struct{ ID string }{ID: job.ID}
	ent, ok := m.entities[domain.KindJob][env.ID]
	if !ok {
		return 0, redisstore.ErrNotFound
	}
	if ent.rev != ifMatch {
		return 0, redisstore.ErrRevisionMismatch
	}
	if lifecycle != "" && ent.lifecycle != lifecycle {
		return 0, redisstore.ErrRevisionMismatch
	}
	prevJob, _ := decodeMemJobPayload(ent.payload)
	next := ifMatch + 1
	m.entities[domain.KindJob][env.ID] = memEntry{rev: next, payload: append(json.RawMessage(nil), payload...), lifecycle: ent.lifecycle}
	m.removeJobFilterIndexesLocked(prevJob)
	m.addJobFilterIndexesLocked(job)
	m.moveJobAdmissionLocked(tenantID, oldClass, newClass)
	if newClass == "none" {
		m.removeJobSecondaryIndexesLocked(job)
		m.releaseJobConcurrencyJobLocked(job)
		if jobRetryableTerminal(job.State) {
			m.markDirtyJobUpstreamLocked(job.ID)
		}
	} else if newClass != "queued" {
		if dedupeKey, ok := memJobDedupeIndexKey(job); ok {
			m.removeSetMemberLocked(m.jobDedupeIdx, dedupeKey, job.ID)
		}
		if member, ok := memJobConcQueuedMember(job); ok {
			if key, ok := memJobConcurrencyKey(job); ok {
				state := m.jobConcurrency[key]
				if state.Holder == job.ID && len(state.Pending) == 0 {
					delete(m.jobConcQueued, member)
				}
			}
		}
	} else {
		if dedupeKey, ok := memJobDedupeIndexKey(job); ok {
			m.addSetMemberLocked(m.jobDedupeIdx, dedupeKey, job.ID)
		}
		if member, ok := memJobConcQueuedMember(job); ok {
			m.jobConcQueued[member] = struct{}{}
		}
	}
	m.journalBucketLocked(domain.KindJob)[mutationID] = append(json.RawMessage(nil), journal...)
	m.journalPend[domain.KindJob][mutationID] = true
	m.writes++
	return next, nil
}

func (m *memStore) RemoveJobAdmissionWithJournal(_ context.Context, id string, ifMatch int64, tenantID, oldClass, mutationID string, journal json.RawMessage, journalTTL time.Duration, lifecycle string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if ifMatch < 1 {
		return redisstore.ErrPreconditionRequired
	}
	if tenantID == "" || mutationID == "" || len(journal) == 0 || journalTTL < time.Millisecond {
		return redisstore.ErrBadInput
	}
	ent, ok := m.entities[domain.KindJob][id]
	if !ok {
		return redisstore.ErrNotFound
	}
	if ent.rev != ifMatch {
		return redisstore.ErrRevisionMismatch
	}
	if lifecycle != "" && ent.lifecycle != lifecycle {
		return redisstore.ErrRevisionMismatch
	}
	job, _ := decodeMemJobPayload(ent.payload)
	job.ID = id
	delete(m.entities[domain.KindJob], id)
	m.moveJobAdmissionLocked(tenantID, oldClass, "none")
	m.removeJobSecondaryIndexesLocked(job)
	m.removeJobFilterIndexesLocked(job)
	m.releaseJobConcurrencyJobLocked(job)
	m.markDirtyJobUpstreamLocked(id)
	m.journalBucketLocked(domain.KindJob)[mutationID] = append(json.RawMessage(nil), journal...)
	m.journalPend[domain.KindJob][mutationID] = true
	m.writes++
	return nil
}

func (m *memStore) Scan(_ context.Context, kind domain.EntityKind, cursor string, limit int) ([]json.RawMessage, string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if limit < 1 {
		return nil, "", redisstore.ErrBadInput
	}
	if strings.ContainsAny(cursor, "{}") {
		return nil, "", redisstore.ErrBadInput
	}
	byID := m.entities[kind]
	ids := make([]string, 0, len(byID))
	for id := range byID {
		if cursor == "" || id > cursor {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	out := make([]json.RawMessage, 0, min(limit, len(ids)))
	var next string
	for i, id := range ids {
		if i == limit {
			next = ids[i-1]
			break
		}
		out = append(out, byID[id].payload)
	}
	return out, next, nil
}

func (m *memStore) LoadRuleOrder(_ context.Context) (json.RawMessage, int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.ruleOrder == nil {
		return nil, 0, redisstore.ErrNotFound
	}
	return m.ruleOrder.payload, m.ruleOrder.rev, nil
}

func (m *memStore) CreateRuleOrder(_ context.Context, payload json.RawMessage) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.ruleOrder != nil {
		return redisstore.ErrAlreadyExists
	}
	m.ruleOrder = &memEntry{rev: 1, payload: append(json.RawMessage(nil), payload...)}
	m.writes++
	return nil
}

func (m *memStore) SaveRuleOrder(_ context.Context, payload json.RawMessage, ifMatch int64) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.ruleOrder == nil {
		return 0, redisstore.ErrNotFound
	}
	if m.ruleOrder.rev != ifMatch {
		return 0, redisstore.ErrRevisionMismatch
	}
	m.ruleOrder.rev++
	m.ruleOrder.payload = append(json.RawMessage(nil), payload...)
	m.writes++
	return m.ruleOrder.rev, nil
}

func (m *memStore) RecordRuleVersion(_ context.Context, ruleID string, rev int64, payload json.RawMessage) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.ruleVersions[ruleID] == nil {
		m.ruleVersions[ruleID] = make(map[int64]json.RawMessage)
	}
	m.ruleVersions[ruleID][rev] = append(json.RawMessage(nil), payload...)
	m.writes++
	return nil
}

func (m *memStore) GetRuleVersion(_ context.Context, ruleID string, rev int64) (json.RawMessage, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	raw, ok := m.ruleVersions[ruleID][rev]
	if !ok {
		return nil, redisstore.ErrNotFound
	}
	return raw, nil
}

func (m *memStore) ListRuleVersions(_ context.Context, ruleID, cursor string, limit int) ([]json.RawMessage, string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var after int64
	if cursor != "" {
		v, err := strconv.ParseInt(cursor, 10, 64)
		if err != nil || v < 1 {
			return nil, "", redisstore.ErrBadInput
		}
		after = v
	}
	vers := m.ruleVersions[ruleID]
	revs := make([]int64, 0, len(vers))
	for r := range vers {
		if r > after {
			revs = append(revs, r)
		}
	}
	slices.Sort(revs)
	out := make([]json.RawMessage, 0, min(limit, len(revs)))
	var next string
	for i, r := range revs {
		if i == limit {
			next = strconv.FormatInt(revs[i-1], 10)
			break
		}
		out = append(out, vers[r])
	}
	return out, next, nil
}

func (m *memStore) LoadSchema(_ context.Context, kind domain.EntityKind) (json.RawMessage, int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.schemas[kind]
	if !ok {
		return nil, 0, redisstore.ErrNotFound
	}
	return s.payload, s.rev, nil
}

func (m *memStore) CreateSchema(_ context.Context, kind domain.EntityKind, payload json.RawMessage) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.schemas[kind]; ok {
		return redisstore.ErrAlreadyExists
	}
	m.schemas[kind] = memEntry{rev: 1, payload: append(json.RawMessage(nil), payload...)}
	m.writes++
	return nil
}

func (m *memStore) SaveSchema(_ context.Context, kind domain.EntityKind, payload json.RawMessage, ifMatch int64) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.schemas[kind]
	if !ok {
		return 0, redisstore.ErrNotFound
	}
	if s.rev != ifMatch {
		return 0, redisstore.ErrRevisionMismatch
	}
	s.rev++
	s.payload = append(json.RawMessage(nil), payload...)
	m.schemas[kind] = s
	m.writes++
	return s.rev, nil
}

func (m *memStore) RemoveSchema(_ context.Context, kind domain.EntityKind, ifMatch int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.schemas[kind]
	if !ok {
		return redisstore.ErrNotFound
	}
	if s.rev != ifMatch {
		return redisstore.ErrRevisionMismatch
	}
	delete(m.schemas, kind)
	m.writes++
	return nil
}

func (m *memStore) CreateSyncProposal(_ context.Context, p domain.SyncProposal) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.proposals[p.ID]; ok {
		return redisstore.ErrAlreadyExists
	}
	m.proposals[p.ID] = struct {
		prop domain.SyncProposal
		rev  int64
	}{prop: p, rev: 1}
	m.writes++
	return nil
}

func (m *memStore) LoadSyncProposal(_ context.Context, id string) (domain.SyncProposal, int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.proposals[id]
	if !ok {
		return domain.SyncProposal{}, 0, redisstore.ErrNotFound
	}
	return v.prop, v.rev, nil
}

func (m *memStore) SaveSyncProposal(_ context.Context, p domain.SyncProposal, ifMatch int64) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.proposals[p.ID]
	if !ok {
		return 0, redisstore.ErrNotFound
	}
	if v.rev != ifMatch {
		return 0, redisstore.ErrRevisionMismatch
	}
	v.prop = p
	v.rev++
	m.proposals[p.ID] = v
	m.writes++
	return v.rev, nil
}

func (m *memStore) LoadConfigRevision(_ context.Context) (int64, string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.configRev == 0 {
		return 0, "", redisstore.ErrNotFound
	}
	return m.configRev, m.configRevToken, nil
}

func (m *memStore) InitConfigRevision(_ context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.configRev != 0 {
		return redisstore.ErrAlreadyExists
	}
	m.configRev = 1
	m.writes++
	return nil
}

func (m *memStore) BumpConfigRevision(_ context.Context, ifMatch int64, importToken string) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.configRev == 0 {
		return 0, redisstore.ErrNotFound
	}
	if m.configRev != ifMatch {
		return 0, redisstore.ErrRevisionMismatch
	}
	m.configRev++
	m.configRevToken = importToken
	m.writes++
	return m.configRev, nil
}
