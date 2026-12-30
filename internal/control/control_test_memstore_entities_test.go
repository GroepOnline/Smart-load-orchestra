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

func (m *memStore) syncMemPoolIdx(idx map[string]map[string]struct{}, kind domain.EntityKind, id, prevPoolID, nextPoolID string) error {
	if _, err := redisstore.EntitySlotKey(kind, id); err != nil {
		return err
	}
	if prevPoolID == "" && nextPoolID == "" {
		return redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if prevPoolID != "" && prevPoolID != nextPoolID {
		if set := idx[prevPoolID]; set != nil {
			delete(set, id)
		}
	}
	if nextPoolID != "" {
		if idx[nextPoolID] == nil {
			idx[nextPoolID] = make(map[string]struct{})
		}
		idx[nextPoolID][id] = struct{}{}
	}
	return nil
}

func (m *memStore) SyncSystemPoolIndex(_ context.Context, id, prevPoolID, nextPoolID string) error {
	return m.syncMemPoolIdx(m.sysPoolIdx, domain.KindSystem, id, prevPoolID, nextPoolID)
}

func (m *memStore) ListSystemPoolIDs(_ context.Context, poolID, cursor string, limit int) ([]string, string, error) {
	if _, err := redisstore.SystemPoolIndexKey(poolID); err != nil {
		return nil, "", redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return scanMemStringSet(m.sysPoolIdx[poolID], cursor, limit)
}

func (m *memStore) LoadSystemsBatch(_ context.Context, ids []string) ([]redisstore.LoadedEntity, error) {
	return m.loadEntitiesBatch(domain.KindSystem, ids)
}

func (m *memStore) pruneMemPoolIdx(idx map[string]map[string]struct{}, kind domain.EntityKind, poolID string, ids ...string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	set := idx[poolID]
	if set == nil {
		return
	}
	bucket := m.entities[kind]
	for _, id := range ids {
		stillMember := false
		if rec, ok := bucket[id]; ok {
			var decoded struct {
				ID     string `json:"id"`
				PoolID string `json:"pool_id"`
			}
			if err := json.Unmarshal(rec.payload, &decoded); err == nil && decoded.ID == id && decoded.PoolID == poolID {
				stillMember = true
			}
		}
		if !stillMember {
			delete(set, id)
		}
	}
}

func (m *memStore) PruneSystemPoolIDs(_ context.Context, poolID string, systemIDs ...string) error {
	if _, err := redisstore.SystemPoolIndexKey(poolID); err != nil {
		return redisstore.ErrBadInput
	}
	m.pruneMemPoolIdx(m.sysPoolIdx, domain.KindSystem, poolID, systemIDs...)
	return nil
}

func (m *memStore) SyncRulePoolIndex(_ context.Context, id, prevPoolID, nextPoolID string) error {
	return m.syncMemPoolIdx(m.rulePoolIdx, domain.KindRule, id, prevPoolID, nextPoolID)
}

func (m *memStore) ListRulePoolIDs(_ context.Context, poolID, cursor string, limit int) ([]string, string, error) {
	if _, err := redisstore.RulePoolIndexKey(poolID); err != nil {
		return nil, "", redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return scanMemStringSet(m.rulePoolIdx[poolID], cursor, limit)
}

func (m *memStore) LoadRulesBatch(_ context.Context, ids []string) ([]redisstore.LoadedEntity, error) {
	return m.loadEntitiesBatch(domain.KindRule, ids)
}

func (m *memStore) PruneRulePoolIDs(_ context.Context, poolID string, ruleIDs ...string) error {
	if _, err := redisstore.RulePoolIndexKey(poolID); err != nil {
		return redisstore.ErrBadInput
	}
	m.pruneMemPoolIdx(m.rulePoolIdx, domain.KindRule, poolID, ruleIDs...)
	return nil
}

func (m *memStore) CreateTenantQuota(_ context.Context, payload json.RawMessage, tenantID string) error {
	if _, err := redisstore.TenantQuotaTenantIndexKey(tenantID); err != nil {
		return redisstore.ErrBadInput
	}
	var env struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(payload, &env); err != nil || env.ID == "" {
		return redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.entities[domain.KindTenantQuota] == nil {
		m.entities[domain.KindTenantQuota] = make(map[string]memEntry)
	}
	if _, exists := m.entities[domain.KindTenantQuota][env.ID]; exists {
		return redisstore.ErrAlreadyExists
	}
	m.entities[domain.KindTenantQuota][env.ID] = memEntry{
		rev:       1,
		payload:   append(json.RawMessage(nil), payload...),
		lifecycle: m.nextLifecycleLocked(domain.KindTenantQuota, env.ID),
	}
	m.addSetMemberLocked(m.quotaTenantIdx, tenantID, env.ID)
	m.writes++
	return nil
}

func (m *memStore) SaveTenantQuotaWithJournal(_ context.Context, payload json.RawMessage, ifMatch int64, prevTenantID, nextTenantID, mutationID string, journal json.RawMessage, journalTTL time.Duration, lifecycle string) (int64, error) {
	if ifMatch < 1 {
		return 0, redisstore.ErrPreconditionRequired
	}
	if mutationID == "" || len(journal) == 0 || journalTTL < time.Millisecond {
		return 0, redisstore.ErrBadInput
	}
	if prevTenantID != "" {
		if _, err := redisstore.TenantQuotaTenantIndexKey(prevTenantID); err != nil {
			return 0, redisstore.ErrBadInput
		}
	}
	if _, err := redisstore.TenantQuotaTenantIndexKey(nextTenantID); err != nil {
		return 0, redisstore.ErrBadInput
	}
	var env struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(payload, &env); err != nil || env.ID == "" {
		return 0, redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	ent, ok := m.entities[domain.KindTenantQuota][env.ID]
	if !ok {
		return 0, redisstore.ErrNotFound
	}
	if ent.rev != ifMatch {
		return 0, redisstore.ErrRevisionMismatch
	}
	if lifecycle != "" && ent.lifecycle != lifecycle {
		return 0, redisstore.ErrRevisionMismatch
	}
	next := ifMatch + 1
	m.entities[domain.KindTenantQuota][env.ID] = memEntry{
		rev:       next,
		payload:   append(json.RawMessage(nil), payload...),
		lifecycle: ent.lifecycle,
	}
	if prevTenantID != "" && prevTenantID != nextTenantID {
		m.removeSetMemberLocked(m.quotaTenantIdx, prevTenantID, env.ID)
	}
	m.addSetMemberLocked(m.quotaTenantIdx, nextTenantID, env.ID)
	m.journalBucketLocked(domain.KindTenantQuota)[mutationID] = append(json.RawMessage(nil), journal...)
	m.journalPend[domain.KindTenantQuota][mutationID] = true
	m.journalExpiryLocked(domain.KindTenantQuota)[mutationID] = m.clock.Now().Add(journalTTL)
	m.writes++
	return next, nil
}

func (m *memStore) RemoveTenantQuotaWithJournal(_ context.Context, id string, ifMatch int64, prevTenantID, mutationID string, journal json.RawMessage, journalTTL time.Duration, lifecycle string) error {
	if ifMatch < 1 {
		return redisstore.ErrPreconditionRequired
	}
	if id == "" || mutationID == "" || len(journal) == 0 || journalTTL < time.Millisecond {
		return redisstore.ErrBadInput
	}
	if prevTenantID != "" {
		if _, err := redisstore.TenantQuotaTenantIndexKey(prevTenantID); err != nil {
			return redisstore.ErrBadInput
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	ent, ok := m.entities[domain.KindTenantQuota][id]
	if !ok {
		return redisstore.ErrNotFound
	}
	if ent.rev != ifMatch {
		return redisstore.ErrRevisionMismatch
	}
	if lifecycle != "" && ent.lifecycle != lifecycle {
		return redisstore.ErrRevisionMismatch
	}
	delete(m.entities[domain.KindTenantQuota], id)
	if prevTenantID != "" {
		m.removeSetMemberLocked(m.quotaTenantIdx, prevTenantID, id)
	}
	m.journalBucketLocked(domain.KindTenantQuota)[mutationID] = append(json.RawMessage(nil), journal...)
	m.journalPend[domain.KindTenantQuota][mutationID] = true
	m.journalExpiryLocked(domain.KindTenantQuota)[mutationID] = m.clock.Now().Add(journalTTL)
	m.writes++
	return nil
}

func (m *memStore) SyncTenantQuotaTenantIndex(_ context.Context, id, prevTenantID, nextTenantID string) error {
	if id == "" || (prevTenantID == "" && nextTenantID == "") {
		return redisstore.ErrBadInput
	}
	if prevTenantID != "" {
		if _, err := redisstore.TenantQuotaTenantIndexKey(prevTenantID); err != nil {
			return redisstore.ErrBadInput
		}
	}
	if nextTenantID != "" {
		if _, err := redisstore.TenantQuotaTenantIndexKey(nextTenantID); err != nil {
			return redisstore.ErrBadInput
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if prevTenantID != "" && prevTenantID != nextTenantID {
		if set := m.quotaTenantIdx[prevTenantID]; set != nil {
			delete(set, id)
		}
	}
	if nextTenantID != "" {
		set := m.quotaTenantIdx[nextTenantID]
		if set == nil {
			set = make(map[string]struct{})
			m.quotaTenantIdx[nextTenantID] = set
		}
		set[id] = struct{}{}
	}
	return nil
}

func (m *memStore) ListTenantQuotaIDs(_ context.Context, tenantID, cursor string, limit int) ([]string, string, error) {
	if _, err := redisstore.TenantQuotaTenantIndexKey(tenantID); err != nil {
		return nil, "", redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return scanMemStringSet(m.quotaTenantIdx[tenantID], cursor, limit)
}

func (m *memStore) LoadTenantQuotasBatch(_ context.Context, ids []string) ([]redisstore.LoadedEntity, error) {
	return m.loadEntitiesBatch(domain.KindTenantQuota, ids)
}

func (m *memStore) SyncScheduleDueIndex(_ context.Context, id string, dueAt *time.Time, paused bool) error {
	if id == "" {
		return redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.scheduleDueIdx == nil {
		m.scheduleDueIdx = make(map[string]int64)
	}
	if paused || dueAt == nil {
		delete(m.scheduleDueIdx, id)
		return nil
	}
	m.scheduleDueIdx[id] = dueAt.UTC().UnixMilli()
	return nil
}

func (m *memStore) ListDueScheduleIDs(_ context.Context, now time.Time, limit int) ([]string, error) {
	if limit < 1 {
		return nil, redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	nowMs := now.UTC().UnixMilli()
	type item struct {
		id    string
		score int64
	}
	var due []item
	for id, score := range m.scheduleDueIdx {
		if score <= nowMs {
			due = append(due, item{id: id, score: score})
		}
	}
	slices.SortFunc(due, func(a, b item) int {
		if a.score != b.score {
			if a.score < b.score {
				return -1
			}
			return 1
		}
		return strings.Compare(a.id, b.id)
	})
	if len(due) > limit {
		due = due[:limit]
	}
	out := make([]string, 0, len(due))
	for _, it := range due {
		out = append(out, it.id)
	}
	return out, nil
}

func (m *memStore) LoadSchedulesBatch(_ context.Context, ids []string) ([]redisstore.LoadedEntity, error) {
	return m.loadEntitiesBatch(domain.KindSchedule, ids)
}

func (m *memStore) LoadSourcesBatch(_ context.Context, ids []string) ([]redisstore.LoadedEntity, error) {
	return m.loadEntitiesBatch(domain.KindSource, ids)
}

func (m *memStore) ParkScheduleBufferedWait(_ context.Context, scheduleID, jobID string) error {
	if scheduleID == "" || jobID == "" {
		return redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.scheduleWaitJobBySched == nil {
		m.scheduleWaitJobBySched = make(map[string]string)
	}
	if m.scheduleWaitByJob == nil {
		m.scheduleWaitByJob = make(map[string]map[string]struct{})
	}
	delete(m.scheduleDueIdx, scheduleID)
	if prevJobID, ok := m.scheduleWaitJobBySched[scheduleID]; ok && prevJobID != jobID {
		if set := m.scheduleWaitByJob[prevJobID]; set != nil {
			delete(set, scheduleID)
			if len(set) == 0 {
				delete(m.scheduleWaitByJob, prevJobID)
			}
		}
	}
	m.scheduleWaitJobBySched[scheduleID] = jobID
	if m.scheduleWaitByJob[jobID] == nil {
		m.scheduleWaitByJob[jobID] = make(map[string]struct{})
	}
	m.scheduleWaitByJob[jobID][scheduleID] = struct{}{}
	return nil
}

func (m *memStore) ClearScheduleBufferedWait(_ context.Context, scheduleID string) error {
	if scheduleID == "" {
		return redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if prevJobID, ok := m.scheduleWaitJobBySched[scheduleID]; ok {
		delete(m.scheduleWaitJobBySched, scheduleID)
		if set := m.scheduleWaitByJob[prevJobID]; set != nil {
			delete(set, scheduleID)
			if len(set) == 0 {
				delete(m.scheduleWaitByJob, prevJobID)
			}
		}
	}
	return nil
}

func (m *memStore) WakeSchedulesForJob(_ context.Context, jobID string) (int, error) {
	if jobID == "" {
		return 0, redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	set := m.scheduleWaitByJob[jobID]
	if len(set) == 0 {
		return 0, nil
	}
	schedIDs := make([]string, 0, len(set))
	for sid := range set {
		schedIDs = append(schedIDs, sid)
	}
	slices.Sort(schedIDs)
	delete(m.scheduleWaitByJob, jobID)
	if m.scheduleDueIdx == nil {
		m.scheduleDueIdx = make(map[string]int64)
	}
	woken := 0
	bucket := m.entities[domain.KindSchedule]
	for _, sid := range schedIDs {
		rec, ok := bucket[sid]
		if !ok {
			if m.scheduleWaitJobBySched[sid] == jobID {
				delete(m.scheduleWaitJobBySched, sid)
			}
			continue
		}
		var sched domain.Schedule
		if err := json.Unmarshal(rec.payload, &sched); err != nil {
			if m.scheduleWaitJobBySched[sid] == jobID {
				delete(m.scheduleWaitJobBySched, sid)
			}
			continue
		}
		if !sched.Paused && sched.OverlapPolicy == domain.OverlapBufferOne && sched.BufferedScheduledAt != nil {
			if len(sched.LastRunJobIDs) > 0 {
				matched := slices.Contains(sched.LastRunJobIDs, jobID)
				if !matched {
					continue
				}
			} else if sched.LastJobID != nil && *sched.LastJobID != "" && *sched.LastJobID != jobID {
				continue
			}
		}
		delete(m.scheduleWaitJobBySched, sid)
		if !sched.Paused {
			if dueAt := sched.DueAt(); dueAt != nil {
				m.scheduleDueIdx[sid] = dueAt.UTC().UnixMilli()
				woken++
			}
		}
	}
	return woken, nil
}

func (m *memStore) ScanBufferedWaitScheduleIDs(_ context.Context, cursor string, limit int) ([]string, string, error) {
	if limit < 1 {
		return nil, "", redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	ids := make([]string, 0, len(m.scheduleWaitJobBySched))
	for sid := range m.scheduleWaitJobBySched {
		if cursor == "" || sid > cursor {
			ids = append(ids, sid)
		}
	}
	slices.Sort(ids)
	if len(ids) > limit {
		page := ids[:limit]
		return page, page[len(page)-1], nil
	}
	return ids, "", nil
}

func (m *memStore) PruneTenantQuotaIDs(_ context.Context, tenantID string, quotaIDs ...string) error {
	if _, err := redisstore.TenantQuotaTenantIndexKey(tenantID); err != nil {
		return redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	set := m.quotaTenantIdx[tenantID]
	if set == nil {
		return nil
	}
	bucket := m.entities[domain.KindTenantQuota]
	for _, id := range quotaIDs {
		stillMember := false
		if rec, ok := bucket[id]; ok {
			var decoded struct {
				ID       string `json:"id"`
				TenantID string `json:"tenant_id"`
			}
			if err := json.Unmarshal(rec.payload, &decoded); err == nil && decoded.ID == id && decoded.TenantID == tenantID {
				stillMember = true
			}
		}
		if !stillMember {
			delete(set, id)
		}
	}
	return nil
}

func (m *memStore) LoadTenantJobCounts(_ context.Context, tenantID string) (queued, active int64, err error) {
	if tenantID == "" {
		return 0, 0, redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	counts := m.jobAdm[tenantID]
	return counts["queued"], counts["active"], nil
}

func (m *memStore) JobConcurrencyIdentityActivated(context.Context) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.jobConcurrencyActivated, nil
}

func memJobRepositoryKey(impact *domain.JobImpact) (string, bool) {
	if impact == nil {
		return "", true
	}
	if impact.RepositoryID < 0 || impact.RepositoryID > 9007199254740991 {
		return "", false
	}
	if impact.RepositoryID > 0 {
		return "repository-id:" + strconv.FormatInt(impact.RepositoryID, 10), true
	}
	if impact.Repo == "" {
		return "", false
	}
	return "repository-name:" + impact.Repo, true
}
