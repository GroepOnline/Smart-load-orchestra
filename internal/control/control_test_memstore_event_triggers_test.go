package control

import (
	"context"
	"encoding/json"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func memEventTriggerIndexKey(source domain.EventTriggerSource, tenantID string) string {
	return string(source) + "\x00" + tenantID
}

func (m *memStore) syncEventTriggerIndexesLocked(id string, prevRaw, nextRaw json.RawMessage) {
	if m.eventTriggerEnabledIdx == nil {
		m.eventTriggerEnabledIdx = make(map[string]map[string]struct{})
	}
	if len(prevRaw) > 0 {
		var prev domain.EventTrigger
		if err := json.Unmarshal(prevRaw, &prev); err == nil && prev.EventSource.Valid() && prev.TenantID != "" {
			m.removeSetMemberLocked(m.eventTriggerEnabledIdx, memEventTriggerIndexKey(prev.EventSource, prev.TenantID), id)
		}
	}
	if len(nextRaw) > 0 {
		var next domain.EventTrigger
		if err := json.Unmarshal(nextRaw, &next); err == nil && next.Enabled && next.EventSource.Valid() && next.TenantID != "" {
			m.addSetMemberLocked(m.eventTriggerEnabledIdx, memEventTriggerIndexKey(next.EventSource, next.TenantID), id)
		}
	}
}

func (m *memStore) LoadEventsBatch(_ context.Context, ids []string) ([]redisstore.LoadedEntity, error) {
	return m.loadEntitiesBatch(domain.KindEvent, ids)
}

func (m *memStore) ListEnabledEventTriggerIDs(
	_ context.Context,
	source domain.EventTriggerSource,
	tenantID, cursor string,
	limit int,
) ([]string, string, error) {
	if _, err := redisstore.EventTriggerEnabledIndexKey(source, tenantID); err != nil {
		return nil, "", redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return scanMemStringSet(m.eventTriggerEnabledIdx[memEventTriggerIndexKey(source, tenantID)], cursor, limit)
}

func (m *memStore) LoadEventTriggersBatch(_ context.Context, ids []string) ([]redisstore.LoadedEntity, error) {
	return m.loadEntitiesBatch(domain.KindEventTrigger, ids)
}

func (m *memStore) PruneEnabledEventTriggerIDs(
	_ context.Context,
	source domain.EventTriggerSource,
	tenantID string,
	triggerIDs ...string,
) error {
	if _, err := redisstore.EventTriggerEnabledIndexKey(source, tenantID); err != nil {
		return redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	set := m.eventTriggerEnabledIdx[memEventTriggerIndexKey(source, tenantID)]
	if set == nil {
		return nil
	}
	bucket := m.entities[domain.KindEventTrigger]
	for _, id := range triggerIDs {
		stillMember := false
		if rec, ok := bucket[id]; ok {
			var trg domain.EventTrigger
			if err := json.Unmarshal(rec.payload, &trg); err == nil &&
				trg.ID == id && trg.Enabled &&
				trg.EventSource == source && trg.TenantID == tenantID {
				stillMember = true
			}
		}
		if !stillMember {
			delete(set, id)
		}
	}
	return nil
}

func (m *memStore) EventTriggerEnabledIndexBackfillCompleted(context.Context) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.eventTriggerIndexBackfilled, nil
}
