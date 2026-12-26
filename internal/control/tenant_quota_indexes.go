package control

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func (s *Service) ListTenantQuotas(ctx context.Context, cursor string, limit int) (ListPage[domain.TenantQuota], error) {
	return listEntities[domain.TenantQuota](ctx, s, domain.KindTenantQuota, cursor, limit)
}
func (s *Service) CreateTenantQuota(ctx context.Context, opts MutateOptions, q domain.TenantQuota) (domain.TenantQuota, int64, error) {
	return createEntity(ctx, s, domain.KindTenantQuota, opts, q, func(v *domain.TenantQuota) *domain.Envelope { return &v.Envelope },
		func(ctx context.Context, created domain.TenantQuota) error {
			return s.syncTenantQuotaProjection(ctx, created.ID, "", created.TenantID)
		})
}
func (s *Service) GetTenantQuota(ctx context.Context, id string) (domain.TenantQuota, int64, error) {
	return getEntity[domain.TenantQuota](ctx, s, domain.KindTenantQuota, id)
}
func (s *Service) PutTenantQuota(ctx context.Context, id string, opts MutateOptions, q domain.TenantQuota) (domain.TenantQuota, int64, error) {
	return putEntity(ctx, s, domain.KindTenantQuota, id, opts, q, func(v *domain.TenantQuota) *domain.Envelope { return &v.Envelope },
		func(ctx context.Context, prev, next domain.TenantQuota) error {
			return s.syncTenantQuotaProjection(ctx, next.ID, prev.TenantID, next.TenantID)
		})
}
func (s *Service) DeleteTenantQuota(ctx context.Context, id string, opts MutateOptions) error {
	return deleteEntity(ctx, s, domain.KindTenantQuota, id, opts, func(ctx context.Context, prevRaw json.RawMessage) error {
		var prev domain.TenantQuota
		if err := json.Unmarshal(prevRaw, &prev); err != nil {
			return err
		}
		return s.syncDeletedTenantQuotaProjection(ctx, prev)
	})
}

func (s *Service) syncTenantQuotaProjection(ctx context.Context, id, prevTenantID, nextTenantID string) error {
	return translateError(s.deps.Aux.SyncTenantQuotaTenantIndex(ctx, id, prevTenantID, nextTenantID))
}

func (s *Service) syncDeletedTenantQuotaProjection(ctx context.Context, prev domain.TenantQuota) error {
	return s.syncTenantQuotaProjection(ctx, prev.ID, prev.TenantID, "")
}

func (s *Service) replayTenantQuotaPutJournal(ctx context.Context, journal entityMutationJournal) error {
	var next domain.TenantQuota
	if err := json.Unmarshal(journal.ResponsePayload, &next); err != nil {
		return fmt.Errorf("control: decode journaled tenant quota %q: %w", journal.EntityID, err)
	}
	return s.syncTenantQuotaProjection(ctx, next.ID, bundleExistingTenantID(journal.PreviousPayload), next.TenantID)
}

func (s *Service) replayTenantQuotaDeleteJournal(ctx context.Context, journal entityMutationJournal) error {
	var prev domain.TenantQuota
	if err := json.Unmarshal(journal.PreviousPayload, &prev); err != nil {
		return fmt.Errorf("control: decode journaled deleted tenant quota %q: %w", journal.EntityID, err)
	}
	return s.syncDeletedTenantQuotaProjection(ctx, prev)
}

func bundleExistingTenantID(existing json.RawMessage) string {
	if len(existing) == 0 {
		return ""
	}
	var rec struct {
		TenantID string `json:"tenant_id"`
	}
	if json.Unmarshal(existing, &rec) != nil {
		return ""
	}
	return rec.TenantID
}

func (s *Service) findTenantQuota(ctx context.Context, tenantID string) (domain.TenantQuota, bool, error) {
	return s.findTenantQuotaWithPrune(ctx, tenantID, true)
}

func (s *Service) findTenantQuotaWithPrune(ctx context.Context, tenantID string, pruneStale bool) (domain.TenantQuota, bool, error) {
	if tenantID == "" {
		return domain.TenantQuota{}, false, nil
	}
	batchSize := max(s.cfg.MaxPageLimit, poolIndexBatchLimit)
	var matched domain.TenantQuota
	var found bool
	var staleIDs []string
	cursor := ""
	seenCursors := map[string]bool{"": true}
	for {
		ids, nextCursor, err := s.deps.Aux.ListTenantQuotaIDs(ctx, tenantID, cursor, batchSize)
		if err != nil {
			return domain.TenantQuota{}, false, translateError(err)
		}
		if len(ids) > 0 {
			q, ok, batchStale, loadErr := s.findFirstLiveTenantQuota(ctx, tenantID, ids)
			if loadErr != nil {
				return domain.TenantQuota{}, false, loadErr
			}
			staleIDs = append(staleIDs, batchStale...)
			if ok {
				matched = q
				found = true
				break
			}
		}
		if nextCursor == "" {
			break
		}
		if seenCursors[nextCursor] {
			return domain.TenantQuota{}, false, conflict(ErrCodeStateConflict, "tenant quota index cursor did not make progress", nil)
		}
		seenCursors[nextCursor] = true
		cursor = nextCursor
	}
	if pruneStale && len(staleIDs) > 0 {
		// Best-effort lazy pruning: stale members are already skipped, so a
		// transient prune failure must not block job admission.
		_ = s.deps.Aux.PruneTenantQuotaIDs(ctx, tenantID, staleIDs...)
	}
	return matched, found, nil
}

func (s *Service) findFirstLiveTenantQuota(ctx context.Context, tenantID string, ids []string) (domain.TenantQuota, bool, []string, error) {
	loaded, err := s.deps.Aux.LoadTenantQuotasBatch(ctx, ids)
	if err != nil {
		return domain.TenantQuota{}, false, nil, translateError(err)
	}
	if len(loaded) != len(ids) {
		return domain.TenantQuota{}, false, nil, fmt.Errorf("control: unexpected batch tenant quota load count %d for %d ids", len(loaded), len(ids))
	}
	var stale []string
	for i, entry := range loaded {
		id := ids[i]
		if !entry.Found {
			stale = append(stale, id)
			continue
		}
		var q domain.TenantQuota
		if err := json.Unmarshal(entry.Payload, &q); err != nil {
			return domain.TenantQuota{}, false, nil, fmt.Errorf("control: decode tenant quota %q: %w", id, err)
		}
		if q.TenantID != tenantID {
			stale = append(stale, id)
			continue
		}
		return q, true, stale, nil
	}
	return domain.TenantQuota{}, false, stale, nil
}
