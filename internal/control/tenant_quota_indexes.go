package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type tenantQuotaMutationStore interface {
	EntityJournalPending(ctx context.Context, kind domain.EntityKind, mutationID string) (bool, error)
	CreateTenantQuota(ctx context.Context, payload json.RawMessage, tenantID string) error
	SaveTenantQuotaWithJournal(ctx context.Context, payload json.RawMessage, ifMatch int64, prevTenantID, nextTenantID, mutationID string, journal json.RawMessage, journalTTL time.Duration, lifecycle string) (int64, error)
	RemoveTenantQuotaWithJournal(ctx context.Context, id string, ifMatch int64, prevTenantID, mutationID string, journal json.RawMessage, journalTTL time.Duration, lifecycle string) error
	CompleteEntityJournal(ctx context.Context, kind domain.EntityKind, mutationID string) error
}

func tenantQuotaStore(s *Service) (tenantQuotaMutationStore, error) {
	store, ok := s.deps.Aux.(tenantQuotaMutationStore)
	if !ok {
		return nil, fmt.Errorf("control: aux store does not support atomic tenant quota mutations")
	}
	return store, nil
}

func (s *poolQuotaService) ListTenantQuotas(ctx context.Context, cursor string, limit int) (ListPage[domain.TenantQuota], error) {
	return listEntities[domain.TenantQuota](ctx, s.svc, domain.KindTenantQuota, cursor, limit)
}

func (s *poolQuotaService) CreateTenantQuota(ctx context.Context, opts MutateOptions, q domain.TenantQuota) (domain.TenantQuota, int64, error) {
	var zero domain.TenantQuota
	candidateID, err := prepareCreateID(s.svc, domain.KindTenantQuota, &q.Envelope)
	if err != nil {
		return zero, 0, err
	}
	res, err := runIdempotent(ctx, s.svc, opts, "create:"+string(domain.KindTenantQuota), "", q, candidateID, "",
		func(ctx context.Context, assignedID string, recovering bool) (idemOutcome[domain.TenantQuota], error) {
			var out idemOutcome[domain.TenantQuota]
			now := s.svc.nowUTC()
			cur := q
			cur.ID = assignedID
			cur.SchemaVersion = domain.SchemaV1
			cur.Revision = 1
			cur.CreatedAt = now
			cur.UpdatedAt = now
			raw, err := json.Marshal(cur)
			if err != nil {
				return out, err
			}
			if err := s.svc.validateRawAndDomain(ctx, domain.KindTenantQuota, raw, cur.Validate); err != nil {
				return out, err
			}
			if opts.DryRun {
				return idemOutcome[domain.TenantQuota]{Value: cur, Revision: 1, Status: 201}, nil
			}
			eventID := sagaEventID(opts, "create:"+string(domain.KindTenantQuota), "")
			if recovering {
				if recovered, rev, ok, recErr := recoverCreatedEntity[domain.TenantQuota](ctx, s.svc, domain.KindTenantQuota, assignedID, nil, eventID); recErr != nil {
					return out, recErr
				} else if ok {
					return idemOutcome[domain.TenantQuota]{Value: recovered, Revision: rev, Status: 201}, nil
				}
			}
			store, err := tenantQuotaStore(s.svc)
			if err != nil {
				return out, err
			}
			if err := store.CreateTenantQuota(ctx, raw, cur.TenantID); err != nil {
				return out, translateError(err)
			}
			if err := s.svc.emitEventWithID(ctx, eventID, string(domain.KindTenantQuota)+".created", assignedID, nil, nil, map[string]any{"id": assignedID}); err != nil {
				return out, err
			}
			return idemOutcome[domain.TenantQuota]{Value: cur, Revision: 1, Status: 201}, nil
		})
	if err != nil {
		return zero, 0, err
	}
	return res.Value, res.Revision, nil
}

func (s *poolQuotaService) GetTenantQuota(ctx context.Context, id string) (domain.TenantQuota, int64, error) {
	return getEntity[domain.TenantQuota](ctx, s.svc, domain.KindTenantQuota, id)
}

func (s *poolQuotaService) PutTenantQuota(ctx context.Context, id string, opts MutateOptions, q domain.TenantQuota) (domain.TenantQuota, int64, error) {
	var zero domain.TenantQuota
	pre, mutationID, err := preparePutEntity(s.svc, domain.KindTenantQuota, id, opts, q, func(v *domain.TenantQuota) *domain.Envelope { return &v.Envelope })
	if err != nil {
		return zero, 0, err
	}
	afterSave := func(ctx context.Context, prev, next domain.TenantQuota) error {
		return s.svc.syncTenantQuotaProjection(ctx, next.ID, prev.TenantID, next.TenantID)
	}
	prevRaw, curRev, lifecycle, err := s.svc.deps.Entities.LoadWithLifecycle(ctx, domain.KindTenantQuota, id)
	if err != nil {
		if errors.Is(err, redisstore.ErrNotFound) {
			if recovered, rev, handled, recErr := maybeRecoverPutMutation[domain.TenantQuota](ctx, s.svc, domain.KindTenantQuota, id, mutationID, opts.DryRun, afterSave); handled {
				return recovered, rev, recErr
			}
		}
		return zero, 0, translateError(err)
	}
	if recovered, rev, handled, recErr := maybeRecoverPutMutation[domain.TenantQuota](ctx, s.svc, domain.KindTenantQuota, id, mutationID, opts.DryRun, afterSave); handled {
		return recovered, rev, recErr
	}
	if curRev != pre.revision {
		return zero, 0, preconditionFailed(fmt.Sprintf("revision mismatch: expected %d, got %d", curRev, pre.revision), nil)
	}
	var prev domain.TenantQuota
	if err := json.Unmarshal(prevRaw, &prev); err != nil {
		return zero, 0, fmt.Errorf("control: decode existing tenant-quota %q: %w", id, err)
	}
	q.ID = id
	q.SchemaVersion = domain.SchemaV1
	q.Revision = curRev + 1
	q.CreatedAt = prev.CreatedAt
	q.UpdatedAt = s.svc.nowUTC()
	raw, err := json.Marshal(q)
	if err != nil {
		return zero, 0, err
	}
	if err := s.svc.validateRawAndDomain(ctx, domain.KindTenantQuota, raw, q.Validate); err != nil {
		return zero, 0, err
	}
	if opts.DryRun {
		return q, curRev + 1, nil
	}
	return executeTenantQuotaPutMutation(ctx, s.svc, id, pre.revision, curRev, prevRaw, raw, mutationID, lifecycle, prev, q)
}

func deleteEntityWithCustomMutation[T any](
	ctx context.Context,
	s *Service,
	kind domain.EntityKind,
	id string,
	opts MutateOptions,
	afterDelete func(context.Context, json.RawMessage) error,
	execute func(ctx context.Context, s *Service, id string, ifMatch, curRev int64, prevRaw json.RawMessage, mutationID, lifecycle string, prev T) error,
) error {
	if err := domain.ValidateEntityID(kind, id); err != nil {
		return badRequest(err.Error(), err)
	}
	pre, err := parsePrecondition(opts.Precondition, false)
	if err != nil {
		return err
	}
	mutationID, err := mutationEventID(opts, "delete", kind, id, pre.revision, struct{}{})
	if err != nil {
		return err
	}
	prevRaw, curRev, lifecycle, err := s.deps.Entities.LoadWithLifecycle(ctx, kind, id)
	if err != nil {
		if errors.Is(err, redisstore.ErrNotFound) && !opts.DryRun {
			if ok, recErr := recoverDeleteMutation(ctx, s, kind, id, mutationID, afterDelete); ok || recErr != nil {
				return recErr
			}
			// See deleteEntity: once no journal is retained, keep the documented
			// 404 rather than an undocumented 409 for an absent entity.
		}
		return translateError(err)
	}
	if !opts.DryRun {
		if ok, recErr := recoverDeleteMutation(ctx, s, kind, id, mutationID, afterDelete); ok || recErr != nil {
			return recErr
		}
	}
	if curRev != pre.revision {
		return preconditionFailed(fmt.Sprintf("revision mismatch: expected %d, got %d", curRev, pre.revision), nil)
	}
	if opts.DryRun {
		return nil
	}
	var prev T
	if err := json.Unmarshal(prevRaw, &prev); err != nil {
		return fmt.Errorf("control: decode existing %s %q: %w", kind, id, err)
	}
	return execute(ctx, s, id, pre.revision, curRev, prevRaw, mutationID, lifecycle, prev)
}

func (s *poolQuotaService) DeleteTenantQuota(ctx context.Context, id string, opts MutateOptions) error {
	return deleteEntityWithCustomMutation[domain.TenantQuota](ctx, s.svc, domain.KindTenantQuota, id, opts, s.svc.syncDeletedTenantQuotaPayload, executeTenantQuotaDeleteMutation)
}

func executeTenantQuotaPutMutation(
	ctx context.Context,
	s *Service,
	id string,
	ifMatch, curRev int64,
	prevRaw, raw json.RawMessage,
	mutationID, lifecycle string,
	prev, next domain.TenantQuota,
) (domain.TenantQuota, int64, error) {
	var zero domain.TenantQuota
	store, err := tenantQuotaStore(s)
	if err != nil {
		return zero, 0, err
	}
	nextRev := curRev + 1
	ev, err := s.newMutationEvent(string(domain.KindTenantQuota)+".updated", id, map[string]any{"id": id, "revision": nextRev})
	if err != nil {
		return zero, 0, err
	}
	journal, err := buildEntityMutationJournal(mutationID, "put", domain.KindTenantQuota, id, curRev, nextRev, prevRaw, raw, lifecycle, ev)
	if err != nil {
		return zero, 0, err
	}
	newRev, err := store.SaveTenantQuotaWithJournal(ctx, raw, ifMatch, prev.TenantID, next.TenantID, mutationID, journal, s.cfg.MutationJournalTTL, lifecycle)
	if err != nil {
		if errors.Is(err, redisstore.ErrRevisionMismatch) || errors.Is(err, redisstore.ErrNotFound) {
			afterSave := func(ctx context.Context, prev, next domain.TenantQuota) error {
				return s.syncTenantQuotaProjection(ctx, next.ID, prev.TenantID, next.TenantID)
			}
			if recovered, rev, ok, recErr := recoverPutMutation[domain.TenantQuota](ctx, s, domain.KindTenantQuota, id, mutationID, afterSave); ok || recErr != nil {
				return recovered, rev, recErr
			}
		}
		return zero, 0, translateError(err)
	}
	if err := publishJournalEvent(ctx, s, store, domain.KindTenantQuota, entityMutationJournal{MutationID: mutationID, Event: ev}); err != nil {
		return zero, 0, err
	}
	return next, newRev, nil
}

func executeTenantQuotaDeleteMutation(
	ctx context.Context,
	s *Service,
	id string,
	ifMatch, curRev int64,
	prevRaw json.RawMessage,
	mutationID, lifecycle string,
	prev domain.TenantQuota,
) error {
	store, err := tenantQuotaStore(s)
	if err != nil {
		return err
	}
	ev, err := s.newMutationEvent(string(domain.KindTenantQuota)+".deleted", id, map[string]any{"id": id})
	if err != nil {
		return err
	}
	journal, err := buildEntityMutationJournal(mutationID, "delete", domain.KindTenantQuota, id, curRev, 0, prevRaw, nil, lifecycle, ev)
	if err != nil {
		return err
	}
	if err := store.RemoveTenantQuotaWithJournal(ctx, id, ifMatch, prev.TenantID, mutationID, journal, s.cfg.MutationJournalTTL, lifecycle); err != nil {
		if errors.Is(err, redisstore.ErrRevisionMismatch) || errors.Is(err, redisstore.ErrNotFound) {
			if ok, recErr := recoverDeleteMutation(ctx, s, domain.KindTenantQuota, id, mutationID, s.syncDeletedTenantQuotaPayload); ok || recErr != nil {
				return recErr
			}
		}
		return translateError(err)
	}
	return publishJournalEvent(ctx, s, store, domain.KindTenantQuota, entityMutationJournal{MutationID: mutationID, Event: ev})
}

func (s *poolQuotaService) syncTenantQuotaProjection(ctx context.Context, id, prevTenantID, nextTenantID string) error {
	return translateError(s.svc.deps.Aux.SyncTenantQuotaTenantIndex(ctx, id, prevTenantID, nextTenantID))
}

func (s *poolQuotaService) syncDeletedTenantQuotaProjection(ctx context.Context, prev domain.TenantQuota) error {
	return s.svc.syncTenantQuotaProjection(ctx, prev.ID, prev.TenantID, "")
}

func (s *poolQuotaService) syncDeletedTenantQuotaPayload(ctx context.Context, prevRaw json.RawMessage) error {
	var prev domain.TenantQuota
	if err := json.Unmarshal(prevRaw, &prev); err != nil {
		return fmt.Errorf("control: decode journaled deleted tenant quota: %w", err)
	}
	return s.svc.syncDeletedTenantQuotaProjection(ctx, prev)
}

func (s *poolQuotaService) replayTenantQuotaPutJournal(ctx context.Context, journal entityMutationJournal) error {
	var next domain.TenantQuota
	if err := json.Unmarshal(journal.ResponsePayload, &next); err != nil {
		return fmt.Errorf("control: decode journaled tenant quota %q: %w", journal.EntityID, err)
	}
	return s.svc.syncTenantQuotaProjection(ctx, next.ID, bundleExistingTenantID(journal.PreviousPayload), next.TenantID)
}

func (s *poolQuotaService) replayTenantQuotaDeleteJournal(ctx context.Context, journal entityMutationJournal) error {
	var prev domain.TenantQuota
	if err := json.Unmarshal(journal.PreviousPayload, &prev); err != nil {
		return fmt.Errorf("control: decode journaled deleted tenant quota %q: %w", journal.EntityID, err)
	}
	return s.svc.syncDeletedTenantQuotaProjection(ctx, prev)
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

func (s *poolQuotaService) findTenantQuota(ctx context.Context, tenantID string) (domain.TenantQuota, bool, error) {
	return s.svc.findTenantQuotaWithPrune(ctx, tenantID, true)
}

func (s *poolQuotaService) findTenantQuotaWithPrune(ctx context.Context, tenantID string, pruneStale bool) (domain.TenantQuota, bool, error) {
	if tenantID == "" {
		return domain.TenantQuota{}, false, nil
	}
	batchSize := max(s.svc.cfg.MaxPageLimit, poolIndexBatchLimit)
	var matched domain.TenantQuota
	var found bool
	var staleIDs []string
	cursor := ""
	seenCursors := map[string]bool{"": true}
	for {
		ids, nextCursor, err := s.svc.deps.Aux.ListTenantQuotaIDs(ctx, tenantID, cursor, batchSize)
		if err != nil {
			return domain.TenantQuota{}, false, translateError(err)
		}
		if len(ids) > 0 {
			q, ok, batchStale, loadErr := s.svc.findFirstLiveTenantQuota(ctx, tenantID, ids)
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
		_ = s.svc.deps.Aux.PruneTenantQuotaIDs(ctx, tenantID, staleIDs...)
	}
	return matched, found, nil
}

func (s *poolQuotaService) findFirstLiveTenantQuota(ctx context.Context, tenantID string, ids []string) (domain.TenantQuota, bool, []string, error) {
	loaded, err := s.svc.deps.Aux.LoadTenantQuotasBatch(ctx, ids)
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
