package control

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// IsEmpty reports whether no approval filter predicates are set.
func (f ApprovalListFilter) IsEmpty() bool {
	return f.Status == nil
}

// Validate checks populated approval filter predicates before querying storage.
func (f ApprovalListFilter) Validate() error {
	if f.Status != nil && !f.Status.Valid() {
		return badRequest(fmt.Sprintf("invalid approval status %q", *f.Status), nil)
	}
	return nil
}

// ListApprovals lists Approval records with cursor pagination and optional status filtering.
func (s *approvalService) ListApprovals(ctx context.Context, filter ApprovalListFilter, cursor string, limit int) (ListPage[domain.Approval], error) {
	if err := filter.Validate(); err != nil {
		return ListPage[domain.Approval]{}, err
	}
	if filter.IsEmpty() {
		return listEntities[domain.Approval](ctx, s.svc, domain.KindApproval, cursor, limit)
	}
	return listApprovalsFiltered(ctx, s.svc, *filter.Status, cursor, limit)
}

func (s *approvalService) ensureApprovalStatusIndexesReady(ctx context.Context, scanLimit int) error {
	if s.approvalStatusBackfilled.Load() {
		return nil
	}
	if _, err := s.svc.deps.Aux.BackfillApprovalStatusIndexes(ctx, max(scanLimit, 64)); err != nil {
		return translateError(err)
	}
	s.approvalStatusBackfilled.Store(true)
	return nil
}

func (s *approvalService) syncApprovalStatusIndex(ctx context.Context, id string, status domain.ApprovalStatus) error {
	if err := s.svc.deps.Aux.SyncApprovalStatusIndex(ctx, id, status); err != nil {
		return translateError(err)
	}
	return nil
}

func (s *approvalService) removeApprovalStatusIndex(ctx context.Context, id string) error {
	if err := s.svc.deps.Aux.RemoveApprovalStatusIndex(ctx, id); err != nil {
		return translateError(err)
	}
	return nil
}

func listApprovalsFiltered(ctx context.Context, s *Service, status domain.ApprovalStatus, cursor string, limit int) (ListPage[domain.Approval], error) {
	var zero ListPage[domain.Approval]
	n, err := s.normalizeLimit(limit)
	if err != nil {
		return zero, err
	}
	if err := s.ensureApprovalStatusIndexesReady(ctx, n); err != nil {
		return zero, err
	}
	batchSize := max(n+1, 32)
	items := make([]domain.Approval, 0, n)
	var staleIDs []string
	scanCursor := cursor
	var seenCursors map[string]bool
	hasMore := false

	for !hasMore {
		ids, batchNext, err := s.deps.Aux.ListApprovalStatusIDs(ctx, status, scanCursor, batchSize)
		if err != nil {
			return zero, translateError(err)
		}
		var batchStale []string
		items, batchStale, hasMore, err = collectFilteredStatusBatch(
			ctx,
			domain.KindApproval,
			ids,
			items,
			n,
			s.deps.Aux.LoadApprovalsBatch,
			func(a domain.Approval) bool { return a.Status == status },
		)
		if err != nil {
			return zero, err
		}
		staleIDs = append(staleIDs, batchStale...)
		if hasMore || batchNext == "" {
			break
		}
		if seenCursors == nil {
			seenCursors = map[string]bool{cursor: true}
		}
		if seenCursors[batchNext] {
			return zero, conflict(ErrCodeStateConflict, "approval status index cursor did not make progress", nil)
		}
		seenCursors[batchNext] = true
		scanCursor = batchNext
	}

	if len(staleIDs) > 0 {
		// Best-effort lazy pruning: stale members are already excluded from the
		// response, so a transient prune failure must not fail the read.
		_ = s.deps.Aux.PruneApprovalStatusIDs(ctx, status, staleIDs...)
	}
	var nextCursor string
	if hasMore && len(items) > 0 {
		nextCursor = items[len(items)-1].ID
	}
	return ListPage[domain.Approval]{Items: items, NextCursor: nextCursor}, nil
}

func collectFilteredStatusBatch[T any](
	ctx context.Context,
	kind domain.EntityKind,
	ids []string,
	items []T,
	limit int,
	loadBatch func(context.Context, []string) ([]redisstore.LoadedEntity, error),
	matches func(T) bool,
) ([]T, []string, bool, error) {
	if len(ids) == 0 {
		return items, nil, false, nil
	}
	for _, id := range ids {
		if err := domain.ValidateEntityID(kind, id); err != nil {
			return nil, nil, false, badRequest(err.Error(), err)
		}
	}
	loaded, err := loadBatch(ctx, ids)
	if err != nil {
		return nil, nil, false, translateError(err)
	}
	if len(loaded) != len(ids) {
		return nil, nil, false, fmt.Errorf("control: unexpected batch %s load count %d for %d ids", kind, len(loaded), len(ids))
	}
	var stale []string
	var zeroItem T
	var item T
	for i, entry := range loaded {
		id := ids[i]
		if !entry.Found {
			stale = append(stale, id)
			continue
		}
		item = zeroItem
		if err := json.Unmarshal(entry.Payload, &item); err != nil {
			return nil, nil, false, fmt.Errorf("control: decode %s %q: %w", kind, id, err)
		}
		if !matches(item) {
			stale = append(stale, id)
			continue
		}
		if len(items) < limit {
			items = append(items, item)
			continue
		}
		return items, stale, true, nil
	}
	return items, stale, false, nil
}
