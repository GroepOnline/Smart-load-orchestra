package control

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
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
func (s *Service) ListApprovals(ctx context.Context, filter ApprovalListFilter, cursor string, limit int) (ListPage[domain.Approval], error) {
	if err := filter.Validate(); err != nil {
		return ListPage[domain.Approval]{}, err
	}
	if filter.IsEmpty() {
		return listEntities[domain.Approval](ctx, s, domain.KindApproval, cursor, limit)
	}
	return listApprovalsFiltered(ctx, s, *filter.Status, cursor, limit)
}

func listApprovalsFiltered(ctx context.Context, s *Service, status domain.ApprovalStatus, cursor string, limit int) (ListPage[domain.Approval], error) {
	var zero ListPage[domain.Approval]
	n, err := s.normalizeLimit(limit)
	if err != nil {
		return zero, err
	}
	batchSize := max(n+1, 32)
	items := make([]domain.Approval, 0, n)
	scanCursor := cursor
	seenCursors := map[string]bool{cursor: true}
	hasMore := false

	for !hasMore {
		raws, batchNext, err := s.deps.Entities.Scan(ctx, domain.KindApproval, scanCursor, batchSize)
		if err != nil {
			return zero, translateError(err)
		}
		for _, raw := range raws {
			var item domain.Approval
			if err := json.Unmarshal(raw, &item); err != nil {
				return zero, fmt.Errorf("control: decode %s list item: %w", domain.KindApproval, err)
			}
			if item.Status != status {
				continue
			}
			if len(items) < n {
				items = append(items, item)
				continue
			}
			hasMore = true
			break
		}
		if hasMore || batchNext == "" {
			break
		}
		if seenCursors[batchNext] {
			return zero, conflict(ErrCodeStateConflict, "approval scan cursor did not make progress", nil)
		}
		seenCursors[batchNext] = true
		scanCursor = batchNext
	}

	var nextCursor string
	if hasMore && len(items) > 0 {
		nextCursor = items[len(items)-1].ID
	}
	return ListPage[domain.Approval]{Items: items, NextCursor: nextCursor}, nil
}

// CreateApproval creates a new approval request. Terminal decision states and
// reviewer identity cannot be minted by the caller: every user-created record
// starts as an unreviewed pending request.
func (s *Service) CreateApproval(ctx context.Context, opts MutateOptions, a domain.Approval) (domain.Approval, int64, error) {
	a.Status = domain.ApprovalPending
	a.Reviewer = nil
	a.Consumption = nil
	return createEntity(ctx, s, domain.KindApproval, opts, a, func(v *domain.Approval) *domain.Envelope { return &v.Envelope }, nil)
}

// GetApproval loads an Approval record by ID.
func (s *Service) GetApproval(ctx context.Context, id string) (domain.Approval, int64, error) {
	return getEntity[domain.Approval](ctx, s, domain.KindApproval, id)
}

// PutApproval updates an Approval record while enforcing DecisionFSM transitions
// and rejecting unchanged status or consumed-gate writes with 409 Conflict.
func (s *Service) PutApproval(ctx context.Context, id string, opts MutateOptions, a domain.Approval) (domain.Approval, int64, error) {
	if err := domain.ValidateEntityID(domain.KindApproval, id); err != nil {
		return domain.Approval{}, 0, badRequest(err.Error(), err)
	}
	prev, _, err := getEntity[domain.Approval](ctx, s, domain.KindApproval, id)
	if err != nil {
		return domain.Approval{}, 0, err
	}
	if a.Action != prev.Action || a.ResourceID != prev.ResourceID {
		return domain.Approval{}, 0, unprocessable(ErrCodeUnprocessable, "approval action and resource_id are immutable", nil)
	}
	if prev.Consumption != nil {
		return domain.Approval{}, 0, conflict(ErrCodeStateConflict, "approval has already been consumed", nil)
	}
	if a.Status == prev.Status {
		return domain.Approval{}, 0, conflict(ErrCodeStateConflict, fmt.Sprintf("approval is already %q; unchanged status writes are not permitted", prev.Status), domain.ErrIllegalTransition)
	}
	check := prev
	var ev domain.DecisionEvent
	switch a.Status {
	case domain.ApprovalApproved:
		ev = domain.DecisionApprove
	case domain.ApprovalRejected:
		ev = domain.DecisionReject
	default:
		return domain.Approval{}, 0, conflict(ErrCodeStateConflict, fmt.Sprintf("cannot transition approval from %q to %q", prev.Status, a.Status), domain.ErrIllegalTransition)
	}
	if err := check.Apply(ev); err != nil {
		return domain.Approval{}, 0, translateError(err)
	}
	if err := s.requireApprovalReviewer(opts); err != nil {
		return domain.Approval{}, 0, err
	}
	a.Reviewer = &opts.Reviewer
	// Consumption is service-owned. A caller can no more unspend an approval
	// than it can mint a reviewer identity.
	a.Consumption = prev.Consumption
	return putEntity(ctx, s, domain.KindApproval, id, opts, a, func(v *domain.Approval) *domain.Envelope { return &v.Envelope }, nil)
}

// DeleteApproval deletes an Approval record with If-Match CAS.
func (s *Service) DeleteApproval(ctx context.Context, id string, opts MutateOptions) error {
	return deleteEntity(ctx, s, domain.KindApproval, id, opts, nil)
}

func approvalConsumptionToken(opts MutateOptions, operation string, action domain.ApprovalAction, resourceID string, incarnation ...string) string {
	precondition := "none"
	switch {
	case opts.Precondition.IfMatch != nil:
		precondition = "ifmatch:" + *opts.Precondition.IfMatch
	case opts.Precondition.IfNoneMatch != nil:
		precondition = "ifnonematch:" + *opts.Precondition.IfNoneMatch
	}
	key := opts.IdempotencyKey + "|" + precondition
	parts := []string{"approval-consumption-v1", idempotencyTenant(opts), operation, string(action), resourceID, key}
	parts = append(parts, incarnation...)
	return deterministicEventID(parts...)
}

// requireApproval spends an approved Approval at most once. Consumption is
// atomic CAS before the guarded mutation crosses its own side-effect boundary;
// the deterministic token lets exactly the same mutation retry and finish after
// a crash. Entity deletes bind that token to the store incarnation, while any
// different mutation must obtain a fresh approval.
func (s *Service) requireApproval(ctx context.Context, action domain.ApprovalAction, resourceID string, opts MutateOptions, operation string, incarnation ...string) error {
	return s.requireApprovalMode(ctx, action, resourceID, opts, operation, true, incarnation...)
}

// retryableConsumeError reports a lost consume CAS, so the caller can re-scan
// for the approval another mutation just spent. The bounded caller decides how
// many concurrent spends it tolerates before asking for a fresh approval.
func retryableConsumeError(err error) bool {
	ce, ok := AsControlError(err)
	return ok && (ce.Code == ErrCodePreconditionFailed || ce.Code == ErrCodeStateConflict)
}

func (s *Service) requireApprovalMode(ctx context.Context, action domain.ApprovalAction, resourceID string, opts MutateOptions, operation string, consume bool, incarnation ...string) error {
	if !s.cfg.ApprovalPolicy.Requires(action) {
		return nil
	}
	token := approvalConsumptionToken(opts, operation, action, resourceID, incarnation...)
	for attempt, maxAttempts := 0, 1+s.cfg.ApprovalPolicy.ConsumeMaxRetries; attempt < maxAttempts; attempt++ {
		active, consumed, err := s.findApprovalForConsumption(ctx, action, resourceID, token)
		if err != nil {
			return err
		}
		if consumed != nil {
			return nil
		}
		if active != nil {
			switch active.Status {
			case domain.ApprovalApproved:
				if opts.DryRun || !consume {
					return nil
				}
				if err := s.consumeApproval(ctx, *active, token); err != nil {
					if retryableConsumeError(err) {
						continue
					}
					return err
				}
				return nil
			case domain.ApprovalPending:
				return &ApprovalRequiredError{Approval: *active}
			}
		}
		return s.requireFreshApproval(ctx, action, resourceID, opts)
	}
	// Every candidate approval was spent by concurrent mutations. Ask for a
	// fresh approval instead of letting this mutation reuse either foreign spend.
	return s.requireFreshApproval(ctx, action, resourceID, opts)
}

func (s *Service) requireFreshApproval(ctx context.Context, action domain.ApprovalAction, resourceID string, opts MutateOptions) error {
	pending, err := s.newPendingApproval(action, resourceID)
	if err != nil {
		return err
	}
	if err := s.createPendingApproval(ctx, pending, opts.DryRun); err != nil {
		return err
	}
	return &ApprovalRequiredError{Approval: pending}
}

func (s *Service) consumeApproval(ctx context.Context, approval domain.Approval, token string) error {
	prevRaw, storeRev, lifecycle, err := s.deps.Entities.LoadWithLifecycle(ctx, domain.KindApproval, approval.ID)
	if err != nil {
		return translateError(err)
	}
	var current domain.Approval
	if err := json.Unmarshal(prevRaw, &current); err != nil {
		return unprocessable(ErrCodeUnprocessable, "stored approval is invalid", err)
	}
	if current.Consumption != nil {
		if current.Consumption.Token == token {
			return nil
		}
		return conflict(ErrCodeStateConflict, "approval has already been consumed", nil)
	}
	if current.Status != domain.ApprovalApproved {
		return conflict(ErrCodeStateConflict, "approval is not approved", nil)
	}
	prev := current
	now := s.nowUTC()
	current.Consumption = &domain.ApprovalConsumption{Token: token, ConsumedAt: now}
	current.UpdatedAt = now
	raw, err := json.Marshal(current)
	if err != nil {
		return err
	}
	if err := s.validateRawAndDomain(ctx, domain.KindApproval, raw, current.Validate); err != nil {
		return err
	}
	_, _, err = executePutMutation(ctx, s, domain.KindApproval, current.ID, storeRev, storeRev, prevRaw, raw, token, lifecycle, prev, current, nil)
	return err
}

func (s *Service) ensureApprovalIndexesReady(ctx context.Context) error {
	if s.approvalIndexBackfilled.Load() {
		return nil
	}
	if _, err := s.deps.Aux.BackfillApprovalSecondaryIndexes(ctx, s.cfg.MaxPageLimit); err != nil {
		return translateError(err)
	}
	s.approvalIndexBackfilled.Store(true)
	return nil
}

func (s *Service) lookupConsumedApproval(ctx context.Context, action domain.ApprovalAction, resourceID, token string) (*domain.Approval, error) {
	id, found, err := s.deps.Aux.LookupConsumedApprovalID(ctx, token)
	if err != nil {
		return nil, translateError(err)
	}
	if !found {
		return nil, nil
	}
	if err := domain.ValidateEntityID(domain.KindApproval, id); err != nil {
		return nil, nil
	}
	raw, _, err := s.deps.Entities.Load(ctx, domain.KindApproval, id)
	if err != nil {
		if ce, ok := AsControlError(translateError(err)); ok && ce.Code == ErrCodeNotFound {
			return nil, nil
		}
		return nil, translateError(err)
	}
	var a domain.Approval
	if err := json.Unmarshal(raw, &a); err != nil {
		return nil, fmt.Errorf("control: decode %s %q: %w", domain.KindApproval, id, err)
	}
	if a.Action == action && a.ResourceID == resourceID && a.Status == domain.ApprovalApproved && a.Consumption != nil && a.Consumption.Token == token {
		return &a, nil
	}
	return nil, nil
}

func (s *Service) findApprovalForConsumption(ctx context.Context, action domain.ApprovalAction, resourceID, token string) (*domain.Approval, *domain.Approval, error) {
	if err := s.ensureApprovalIndexesReady(ctx); err != nil {
		return nil, nil, err
	}
	// Check the consumption token secondary index first so crash-recovery
	// replays resolve in O(1) without touching active or historical records.
	if consumed, err := s.lookupConsumedApproval(ctx, action, resourceID, token); err != nil {
		return nil, nil, err
	} else if consumed != nil {
		return nil, consumed, nil
	}

	var pending *domain.Approval
	var staleIDs []string
	cursor := ""
	seenCursors := map[string]bool{cursor: true}
	for {
		ids, nextCursor, err := s.deps.Aux.ListActiveApprovalIDs(ctx, action, resourceID, cursor, s.cfg.MaxPageLimit)
		if err != nil {
			return nil, nil, translateError(err)
		}
		if len(ids) > 0 {
			approved, batchPending, batchStale, err := s.selectActiveApprovalFromBatch(ctx, action, resourceID, ids)
			if err != nil {
				return nil, nil, err
			}
			staleIDs = append(staleIDs, batchStale...)
			if approved != nil {
				if len(staleIDs) > 0 {
					_ = s.deps.Aux.PruneActiveApprovalIDs(ctx, action, resourceID, staleIDs...)
				}
				return approved, nil, nil
			}
			if pending == nil && batchPending != nil {
				pending = batchPending
			}
		}
		if nextCursor == "" {
			break
		}
		if seenCursors[nextCursor] {
			return nil, nil, conflict(ErrCodeStateConflict, "approval active index cursor did not make progress", nil)
		}
		seenCursors[nextCursor] = true
		cursor = nextCursor
	}
	if len(staleIDs) > 0 {
		// Best-effort lazy pruning: stale members are already excluded from selection.
		_ = s.deps.Aux.PruneActiveApprovalIDs(ctx, action, resourceID, staleIDs...)
	}
	return pending, nil, nil
}

func (s *Service) selectActiveApprovalFromBatch(
	ctx context.Context,
	action domain.ApprovalAction,
	resourceID string,
	ids []string,
) (approved, pending *domain.Approval, stale []string, err error) {
	loaded, err := s.deps.Aux.LoadApprovalsBatch(ctx, ids)
	if err != nil {
		return nil, nil, nil, translateError(err)
	}
	if len(loaded) != len(ids) {
		return nil, nil, nil, fmt.Errorf("control: unexpected batch approval load count %d for %d ids", len(loaded), len(ids))
	}
	for i, entry := range loaded {
		id := ids[i]
		if !entry.Found {
			stale = append(stale, id)
			continue
		}
		var a domain.Approval
		if err := json.Unmarshal(entry.Payload, &a); err != nil {
			return nil, nil, nil, fmt.Errorf("control: decode %s %q: %w", domain.KindApproval, id, err)
		}
		if a.Action != action || a.ResourceID != resourceID || a.Consumption != nil {
			stale = append(stale, id)
			continue
		}
		switch a.Status {
		case domain.ApprovalApproved:
			candidate := a
			return &candidate, pending, stale, nil
		case domain.ApprovalPending:
			if pending == nil {
				candidate := a
				pending = &candidate
			}
		default:
			stale = append(stale, id)
		}
	}
	return nil, pending, stale, nil
}

func (s *Service) newPendingApproval(action domain.ApprovalAction, resourceID string) (domain.Approval, error) {
	id, err := s.deps.IDs.NewEntityID(domain.KindApproval)
	if err != nil {
		return domain.Approval{}, err
	}
	now := s.nowUTC()
	return domain.Approval{
		Envelope: domain.Envelope{
			ID:            id,
			SchemaVersion: domain.SchemaV1,
			Revision:      1,
			CreatedAt:     now,
			UpdatedAt:     now,
		},
		Action:     action,
		ResourceID: resourceID,
		Status:     domain.ApprovalPending,
	}, nil
}

func (s *Service) createPendingApproval(ctx context.Context, pending domain.Approval, dryRun bool) error {
	raw, err := json.Marshal(pending)
	if err != nil {
		return err
	}
	if err := s.validateRawAndDomain(ctx, domain.KindApproval, raw, pending.Validate); err != nil {
		return err
	}
	if dryRun {
		return nil
	}
	if err := s.deps.Entities.Create(ctx, domain.KindApproval, raw); err != nil {
		return translateError(err)
	}
	return s.emitEventWithID(ctx, deterministicEventID("approval-requested-v1", pending.ID), "approval.requested", pending.ID, nil, nil, map[string]any{
		"approval_id": pending.ID,
		"action":      string(pending.Action),
		"resource_id": pending.ResourceID,
	})
}

// ReplayDLQ exercises the dlq:replay ApprovalPolicy gate and emits a replay event.
func (s *Service) ReplayDLQ(ctx context.Context, opts MutateOptions, jobID string) (AcceptedResult, error) {
	var zero AcceptedResult
	if err := domain.ValidateEntityID(domain.KindJob, jobID); err != nil {
		return zero, badRequest(err.Error(), err)
	}
	res, err := runIdempotent(ctx, s, opts, "dlq_replay", jobID, map[string]string{"job_id": jobID}, jobID, "",
		func(ctx context.Context, _ string, _ bool) (idemOutcome[AcceptedResult], error) {
			var out idemOutcome[AcceptedResult]
			if _, _, err := getEntity[domain.Job](ctx, s, domain.KindJob, jobID); err != nil {
				return out, err
			}
			if err := s.requireApproval(ctx, domain.ApprovalDLQReplay, jobID, opts, "dlq_replay"); err != nil {
				return out, err
			}
			if !opts.DryRun {
				if err := s.emitEventWithID(ctx, sagaEventID(opts, "dlq_replay", jobID), "dlq.replayed", jobID, nil, nil, map[string]any{"job_id": jobID}); err != nil {
					return out, err
				}
			}
			return idemOutcome[AcceptedResult]{Value: AcceptedResult{ID: jobID, State: "accepted"}, Status: 202}, nil
		})
	if err != nil {
		return zero, err
	}
	return res.Value, nil
}
