package control

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// ListApprovals lists Approval records with cursor pagination.
func (s *Service) ListApprovals(ctx context.Context, cursor string, limit int) (ListPage[domain.Approval], error) {
	return listEntities[domain.Approval](ctx, s, domain.KindApproval, cursor, limit)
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

// PutApproval updates an Approval record while enforcing DecisionFSM transitions.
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
	if a.Status != prev.Status {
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
		if opts.Reviewer == "" {
			return domain.Approval{}, 0, forbidden("approval decisions require an authenticated reviewer")
		}
		if !s.cfg.ApprovalPolicy.AllowsReviewer(opts.Scopes) {
			return domain.Approval{}, 0, forbidden("principal lacks an approval-reviewer scope")
		}
		a.Reviewer = &opts.Reviewer
	} else {
		a.Reviewer = prev.Reviewer
	}
	// Consumption is service-owned. A caller can no more unspend an approval
	// than it can mint a reviewer identity.
	a.Consumption = prev.Consumption
	return putEntity(ctx, s, domain.KindApproval, id, opts, a, func(v *domain.Approval) *domain.Envelope { return &v.Envelope }, nil)
}

// DeleteApproval deletes an Approval record with If-Match CAS.
func (s *Service) DeleteApproval(ctx context.Context, id string, opts MutateOptions) error {
	return deleteEntity(ctx, s, domain.KindApproval, id, opts, nil)
}

func approvalConsumptionToken(opts MutateOptions, operation string, action domain.ApprovalAction, resourceID string) string {
	precondition := "none"
	switch {
	case opts.Precondition.IfMatch != nil:
		precondition = "ifmatch:" + *opts.Precondition.IfMatch
	case opts.Precondition.IfNoneMatch != nil:
		precondition = "ifnonematch:" + *opts.Precondition.IfNoneMatch
	}
	key := opts.IdempotencyKey + "|" + precondition
	return deterministicEventID("approval-consumption-v1", idempotencyTenant(opts), operation, string(action), resourceID, key)
}

// requireApproval spends an approved Approval at most once. Consumption is
// atomic CAS before the guarded mutation crosses its own side-effect boundary;
// the deterministic token lets exactly the same mutation retry and finish after
// a crash, while any different mutation must obtain a fresh approval.
func (s *Service) requireApproval(ctx context.Context, action domain.ApprovalAction, resourceID string, opts MutateOptions, operation string) error {
	if !s.cfg.ApprovalPolicy.Requires(action) {
		return nil
	}
	token := approvalConsumptionToken(opts, operation, action, resourceID)
	for attempt := 0; attempt < 2; attempt++ {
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
				if opts.DryRun {
					return nil
				}
				if err := s.consumeApproval(ctx, *active, token); err != nil {
					if ce, ok := AsControlError(err); ok && ce.Code == ErrCodePreconditionFailed && attempt == 0 {
						continue
					}
					return err
				}
				return nil
			case domain.ApprovalPending:
				return &ApprovalRequiredError{Approval: *active}
			}
		}
		pending, err := s.newPendingApproval(action, resourceID)
		if err != nil {
			return err
		}
		if err := s.createPendingApproval(ctx, pending, opts.DryRun); err != nil {
			return err
		}
		return &ApprovalRequiredError{Approval: pending}
	}
	return conflict(ErrCodeStateConflict, "approval consumption raced with another mutation", nil)
}

func (s *Service) consumeApproval(ctx context.Context, approval domain.Approval, token string) error {
	current, storeRev, err := getEntity[domain.Approval](ctx, s, domain.KindApproval, approval.ID)
	if err != nil {
		return err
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
	current.Consumption = &domain.ApprovalConsumption{Token: token, ConsumedAt: s.nowUTC()}
	current.UpdatedAt = s.nowUTC()
	raw, err := json.Marshal(current)
	if err != nil {
		return err
	}
	if err := s.validateRawAndDomain(ctx, domain.KindApproval, raw, current.Validate); err != nil {
		return err
	}
	newRev, err := s.deps.Entities.Save(ctx, domain.KindApproval, raw, storeRev)
	if err != nil {
		return translateError(err)
	}
	return s.emitEventWithID(ctx, deterministicEventID("approval-consumed-v1", current.ID, token), "approval.updated", current.ID, nil, nil, map[string]any{
		"id":       current.ID,
		"revision": newRev,
	})
}

func (s *Service) findApprovalForConsumption(ctx context.Context, action domain.ApprovalAction, resourceID, token string) (*domain.Approval, *domain.Approval, error) {
	cursor := ""
	var pending *domain.Approval
	for {
		page, err := listEntities[domain.Approval](ctx, s, domain.KindApproval, cursor, s.cfg.MaxPageLimit)
		if err != nil {
			return nil, nil, err
		}
		for _, a := range page.Items {
			if a.Action != action || a.ResourceID != resourceID {
				continue
			}
			if a.Consumption != nil {
				if a.Status == domain.ApprovalApproved && a.Consumption.Token == token {
					consumed := a
					return nil, &consumed, nil
				}
				continue
			}
			switch a.Status {
			case domain.ApprovalApproved:
				active := a
				return &active, nil, nil
			case domain.ApprovalPending:
				if pending == nil {
					candidate := a
					pending = &candidate
				}
			}
		}
		if page.NextCursor == "" {
			return pending, nil, nil
		}
		cursor = page.NextCursor
	}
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
