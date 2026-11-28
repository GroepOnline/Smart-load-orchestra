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
	return putEntity(ctx, s, domain.KindApproval, id, opts, a, func(v *domain.Approval) *domain.Envelope { return &v.Envelope }, nil)
}

// DeleteApproval deletes an Approval record with If-Match CAS.
func (s *Service) DeleteApproval(ctx context.Context, id string, opts MutateOptions) error {
	return deleteEntity(ctx, s, domain.KindApproval, id, opts, nil)
}

func (s *Service) requireApproval(ctx context.Context, action domain.ApprovalAction, resourceID string, dryRun bool) error {
	if !s.cfg.ApprovalPolicy.Requires(action) {
		return nil
	}
	existing, found, err := s.findApproval(ctx, action, resourceID)
	if err != nil {
		return err
	}
	if found {
		switch existing.Status {
		case domain.ApprovalApproved:
			return nil
		case domain.ApprovalPending:
			return &ApprovalRequiredError{Approval: existing}
		}
	}
	pending, err := s.newPendingApproval(action, resourceID)
	if err != nil {
		return err
	}
	if err := s.createPendingApproval(ctx, pending, dryRun); err != nil {
		return err
	}
	return &ApprovalRequiredError{Approval: pending}
}

func (s *Service) findApproval(ctx context.Context, action domain.ApprovalAction, resourceID string) (domain.Approval, bool, error) {
	cursor := ""
	for {
		page, err := listEntities[domain.Approval](ctx, s, domain.KindApproval, cursor, s.cfg.MaxPageLimit)
		if err != nil {
			return domain.Approval{}, false, err
		}
		for _, a := range page.Items {
			if a.Action == action && a.ResourceID == resourceID {
				return a, true, nil
			}
		}
		if page.NextCursor == "" {
			return domain.Approval{}, false, nil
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
			if err := s.requireApproval(ctx, domain.ApprovalDLQReplay, jobID, opts.DryRun); err != nil {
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
