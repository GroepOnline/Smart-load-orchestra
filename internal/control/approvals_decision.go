package control

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// ApproveApproval transitions a pending approval gate to approved.
func (s *Service) ApproveApproval(ctx context.Context, id string, opts MutateOptions) (domain.Approval, int64, error) {
	return s.decideApproval(ctx, id, opts, domain.DecisionApprove)
}

// RejectApproval transitions a pending approval gate to rejected.
func (s *Service) RejectApproval(ctx context.Context, id string, opts MutateOptions) (domain.Approval, int64, error) {
	return s.decideApproval(ctx, id, opts, domain.DecisionReject)
}

func (s *Service) requireApprovalReviewer(opts MutateOptions) error {
	if opts.Reviewer == "" {
		return forbidden("approval decisions require an authenticated reviewer")
	}
	if !s.cfg.ApprovalPolicy.AllowsReviewer(opts.Scopes) {
		return forbidden("principal lacks an approval-reviewer scope")
	}
	return nil
}

func approvalDecisionTarget(event domain.DecisionEvent) domain.ApprovalStatus {
	switch event {
	case domain.DecisionApprove:
		return domain.ApprovalApproved
	case domain.DecisionReject:
		return domain.ApprovalRejected
	default:
		return ""
	}
}

func (s *Service) decideApproval(ctx context.Context, id string, opts MutateOptions, event domain.DecisionEvent) (domain.Approval, int64, error) {
	var zero domain.Approval
	if err := domain.ValidateEntityID(domain.KindApproval, id); err != nil {
		return zero, 0, badRequest(err.Error(), err)
	}
	pre, err := parsePrecondition(opts.Precondition, false)
	if err != nil {
		return zero, 0, err
	}
	if err := s.requireApprovalReviewer(opts); err != nil {
		return zero, 0, err
	}
	reqPayload := map[string]any{
		"id":       id,
		"event":    string(event),
		"if_match": *opts.Precondition.IfMatch,
	}
	expectedStatus := approvalDecisionTarget(event)
	sagaToken := id + "#rev:" + strconv.FormatInt(pre.revision, 10)
	res, err := runIdempotent(ctx, s, opts, "approval:"+string(event), id, reqPayload, sagaToken, "",
		func(ctx context.Context, assignedID string, recovering bool) (idemOutcome[domain.Approval], error) {
			return s.executeApprovalDecision(ctx, opts, id, assignedID, event, expectedStatus, pre.revision, recovering)
		})
	if err != nil {
		return zero, 0, err
	}
	return res.Value, res.Revision, nil
}

func (s *Service) executeApprovalDecision(
	ctx context.Context,
	opts MutateOptions,
	id, sagaToken string,
	event domain.DecisionEvent,
	expectedStatus domain.ApprovalStatus,
	requiredRev int64,
	recovering bool,
) (idemOutcome[domain.Approval], error) {
	var out idemOutcome[domain.Approval]
	if recovering {
		if recovered, ok, err := s.recoverApprovalDecision(ctx, opts, id, sagaToken, event, expectedStatus); err != nil || ok {
			return recovered, err
		}
	}
	cur, curRev, err := getEntity[domain.Approval](ctx, s, domain.KindApproval, id)
	if err != nil {
		return out, beforeSideEffects(err)
	}
	if curRev != requiredRev {
		return out, beforeSideEffects(preconditionFailed(fmt.Sprintf("approval revision is rev-%d, not the required rev-%d", curRev, requiredRev), nil))
	}
	if cur.Consumption != nil {
		return out, beforeSideEffects(conflict(ErrCodeStateConflict, "approval has already been consumed", nil))
	}
	if err := cur.Apply(event); err != nil {
		return out, beforeSideEffects(translateError(err))
	}
	reviewer := opts.Reviewer
	cur.Reviewer = &reviewer
	cur.Revision = curRev + 1
	cur.UpdatedAt = s.nowUTC()
	raw, err := json.Marshal(cur)
	if err != nil {
		return out, beforeSideEffects(err)
	}
	if err := s.validateRawAndDomain(ctx, domain.KindApproval, raw, cur.Validate); err != nil {
		return out, beforeSideEffects(err)
	}
	if !opts.DryRun {
		if _, err := s.deps.Entities.Save(ctx, domain.KindApproval, raw, curRev); err != nil {
			return out, translateError(err)
		}
		if err := s.syncApprovalStatusIndex(ctx, id, cur.Status); err != nil {
			return out, err
		}
		if err := s.emitApprovalDecisionEvent(ctx, opts, event, cur); err != nil {
			return out, err
		}
	}
	return idemOutcome[domain.Approval]{Value: cur, Revision: cur.Revision, Status: 200}, nil
}

func (s *Service) recoverApprovalDecision(
	ctx context.Context,
	opts MutateOptions,
	id, sagaToken string,
	event domain.DecisionEvent,
	expectedStatus domain.ApprovalStatus,
) (idemOutcome[domain.Approval], bool, error) {
	var out idemOutcome[domain.Approval]
	parts := strings.Split(sagaToken, "#rev:")
	if len(parts) != 2 || parts[0] != id {
		return out, false, nil
	}
	preRev, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil {
		return out, false, nil
	}
	cur, curRev, err := getEntity[domain.Approval](ctx, s, domain.KindApproval, id)
	if err != nil {
		return out, false, err
	}
	if curRev != preRev+1 || cur.Status != expectedStatus || cur.Reviewer == nil || *cur.Reviewer != opts.Reviewer {
		return out, false, nil
	}
	if !opts.DryRun {
		if err := s.syncApprovalStatusIndex(ctx, id, cur.Status); err != nil {
			return out, false, err
		}
		if err := s.emitApprovalDecisionEvent(ctx, opts, event, cur); err != nil {
			return out, false, err
		}
	}
	return idemOutcome[domain.Approval]{Value: cur, Revision: curRev, Status: 200}, true, nil
}

func (s *Service) emitApprovalDecisionEvent(ctx context.Context, opts MutateOptions, event domain.DecisionEvent, approval domain.Approval) error {
	return s.emitEventWithID(ctx, sagaEventID(opts, "approval:"+string(event), approval.ID), "approval."+string(event), approval.ID, nil, nil, map[string]any{
		"approval_id": approval.ID,
		"action":      string(approval.Action),
		"resource_id": approval.ResourceID,
		"status":      string(approval.Status),
		"reviewer":    opts.Reviewer,
		"revision":    approval.Revision,
	})
}
