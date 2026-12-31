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
func (s *approvalService) ApproveApproval(ctx context.Context, id string, opts MutateOptions) (domain.Approval, int64, error) {
	return s.svc.decideApproval(ctx, id, opts, domain.DecisionApprove)
}

// RejectApproval transitions a pending approval gate to rejected.
func (s *approvalService) RejectApproval(ctx context.Context, id string, opts MutateOptions) (domain.Approval, int64, error) {
	return s.svc.decideApproval(ctx, id, opts, domain.DecisionReject)
}

func (s *approvalService) requireApprovalReviewer(opts MutateOptions) error {
	if opts.Reviewer == "" {
		return forbidden("approval decisions require an authenticated reviewer")
	}
	if !s.svc.cfg.ApprovalPolicy.AllowsReviewer(opts.Scopes) {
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

func (s *approvalService) decideApproval(ctx context.Context, id string, opts MutateOptions, event domain.DecisionEvent) (domain.Approval, int64, error) {
	var zero domain.Approval
	if err := domain.ValidateEntityID(domain.KindApproval, id); err != nil {
		return zero, 0, badRequest(err.Error(), err)
	}
	pre, err := parsePrecondition(opts.Precondition, false)
	if err != nil {
		return zero, 0, err
	}
	if err := s.svc.requireApprovalReviewer(opts); err != nil {
		return zero, 0, err
	}
	reqPayload := map[string]any{
		"id":       id,
		"event":    string(event),
		"if_match": *opts.Precondition.IfMatch,
	}
	expectedStatus := approvalDecisionTarget(event)
	sagaToken := id + "#rev:" + strconv.FormatInt(pre.revision, 10)
	res, err := runIdempotent(ctx, s.svc, opts, "approval:"+string(event), id, reqPayload, sagaToken, "",
		func(ctx context.Context, assignedID string, recovering bool) (idemOutcome[domain.Approval], error) {
			return s.svc.executeApprovalDecision(ctx, opts, id, assignedID, event, expectedStatus, pre.revision, recovering)
		})
	if err != nil {
		return zero, 0, err
	}
	return res.Value, res.Revision, nil
}

func (s *approvalService) executeApprovalDecision(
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
		if recovered, ok, err := s.svc.recoverApprovalDecision(ctx, opts, id, sagaToken, event, expectedStatus); err != nil || ok {
			return recovered, err
		}
	}
	prevRaw, curRev, lifecycle, err := s.svc.deps.Entities.LoadWithLifecycle(ctx, domain.KindApproval, id)
	if err != nil {
		return out, beforeSideEffects(translateError(err))
	}
	var cur domain.Approval
	if err := json.Unmarshal(prevRaw, &cur); err != nil {
		return out, beforeSideEffects(fmt.Errorf("control: decode %s %q: %w", domain.KindApproval, id, err))
	}
	if curRev != requiredRev {
		return out, beforeSideEffects(preconditionFailed(fmt.Sprintf("approval revision is rev-%d, not the required rev-%d", curRev, requiredRev), nil))
	}
	if cur.Consumption != nil {
		return out, beforeSideEffects(conflict(ErrCodeStateConflict, "approval has already been consumed", nil))
	}
	if err := s.svc.validateApprovalGateDecision(ctx, cur); err != nil {
		return out, beforeSideEffects(err)
	}
	if err := cur.Apply(event); err != nil {
		return out, beforeSideEffects(translateError(err))
	}
	now := s.svc.nowUTC()
	reviewer := opts.Reviewer
	cur.Reviewer = &reviewer
	if cur.Action == domain.ApprovalJobGate && event == domain.DecisionApprove {
		cur.Consumption = &domain.ApprovalConsumption{
			Token:      approvalGateConsumptionToken(cur.ID, cur.ResourceID, opts.IdempotencyKey),
			ConsumedAt: now,
		}
	}
	cur.Revision = curRev + 1
	cur.UpdatedAt = now
	raw, err := json.Marshal(cur)
	if err != nil {
		return out, beforeSideEffects(err)
	}
	if err := s.svc.validateRawAndDomain(ctx, domain.KindApproval, raw, cur.Validate); err != nil {
		return out, beforeSideEffects(err)
	}
	if !opts.DryRun {
		if err := s.svc.commitApprovalDecision(ctx, opts, event, id, curRev, lifecycle, prevRaw, raw, cur); err != nil {
			return out, err
		}
	}
	return idemOutcome[domain.Approval]{Value: cur, Revision: cur.Revision, Status: 200}, nil
}

func (s *approvalService) commitApprovalDecision(
	ctx context.Context,
	opts MutateOptions,
	event domain.DecisionEvent,
	id string,
	curRev int64,
	lifecycle string,
	prevRaw, raw json.RawMessage,
	cur domain.Approval,
) error {
	store, err := mutationJournalStore(s.svc)
	if err != nil {
		return beforeSideEffects(err)
	}
	ev := s.svc.approvalDecisionEvent(opts, event, cur)
	journal, err := buildEntityMutationJournal(ev.ID, "put", domain.KindApproval, id, curRev, cur.Revision, prevRaw, raw, lifecycle, ev)
	if err != nil {
		return beforeSideEffects(err)
	}
	if _, err := store.SaveWithJournal(ctx, domain.KindApproval, raw, curRev, ev.ID, journal, s.svc.cfg.MutationJournalTTL, lifecycle); err != nil {
		return translateError(err)
	}
	return s.svc.finalizeApprovalDecision(ctx, store, ev, cur)
}

func (s *approvalService) finalizeApprovalDecision(
	ctx context.Context,
	store mutationJournalEntityStore,
	ev domain.Event,
	approval domain.Approval,
) error {
	syncErr := s.svc.syncApprovalStatusIndex(ctx, approval.ID, approval.Status)
	gateErr := s.svc.reconcileApprovalGateJobDecision(ctx, approval)
	if err := s.svc.appendEvent(ctx, ev); err != nil {
		return err
	}
	if syncErr != nil || gateErr != nil {
		// The approval decision is already committed and durably journaled.
		// Leave the mutation journal pending so ReplayEntityMutationJournal
		// reconciles secondary indexes and gate job state once storage recovers.
		return nil //nolint:nilerr // journal remains pending for replay reconciliation
	}
	pending, err := store.EntityJournalPending(ctx, domain.KindApproval, ev.ID)
	if err != nil {
		return translateError(err)
	}
	if !pending {
		return nil
	}
	return translateError(store.CompleteEntityJournal(ctx, domain.KindApproval, ev.ID))
}

func (s *approvalService) recoverApprovalDecision(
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
		return out, false, nil //nolint:nilerr // unparseable replay token treated as not-found
	}
	cur, curRev, err := getEntity[domain.Approval](ctx, s.svc, domain.KindApproval, id)
	if err != nil {
		return out, false, err
	}
	if curRev != preRev+1 || cur.Status != expectedStatus || cur.Reviewer == nil || *cur.Reviewer != opts.Reviewer {
		return out, false, nil
	}
	if !opts.DryRun {
		store, err := mutationJournalStore(s.svc)
		if err != nil {
			return out, false, err
		}
		ev := s.svc.approvalDecisionEvent(opts, event, cur)
		if err := s.svc.finalizeApprovalDecision(ctx, store, ev, cur); err != nil {
			return out, false, err
		}
	}
	return idemOutcome[domain.Approval]{Value: cur, Revision: curRev, Status: 200}, true, nil
}

func (s *approvalService) approvalDecisionEvent(opts MutateOptions, event domain.DecisionEvent, approval domain.Approval) domain.Event {
	data := map[string]any{
		"approval_id": approval.ID,
		"action":      string(approval.Action),
		"resource_id": approval.ResourceID,
		"status":      string(approval.Status),
		"reviewer":    opts.Reviewer,
		"revision":    approval.Revision,
	}
	if opts.Actor != nil {
		data["act"] = opts.Actor
	}
	return s.svc.newEventWithID(sagaEventID(opts, "approval:"+string(event), approval.ID), "approval."+string(event), approval.ID, nil, nil, data)
}
