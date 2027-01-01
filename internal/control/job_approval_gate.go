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

const approvalGateSystemCancelReviewer = "system:job-cancelled"

func approvalGateApprovalID(jobID string) string {
	return deterministicEntityID(domain.KindApproval, "job-approval-gate-v1", jobID)
}

func approvalGateConsumptionToken(approvalID, jobID, idemKey string) string {
	return deterministicEventID("approval-gate-consumption-v1", approvalID, jobID, idemKey)
}

func applyApprovalGateConsumption(a *domain.Approval, approvalID string, action domain.ApprovalAction, resourceID string, approved bool, idemKey string, now time.Time) {
	if action != domain.ApprovalJobGate || !approved {
		return
	}
	a.Consumption = &domain.ApprovalConsumption{
		Token:      approvalGateConsumptionToken(approvalID, resourceID, idemKey),
		ConsumedAt: now,
	}
}

func validateJobKindImmutable(prev, next domain.Job) error {
	if prev.Kind != next.Kind {
		return unprocessable(ErrCodeUnprocessable, "job kind is immutable", nil)
	}
	return nil
}

// activateApprovalGate creates the deterministic pending Approval record before
// transitioning a ready approval_gate Job from queued to awaiting_approval, and
// emits job.awaiting_approval without dispatching to any runner pool.
func (s *approvalGateService) activateApprovalGate(ctx context.Context, job domain.Job) (bool, error) {
	if !job.IsApprovalGate() {
		return false, nil
	}
	if job.State != domain.JobQueued && job.State != domain.JobAwaitingApproval {
		return false, nil
	}
	approvalID, err := s.svc.ensureApprovalGatePendingApproval(ctx, job.ID)
	if err != nil {
		return false, err
	}
	current, transitioned, err := s.svc.transitionApprovalGateToAwaiting(ctx, job, approvalID)
	if err != nil {
		return false, err
	}
	if current.State != domain.JobAwaitingApproval {
		if invalidateErr := s.svc.invalidateApprovalGatePendingApproval(ctx, current.ID); invalidateErr != nil {
			return false, invalidateErr
		}
		return false, nil
	}
	evID := deterministicEventID("job-awaiting-approval-v1", current.ID)
	if err := s.svc.emitEventWithID(ctx, evID, "job.awaiting_approval", current.ID, nil, nil, map[string]any{
		"job_id":      current.ID,
		"approval_id": approvalID,
		"tenant_id":   current.TenantID,
	}); err != nil {
		return transitioned, err
	}
	return transitioned, nil
}

func (s *approvalGateService) transitionApprovalGateToAwaiting(ctx context.Context, job domain.Job, approvalID string) (domain.Job, bool, error) {
	if job.State != domain.JobQueued {
		return job, false, nil
	}
	next := job
	if err := next.Apply(domain.JobAwaitApproval); err != nil {
		return domain.Job{}, false, translateError(err)
	}
	next.ApprovalID = &approvalID
	ifMatch := domain.ETag(job.Revision)
	updated, _, err := s.svc.PutJob(ctx, job.ID, MutateOptions{
		IdempotencyKey: "approval-gate-open:" + job.ID,
		TenantID:       job.TenantID,
		Precondition:   Precondition{IfMatch: &ifMatch},
	}, next)
	if err == nil {
		return updated, true, nil
	}
	if controlErrorCode(err) != ErrCodePreconditionFailed {
		return domain.Job{}, false, err
	}
	reloaded, _, reloadErr := s.svc.GetJob(ctx, job.ID)
	if reloadErr != nil {
		return domain.Job{}, false, reloadErr
	}
	return reloaded, false, nil
}

func (s *approvalGateService) ensureApprovalGatePendingApproval(ctx context.Context, jobID string) (string, error) {
	approvalID := approvalGateApprovalID(jobID)
	now := s.svc.nowUTC()
	pending := domain.Approval{
		ID:            approvalID,
		SchemaVersion: domain.SchemaV1,
		Revision:      1,
		CreatedAt:     now,
		UpdatedAt:     now,
		Action:        domain.ApprovalJobGate,
		ResourceID:    jobID,
		Status:        domain.ApprovalPending,
	}
	raw, err := json.Marshal(pending)
	if err != nil {
		return "", err
	}
	if err := s.svc.validateRawAndDomain(ctx, domain.KindApproval, raw, pending.Validate); err != nil {
		return "", err
	}
	err = s.svc.deps.Entities.Create(ctx, domain.KindApproval, raw)
	if err != nil && !errors.Is(err, redisstore.ErrAlreadyExists) {
		return "", translateError(err)
	}
	status := pending.Status
	if errors.Is(err, redisstore.ErrAlreadyExists) {
		existing, _, loadErr := getEntity[domain.Approval](ctx, s.svc, domain.KindApproval, approvalID)
		if loadErr != nil {
			return "", loadErr
		}
		status = existing.Status
	}
	if err := s.svc.syncApprovalStatusIndex(ctx, approvalID, status); err != nil {
		return "", err
	}
	if err := s.svc.emitEventWithID(ctx, deterministicEventID("approval-requested-v1", approvalID), "approval.requested", approvalID, nil, nil, map[string]any{
		"approval_id": approvalID,
		"action":      string(pending.Action),
		"resource_id": pending.ResourceID,
	}); err != nil {
		return "", err
	}
	return approvalID, nil
}

func (s *approvalGateService) validateApprovalGateDecision(ctx context.Context, approval domain.Approval) error {
	if approval.Action != domain.ApprovalJobGate {
		return nil
	}
	gate, _, err := getEntity[domain.Job](ctx, s.svc, domain.KindJob, approval.ResourceID)
	if err != nil {
		return err
	}
	if !gate.IsApprovalGate() {
		return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("job %q is not an approval_gate node", gate.ID), nil)
	}
	if gate.State != domain.JobAwaitingApproval {
		return conflict(ErrCodeStateConflict, fmt.Sprintf("approval gate job %q is in state %q and cannot accept a decision", gate.ID, gate.State), nil)
	}
	return nil
}

func approvalGateTargetTransition(status domain.ApprovalStatus) (domain.JobEvent, domain.JobState, bool) {
	switch status {
	case domain.ApprovalApproved:
		return domain.JobSucceed, domain.JobSucceeded, true
	case domain.ApprovalRejected:
		return domain.JobCancel, domain.JobCancelled, true
	default:
		return "", "", false
	}
}

// reconcileApprovalGateJobDecision advances a job:approval_gate Job from
// awaiting_approval to succeeded or cancelled after its Approval decision has
// committed. PutJob atomically marks {tenant:ctl-job}:idx:deps_dirty so
// ReconcileJobDependencies wakes or cancels downstream dependents.
func (s *approvalGateService) reconcileApprovalGateJobDecision(ctx context.Context, approval domain.Approval) error {
	if approval.Action != domain.ApprovalJobGate {
		return nil
	}
	ev, targetState, ok := approvalGateTargetTransition(approval.Status)
	if !ok {
		return nil
	}
	const maxCASAttempts = 3
	for range maxCASAttempts {
		gate, _, err := getEntity[domain.Job](ctx, s.svc, domain.KindJob, approval.ResourceID)
		if err != nil {
			if ce, ok := AsControlError(err); ok && ce.Code == ErrCodeNotFound {
				return nil
			}
			return err
		}
		if !gate.IsApprovalGate() || gate.State == targetState || gate.State != domain.JobAwaitingApproval {
			return nil
		}
		next := gate
		if err := next.Apply(ev); err != nil {
			return translateError(err)
		}
		ifMatch := domain.ETag(gate.Revision)
		_, _, err = s.svc.PutJob(ctx, gate.ID, MutateOptions{
			IdempotencyKey: fmt.Sprintf("approval-gate-decision:%s:%s", approval.ID, targetState),
			TenantID:       gate.TenantID,
			Precondition:   Precondition{IfMatch: &ifMatch},
		}, next)
		if err == nil {
			return nil
		}
		if controlErrorCode(err) != ErrCodePreconditionFailed {
			return err
		}
	}
	return nil
}

// invalidateApprovalGatePendingApproval rejects any pending Approval record
// bound to a directly cancelled approval_gate Job so a stale approval cannot
// later transition the cancelled gate to succeeded.
func (s *approvalGateService) invalidateApprovalGatePendingApproval(ctx context.Context, jobID string) error {
	approvalID := approvalGateApprovalID(jobID)
	const maxCASAttempts = 3
	for range maxCASAttempts {
		prevRaw, curRev, lifecycle, err := s.svc.deps.Entities.LoadWithLifecycle(ctx, domain.KindApproval, approvalID)
		if err != nil {
			if errors.Is(err, redisstore.ErrNotFound) {
				return nil
			}
			return translateError(err)
		}
		var cur domain.Approval
		if err := json.Unmarshal(prevRaw, &cur); err != nil {
			return fmt.Errorf("control: decode %s %q: %w", domain.KindApproval, approvalID, err)
		}
		if cur.Action != domain.ApprovalJobGate || cur.ResourceID != jobID || cur.Status != domain.ApprovalPending {
			return nil
		}
		prev := cur
		if err := cur.Apply(domain.DecisionReject); err != nil {
			return translateError(err)
		}
		reviewer := approvalGateSystemCancelReviewer
		cur.Reviewer = &reviewer
		cur.Revision = curRev + 1
		cur.UpdatedAt = s.svc.nowUTC()
		raw, err := json.Marshal(cur)
		if err != nil {
			return err
		}
		if err := s.svc.validateRawAndDomain(ctx, domain.KindApproval, raw, cur.Validate); err != nil {
			return err
		}
		mutationID := deterministicEventID("approval-gate-cancel-invalidate-v1", jobID, approvalID)
		_, _, err = executePutMutation(ctx, s.svc, domain.KindApproval, approvalID, curRev, curRev, prevRaw, raw, mutationID, lifecycle, prev, cur, func(ctx context.Context, _, next domain.Approval) error {
			return s.svc.syncApprovalStatusIndex(ctx, next.ID, next.Status)
		})
		if err == nil {
			return nil
		}
		if controlErrorCode(err) != ErrCodePreconditionFailed {
			return err
		}
	}
	return nil
}
