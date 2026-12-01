package control

import (
	"context"
	"encoding/json"
	"errors"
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

type approvalSpend struct {
	action     domain.ApprovalAction
	resourceID string
	token      string
}

type approvalSpendTracker struct {
	spends []approvalSpend
}

type approvalSpendTrackerKey struct{}

func withApprovalSpendTracker(ctx context.Context) (context.Context, *approvalSpendTracker) {
	tracker := &approvalSpendTracker{}
	return context.WithValue(ctx, approvalSpendTrackerKey{}, tracker), tracker
}

func trackApprovalSpend(ctx context.Context, action domain.ApprovalAction, resourceID, token string) {
	tracker, ok := ctx.Value(approvalSpendTrackerKey{}).(*approvalSpendTracker)
	if !ok || tracker == nil {
		return
	}
	for _, spend := range tracker.spends {
		if spend.action == action && spend.resourceID == resourceID && spend.token == token {
			return
		}
	}
	tracker.spends = append(tracker.spends, approvalSpend{action: action, resourceID: resourceID, token: token})
}

func rollbackSpendsForUncommittedMutation(ctx context.Context, s *Service, tracker *approvalSpendTracker, err error) {
	var notCommitted *mutationNotCommittedError
	if errors.As(err, &notCommitted) {
		rollbackApprovalSpends(ctx, s, tracker)
	}
}

func rollbackApprovalSpends(ctx context.Context, s *Service, tracker *approvalSpendTracker) {
	if tracker == nil {
		return
	}
	for i := len(tracker.spends) - 1; i >= 0; i-- {
		spend := tracker.spends[i]
		// Rollback is compensating best effort: the caller must receive the
		// original mutation rejection even if a concurrent approval write wins.
		_ = s.restoreApprovalConsumption(ctx, spend)
	}
}

func (s *Service) restoreApprovalConsumption(ctx context.Context, spend approvalSpend) error {
	_, consumed, err := s.findApprovalForConsumption(ctx, spend.action, spend.resourceID, spend.token)
	if err != nil || consumed == nil {
		return err
	}
	var lastErr error
	for attempt := 0; attempt < 2; attempt++ {
		prevRaw, storeRev, lifecycle, err := s.deps.Entities.LoadWithLifecycle(ctx, domain.KindApproval, consumed.ID)
		if err != nil {
			return translateError(err)
		}
		var current domain.Approval
		if err := json.Unmarshal(prevRaw, &current); err != nil {
			return unprocessable(ErrCodeUnprocessable, "stored approval is invalid", err)
		}
		if current.Consumption == nil || current.Consumption.Token != spend.token {
			return nil
		}
		prev := current
		current.Consumption = nil
		current.UpdatedAt = s.nowUTC()
		raw, err := json.Marshal(current)
		if err != nil {
			return err
		}
		if err := s.validateRawAndDomain(ctx, domain.KindApproval, raw, current.Validate); err != nil {
			return err
		}
		mutationID := deterministicEventID("approval-unconsume-v1", spend.token)
		_, _, err = executePutMutation(ctx, s, domain.KindApproval, current.ID, storeRev, storeRev, prevRaw, raw, mutationID, lifecycle, prev, current, nil)
		if err == nil {
			return nil
		}
		if ce, ok := AsControlError(err); !ok || ce.Code != ErrCodePreconditionFailed {
			return err
		}
		lastErr = err
	}
	return lastErr
}

// requireApproval spends an approved Approval at most once. Consumption is
// atomic CAS before the guarded mutation crosses its own side-effect boundary;
// the deterministic token lets exactly the same mutation retry and finish after
// a crash, while any different mutation must obtain a fresh approval.
func (s *Service) requireApproval(ctx context.Context, action domain.ApprovalAction, resourceID string, opts MutateOptions, operation string) error {
	return s.requireApprovalMode(ctx, action, resourceID, opts, operation, true)
}

// retryableConsumeError reports a lost consume CAS, so the caller can re-scan
// for the approval another mutation just spent. The bounded caller decides how
// many concurrent spends it tolerates before asking for a fresh approval.
func retryableConsumeError(err error) bool {
	ce, ok := AsControlError(err)
	return ok && ce.Code == ErrCodePreconditionFailed
}

func (s *Service) requireApprovalMode(ctx context.Context, action domain.ApprovalAction, resourceID string, opts MutateOptions, operation string, consume bool) error {
	if !s.cfg.ApprovalPolicy.Requires(action) {
		return nil
	}
	token := approvalConsumptionToken(opts, operation, action, resourceID)
	for attempt := 0; attempt < 3; attempt++ {
		active, consumed, err := s.findApprovalForConsumption(ctx, action, resourceID, token)
		if err != nil {
			return err
		}
		if consumed != nil {
			// A pre-existing spend may belong to an older attempt whose target
			// journal has already been reaped. Only spends minted by this request
			// are safe compensation candidates.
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
				trackApprovalSpend(ctx, action, resourceID, token)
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

func (s *Service) findApprovalForConsumption(ctx context.Context, action domain.ApprovalAction, resourceID, token string) (*domain.Approval, *domain.Approval, error) {
	cursor := ""
	// A replay of an already-spent mutation must find its consumed approval
	// wherever it lives, so the scan runs to the last page before an
	// unconsumed approval is selected for a new spend.
	var active, pending *domain.Approval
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
				if active == nil {
					candidate := a
					active = &candidate
				}
			case domain.ApprovalPending:
				if pending == nil {
					candidate := a
					pending = &candidate
				}
			}
		}
		if page.NextCursor == "" {
			if active != nil {
				return active, nil, nil
			}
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
