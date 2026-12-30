package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// ReconcileBudgetActions replays a bounded page of durable lifecycle,
// accounting and cancellation-propagation obligations. The original pool
// transaction selects release or settlement; neither an expired budget deadline
// nor a changed Job may change that decision. Cancellation obligations are
// independent because responsive-runner cancellation can remain open after the
// lifecycle state and budget reservation that revealed it were reconciled.
func (s *reconciliationService) ReconcileBudgetActions(ctx context.Context, retryInterval time.Duration) (int, error) {
	if retryInterval < time.Millisecond {
		return 0, fmt.Errorf("nodeapi: budget action retry interval must be positive")
	}
	s.budgetAction.mu.Lock()
	defer s.budgetAction.mu.Unlock()
	items, next, err := s.svc.deps.Entities.Scan(ctx, domain.KindPool, s.budgetAction.cursor, s.svc.cfg.SettlementScanPageSize)
	if err != nil {
		return 0, fmt.Errorf("nodeapi: scan pools for budget actions: %w", err)
	}
	// Failed actions stay durable. Advance after a successful scan so a
	// malformed record or unavailable pool cannot starve later pages.
	s.budgetAction.cursor = next
	processed := 0
	var passErr error
	for _, raw := range items {
		var pool domain.Pool
		if err := json.Unmarshal(raw, &pool); err != nil {
			passErr = errors.Join(passErr, fmt.Errorf("nodeapi: decode pool for budget actions: %w", err))
			continue
		}
		cancelIDs, err := s.svc.deps.Store.PendingCancellationActions(ctx, pool.ID, s.svc.cfg.ReaperBatchSize)
		if err != nil {
			passErr = errors.Join(passErr, fmt.Errorf("nodeapi: read cancellation actions for pool %q: %w", pool.ID, err))
			continue
		}
		for _, id := range cancelIDs {
			err := s.svc.applyCancellationAction(ctx, pool.ID, id, retryInterval)
			if err == nil {
				processed++
				continue
			}
			retryAt := s.svc.deps.Clock.Now().Add(retryInterval).UnixMilli()
			deferErr := s.svc.deps.Store.DeferCancellationAction(ctx, pool.ID, id, retryAt, s.svc.cfg.WritePin)
			passErr = errors.Join(passErr, fmt.Errorf("nodeapi: reconcile cancellation action for %q: %w", id, err), deferErr)
		}
		ids, err := s.svc.deps.Store.PendingBudgetActions(ctx, pool.ID, s.svc.cfg.ReaperBatchSize)
		if err != nil {
			passErr = errors.Join(passErr, fmt.Errorf("nodeapi: read budget actions for pool %q: %w", pool.ID, err))
			continue
		}
		for _, id := range ids {
			err := s.svc.applyBudgetAction(ctx, pool.ID, id)
			if err == nil {
				processed++
				continue
			}
			retryAt := s.svc.deps.Clock.Now().Add(retryInterval).UnixMilli()
			deferErr := s.svc.deps.Store.DeferBudgetAction(ctx, pool.ID, id, retryAt, s.svc.cfg.WritePin)
			passErr = errors.Join(passErr, fmt.Errorf("nodeapi: reconcile budget action for %q: %w", id, err), deferErr)
		}
	}
	return processed, passErr
}

func (s *reconciliationService) reconcileAttemptProjection(ctx context.Context, att Attempt) error {
	if terminalAttemptState(att.State) {
		return s.svc.reconcileTerminalAttempt(ctx, att)
	}
	return s.svc.reconcileLifecycleAttempt(ctx, att)
}

func (s *reconciliationService) cancellationJobIsCancelled(ctx context.Context, jobID string) (bool, error) {
	raw, _, err := s.svc.deps.Entities.Load(ctx, domain.KindJob, jobID)
	if errors.Is(err, redisstore.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("nodeapi: load canonical job %q for cancellation obligation: %w", jobID, err)
	}
	var job domain.Job
	if err := json.Unmarshal(raw, &job); err != nil {
		return false, fmt.Errorf("nodeapi: decode canonical job %q for cancellation obligation: %w", jobID, err)
	}
	return job.State == domain.JobCancelled, nil
}

func (s *reconciliationService) deferCancellationAction(ctx context.Context, poolID, attemptID string, leaseExpiresAtMs int64, retryInterval time.Duration) error {
	deferAt := leaseExpiresAtMs
	nowMs := s.svc.deps.Clock.Now().UnixMilli()
	if deferAt <= nowMs {
		deferAt = nowMs + retryInterval.Milliseconds()
	}
	return s.svc.deps.Store.DeferCancellationAction(ctx, poolID, attemptID, deferAt, s.svc.cfg.WritePin)
}

func (s *reconciliationService) ackTerminalCancellationState(ctx context.Context, poolID, attemptID, state string) error {
	if terminalPoolAttemptState(state) {
		return s.svc.deps.Store.AckCancellationAction(ctx, poolID, attemptID, s.svc.cfg.WritePin)
	}
	return fmt.Errorf("nodeapi: cancellation for attempt %q observed non-terminal state %q", attemptID, state)
}

func (s *reconciliationService) ackTerminalCancellationAttempt(ctx context.Context, poolID string, att Attempt) error {
	if terminalAttemptState(att.State) {
		return s.svc.deps.Store.AckCancellationAction(ctx, poolID, att.ID, s.svc.cfg.WritePin)
	}
	return fmt.Errorf("nodeapi: cancellation for attempt %q observed non-terminal state %q", att.ID, att.State)
}

func validateOfferedCancellationState(attemptID, state string) (bool, error) {
	if terminalPoolAttemptState(state) {
		return true, nil
	}
	if state != string(domain.AttemptClaimed) && state != string(domain.AttemptRunning) && state != string(domain.AttemptReconciling) {
		return true, fmt.Errorf("nodeapi: cancellation for attempt %q observed unsupported state %q", attemptID, state)
	}
	return false, nil
}

func (s *reconciliationService) activateAndDeferCancellation(ctx context.Context, poolID string, att Attempt, jobID string, retryInterval time.Duration) error {
	state, err := s.svc.deps.Store.ActivateAttemptCancellation(ctx, poolID, att.ID, jobID, s.svc.cfg.WritePin)
	if err != nil {
		return err
	}
	if terminalPoolAttemptState(state) {
		return s.svc.ackTerminalCancellationState(ctx, poolID, att.ID, state)
	}
	return s.svc.deferCancellationAction(ctx, poolID, att.ID, att.LeaseExpiresAtMs, retryInterval)
}

func (s *reconciliationService) applyCancellationAction(ctx context.Context, poolID, attemptID string, retryInterval time.Duration) error {
	att, err := s.svc.readAttempt(ctx, poolID, attemptID)
	if errors.Is(err, ErrNotFound) {
		// No stateful attempt exists in the pool slot (either absent or a legacy
		// stateless placeholder hash). Atomically delete any stateless placeholder
		// and acknowledge cancel_actions; if a concurrent offer just landed, defer
		// so the next pass reconciles the real attempt.
		cleaned, cleanErr := s.svc.deps.Store.CleanupCancellationPlaceholder(ctx, poolID, attemptID, s.svc.cfg.WritePin)
		if cleanErr != nil {
			return cleanErr
		}
		if !cleaned {
			return s.svc.deferCancellationAction(ctx, poolID, attemptID, 0, retryInterval)
		}
		return nil
	}
	if err != nil {
		return err
	}
	cancelled, err := s.svc.cancellationJobIsCancelled(ctx, att.JobID)
	if err != nil {
		return err
	}
	if !cancelled {
		preempted, pErr := s.svc.attemptHasActivePreemption(ctx, poolID, attemptID)
		if pErr != nil {
			return pErr
		}
		if !preempted {
			return s.svc.deps.Store.AckCancellationAction(ctx, poolID, attemptID, s.svc.cfg.WritePin)
		}
	}
	if terminalAttemptState(att.State) {
		return s.svc.ackTerminalCancellationAttempt(ctx, poolID, att)
	}
	if att.State == domain.AttemptOffered {
		state, err := s.svc.deps.Store.CancelOfferedAttempt(ctx, poolID, att.SystemID, attemptID, att.JobID, s.svc.cfg.WritePin)
		if err != nil {
			return err
		}
		done, err := validateOfferedCancellationState(attemptID, state)
		if err != nil {
			return err
		}
		if done {
			return s.svc.ackTerminalCancellationState(ctx, poolID, attemptID, state)
		}
	}
	return s.svc.activateAndDeferCancellation(ctx, poolID, att, att.JobID, retryInterval)
}

func (s *reconciliationService) applyBudgetAction(ctx context.Context, poolID, attemptID string) error {
	att, err := s.svc.readAttempt(ctx, poolID, attemptID)
	if err != nil {
		return err
	}
	if err := s.svc.reconcileAttemptProjection(ctx, att); err != nil {
		return err
	}
	if att.budgetAction == "" && !terminalAttemptState(att.State) {
		// A lifecycle acknowledgement is valid only for the exact runtime state
		// read by this pass. If claim/start/completion/lease-loss won the race,
		// the compare-and-ack leaves its newer obligation queued for a fresh read.
		_, err := s.svc.deps.Store.AckLifecycleAction(ctx, poolID, attemptID, string(att.State), s.svc.cfg.WritePin)
		return err
	}
	if att.budgetID != nil && *att.budgetID == "" {
		return s.svc.deps.Store.AckBudgetAction(ctx, poolID, attemptID, s.svc.cfg.WritePin)
	}
	if att.budgetID == nil {
		if terminalAttemptState(att.State) {
			// Pre-budget-tracking attempts have no reservation to
			// settle or release; reconciliation above is the
			// whole obligation, so the queued action can be acked.
			return s.svc.deps.Store.AckBudgetAction(ctx, poolID, attemptID, s.svc.cfg.WritePin)
		}
		return fmt.Errorf("nodeapi: missing budget ownership for queued action")
	}
	switch att.budgetAction {
	case "settle":
		if err := s.svc.settleAttemptBudget(ctx, att); err != nil {
			return err
		}
	case "release":
		if err := s.svc.releaseAttemptBudget(ctx, att); err != nil {
			return err
		}
	default:
		return fmt.Errorf("nodeapi: missing or unexpected queued budget action")
	}
	return s.svc.deps.Store.AckBudgetAction(ctx, poolID, attemptID, s.svc.cfg.WritePin)
}
