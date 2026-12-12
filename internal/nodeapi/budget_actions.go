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
func (s *Service) ReconcileBudgetActions(ctx context.Context, retryInterval time.Duration) (int, error) {
	if retryInterval < time.Millisecond {
		return 0, fmt.Errorf("nodeapi: budget action retry interval must be positive")
	}
	s.budgetActionMu.Lock()
	defer s.budgetActionMu.Unlock()
	items, next, err := s.deps.Entities.Scan(ctx, domain.KindPool, s.budgetActionCursor, s.cfg.SettlementScanPageSize)
	if err != nil {
		return 0, fmt.Errorf("nodeapi: scan pools for budget actions: %w", err)
	}
	// Failed actions stay durable. Advance after a successful scan so a
	// malformed record or unavailable pool cannot starve later pages.
	s.budgetActionCursor = next
	processed := 0
	var passErr error
	for _, raw := range items {
		var pool domain.Pool
		if err := json.Unmarshal(raw, &pool); err != nil {
			passErr = errors.Join(passErr, fmt.Errorf("nodeapi: decode pool for budget actions: %w", err))
			continue
		}
		cancelIDs, err := s.deps.Store.PendingCancellationActions(ctx, pool.ID, s.cfg.ReaperBatchSize)
		if err != nil {
			passErr = errors.Join(passErr, fmt.Errorf("nodeapi: read cancellation actions for pool %q: %w", pool.ID, err))
			continue
		}
		for _, id := range cancelIDs {
			err := s.applyCancellationAction(ctx, pool.ID, id, retryInterval)
			if err == nil {
				processed++
				continue
			}
			retryAt := s.deps.Clock.Now().Add(retryInterval).UnixMilli()
			deferErr := s.deps.Store.DeferCancellationAction(ctx, pool.ID, id, retryAt, s.cfg.WritePin)
			passErr = errors.Join(passErr, fmt.Errorf("nodeapi: reconcile cancellation action for %q: %w", id, err), deferErr)
		}
		ids, err := s.deps.Store.PendingBudgetActions(ctx, pool.ID, s.cfg.ReaperBatchSize)
		if err != nil {
			passErr = errors.Join(passErr, fmt.Errorf("nodeapi: read budget actions for pool %q: %w", pool.ID, err))
			continue
		}
		for _, id := range ids {
			err := s.applyBudgetAction(ctx, pool.ID, id)
			if err == nil {
				processed++
				continue
			}
			retryAt := s.deps.Clock.Now().Add(retryInterval).UnixMilli()
			deferErr := s.deps.Store.DeferBudgetAction(ctx, pool.ID, id, retryAt, s.cfg.WritePin)
			passErr = errors.Join(passErr, fmt.Errorf("nodeapi: reconcile budget action for %q: %w", id, err), deferErr)
		}
	}
	return processed, passErr
}

func (s *Service) reconcileAttemptProjection(ctx context.Context, att Attempt) error {
	if terminalAttemptState(att.State) {
		return s.reconcileTerminalAttempt(ctx, att)
	}
	return s.reconcileLifecycleAttempt(ctx, att)
}

func (s *Service) cancellationJobIsCancelled(ctx context.Context, jobID string) (bool, error) {
	raw, _, err := s.deps.Entities.Load(ctx, domain.KindJob, jobID)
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

func (s *Service) deferCancellationAction(ctx context.Context, poolID, attemptID string, leaseExpiresAtMs int64, retryInterval time.Duration) error {
	deferAt := leaseExpiresAtMs
	nowMs := s.deps.Clock.Now().UnixMilli()
	if deferAt <= nowMs {
		deferAt = nowMs + retryInterval.Milliseconds()
	}
	return s.deps.Store.DeferCancellationAction(ctx, poolID, attemptID, deferAt, s.cfg.WritePin)
}

func (s *Service) applyCancellationAction(ctx context.Context, poolID, attemptID string, retryInterval time.Duration) error {
	att, readErr := s.readAttempt(ctx, poolID, attemptID)
	if readErr != nil && !errors.Is(readErr, ErrNotFound) {
		return readErr
	}
	jobID := ""
	if readErr == nil {
		jobID = att.JobID
	} else {
		// A pre-offer cancellation placeholder carries exact ownership evidence in
		// the pool hash, but readAttempt intentionally treats stateless hashes as
		// absent. Activation below revalidates that ownership atomically.
		key, err := redisstore.PoolAttemptKey(poolID, attemptID)
		if err != nil {
			return err
		}
		c, err := s.cmd(ctx, key)
		if err != nil {
			return err
		}
		jobID, err = c.HGet(ctx, key, "job").Result()
		if err != nil {
			return fmt.Errorf("nodeapi: read cancellation placeholder job for %q: %w", attemptID, err)
		}
	}
	cancelled, err := s.cancellationJobIsCancelled(ctx, jobID)
	if err != nil {
		return err
	}
	if !cancelled {
		// Pending evidence is deliberately harmless when the canonical mutation
		// never commits. Keep the obligation durable rather than deleting it in a
		// race with a commit that may be just about to succeed.
		return s.deferCancellationAction(ctx, poolID, attemptID, 0, retryInterval)
	}
	if errors.Is(readErr, ErrNotFound) {
		if _, err := s.deps.Store.ActivateAttemptCancellation(ctx, poolID, attemptID, jobID, s.cfg.WritePin); err != nil {
			return err
		}
		return s.deferCancellationAction(ctx, poolID, attemptID, 0, retryInterval)
	}
	if terminalAttemptState(att.State) {
		if att.State == domain.AttemptCancelled && att.OutcomeClass != nil && *att.OutcomeClass == domain.OutcomeClassCancelled {
			return s.deps.Store.AckCancellationAction(ctx, poolID, attemptID, s.cfg.WritePin)
		}
		return fmt.Errorf("nodeapi: cancellation for attempt %q lost to terminal state %q", att.ID, att.State)
	}
	if att.State == domain.AttemptOffered {
		state, err := s.deps.Store.CancelOfferedAttempt(ctx, poolID, attemptID, jobID, s.cfg.WritePin)
		if err != nil {
			return err
		}
		if terminalPoolAttemptState(state) {
			if state == string(domain.AttemptCancelled) {
				return nil
			}
			return fmt.Errorf("nodeapi: cancellation for attempt %q lost to terminal state %q", att.ID, state)
		}
		if state != string(domain.AttemptClaimed) && state != string(domain.AttemptRunning) && state != string(domain.AttemptReconciling) {
			return fmt.Errorf("nodeapi: cancellation for attempt %q observed unsupported state %q", att.ID, state)
		}
	}
	state, err := s.deps.Store.ActivateAttemptCancellation(ctx, poolID, attemptID, jobID, s.cfg.WritePin)
	if err != nil {
		return err
	}
	if terminalPoolAttemptState(state) {
		if state == string(domain.AttemptCancelled) {
			return s.deps.Store.AckCancellationAction(ctx, poolID, attemptID, s.cfg.WritePin)
		}
		return fmt.Errorf("nodeapi: cancellation for attempt %q lost to terminal state %q", att.ID, state)
	}
	return s.deferCancellationAction(ctx, poolID, attemptID, att.LeaseExpiresAtMs, retryInterval)
}

func (s *Service) applyBudgetAction(ctx context.Context, poolID, attemptID string) error {
	att, err := s.readAttempt(ctx, poolID, attemptID)
	if err != nil {
		return err
	}
	if err := s.reconcileAttemptProjection(ctx, att); err != nil {
		return err
	}
	if att.budgetAction == "" && !terminalAttemptState(att.State) {
		// A lifecycle acknowledgement is valid only for the exact runtime state
		// read by this pass. If claim/start/completion/lease-loss won the race,
		// the compare-and-ack leaves its newer obligation queued for a fresh read.
		_, err := s.deps.Store.AckLifecycleAction(ctx, poolID, attemptID, string(att.State), s.cfg.WritePin)
		return err
	}
	if att.budgetID != nil && *att.budgetID == "" {
		return s.deps.Store.AckBudgetAction(ctx, poolID, attemptID, s.cfg.WritePin)
	}
	if att.budgetID == nil {
		if terminalAttemptState(att.State) {
			// Pre-budget-tracking attempts have no reservation to
			// settle or release; reconciliation above is the
			// whole obligation, so the queued action can be acked.
			return s.deps.Store.AckBudgetAction(ctx, poolID, attemptID, s.cfg.WritePin)
		}
		return fmt.Errorf("nodeapi: missing budget ownership for queued action")
	}
	switch att.budgetAction {
	case "settle":
		if err := s.settleAttemptBudget(ctx, att); err != nil {
			return err
		}
	case "release":
		if err := s.releaseAttemptBudget(ctx, att); err != nil {
			return err
		}
	default:
		return fmt.Errorf("nodeapi: missing or unexpected queued budget action")
	}
	return s.deps.Store.AckBudgetAction(ctx, poolID, attemptID, s.cfg.WritePin)
}
