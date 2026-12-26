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

type cancellationAttemptResolution struct {
	attempt   Attempt
	jobID     string
	pendingMs int64
	missing   bool
	expired   bool
}

func (s *Service) resolveCancellationAttempt(ctx context.Context, poolID, attemptID string) (cancellationAttemptResolution, error) {
	att, readErr := s.readAttempt(ctx, poolID, attemptID)
	if readErr == nil {
		return cancellationAttemptResolution{attempt: att, jobID: att.JobID}, nil
	}
	if !errors.Is(readErr, ErrNotFound) {
		return cancellationAttemptResolution{}, readErr
	}
	// A pre-offer cancellation placeholder carries exact ownership evidence in
	// the pool hash, but readAttempt intentionally treats stateless hashes as
	// absent. Activation below revalidates that ownership atomically.
	key, err := redisstore.PoolAttemptKey(poolID, attemptID)
	if err != nil {
		return cancellationAttemptResolution{}, err
	}
	c, err := s.cmd(ctx, key)
	if err != nil {
		return cancellationAttemptResolution{}, err
	}
	fields, err := c.HGetAll(ctx, key).Result()
	if err != nil {
		return cancellationAttemptResolution{}, fmt.Errorf("nodeapi: read cancellation placeholder for %q: %w", attemptID, err)
	}
	if len(fields) == 0 {
		return cancellationAttemptResolution{missing: true, expired: true}, nil
	}
	jobID := fields["job"]
	if jobID == "" {
		return cancellationAttemptResolution{}, fmt.Errorf("nodeapi: cancellation placeholder for %q lacks job ownership", attemptID)
	}
	return cancellationAttemptResolution{jobID: jobID, pendingMs: parseInt(fields["pending_ms"]), missing: true}, nil
}

func (s *Service) canonicalAttemptExists(ctx context.Context, attemptID string) (bool, error) {
	_, _, err := s.deps.Entities.Load(ctx, domain.KindAttempt, attemptID)
	if errors.Is(err, redisstore.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("nodeapi: load canonical attempt %q for cancellation cleanup: %w", attemptID, err)
	}
	return true, nil
}

func (s *Service) placeholderPastGrace(resolved cancellationAttemptResolution) bool {
	if resolved.expired || resolved.pendingMs <= 0 {
		return true
	}
	return s.deps.Clock.Now().UnixMilli()-resolved.pendingMs >= s.cfg.AcceptLeaseTTL.Milliseconds()
}

func (s *Service) tryCleanupCancellationPlaceholder(ctx context.Context, poolID, attemptID string, resolved cancellationAttemptResolution, retryInterval time.Duration) (bool, error) {
	if !s.placeholderPastGrace(resolved) {
		return false, nil
	}
	exists, err := s.canonicalAttemptExists(ctx, attemptID)
	if err != nil || exists {
		return false, err
	}
	cleaned, err := s.deps.Store.CleanupCancellationPlaceholder(ctx, poolID, attemptID, s.cfg.WritePin)
	if err != nil {
		return false, err
	}
	if !cleaned {
		return true, s.deferCancellationAction(ctx, poolID, attemptID, 0, retryInterval)
	}
	return true, nil
}

func (s *Service) ackTerminalCancellationState(ctx context.Context, poolID, attemptID, state string) error {
	if terminalPoolAttemptState(state) {
		return s.deps.Store.AckCancellationAction(ctx, poolID, attemptID, s.cfg.WritePin)
	}
	return fmt.Errorf("nodeapi: cancellation for attempt %q observed nonterminal state %q", attemptID, state)
}

func (s *Service) ackTerminalCancellationAttempt(ctx context.Context, poolID string, att Attempt) error {
	if terminalAttemptState(att.State) {
		return s.deps.Store.AckCancellationAction(ctx, poolID, att.ID, s.cfg.WritePin)
	}
	return fmt.Errorf("nodeapi: cancellation for attempt %q observed nonterminal state %q", att.ID, att.State)
}

func validateOfferedCancellationState(attemptID, state string) (bool, error) {
	if terminalPoolAttemptState(state) {
		if state == string(domain.AttemptCancelled) {
			return true, nil
		}
		return true, fmt.Errorf("nodeapi: cancellation for attempt %q lost to terminal state %q", attemptID, state)
	}
	if state != string(domain.AttemptClaimed) && state != string(domain.AttemptRunning) && state != string(domain.AttemptReconciling) {
		return true, fmt.Errorf("nodeapi: cancellation for attempt %q observed unsupported state %q", attemptID, state)
	}
	return false, nil
}

func (s *Service) activateAndDeferCancellation(ctx context.Context, poolID string, att Attempt, jobID string, retryInterval time.Duration) error {
	state, err := s.deps.Store.ActivateAttemptCancellation(ctx, poolID, att.ID, jobID, s.cfg.WritePin)
	if err != nil {
		return err
	}
	if terminalPoolAttemptState(state) {
		return s.ackTerminalCancellationState(ctx, poolID, att.ID, state)
	}
	return s.deferCancellationAction(ctx, poolID, att.ID, att.LeaseExpiresAtMs, retryInterval)
}

func (s *Service) applyMissingCancellationAction(ctx context.Context, poolID, attemptID string, resolved cancellationAttemptResolution, cancelled bool, retryInterval time.Duration) error {
	if handled, err := s.tryCleanupCancellationPlaceholder(ctx, poolID, attemptID, resolved, retryInterval); handled || err != nil {
		return err
	}
	if cancelled && !resolved.expired {
		if _, err := s.deps.Store.ActivateAttemptCancellation(ctx, poolID, attemptID, resolved.jobID, s.cfg.WritePin); err != nil {
			return err
		}
	}
	return s.deferCancellationAction(ctx, poolID, attemptID, 0, retryInterval)
}

func (s *Service) applyCancellationAction(ctx context.Context, poolID, attemptID string, retryInterval time.Duration) error {
	resolved, err := s.resolveCancellationAttempt(ctx, poolID, attemptID)
	if err != nil {
		return err
	}
	if resolved.expired {
		return s.applyMissingCancellationAction(ctx, poolID, attemptID, resolved, false, retryInterval)
	}
	cancelled, err := s.cancellationJobIsCancelled(ctx, resolved.jobID)
	if err != nil {
		return err
	}
	if resolved.missing {
		return s.applyMissingCancellationAction(ctx, poolID, attemptID, resolved, cancelled, retryInterval)
	}
	if !cancelled {
		// Pending evidence is deliberately harmless when the canonical mutation
		// never commits. Keep the obligation durable during the grace window in
		// case a concurrent commit is still completing.
		return s.deferCancellationAction(ctx, poolID, attemptID, 0, retryInterval)
	}
	att := resolved.attempt
	if terminalAttemptState(att.State) {
		return s.ackTerminalCancellationAttempt(ctx, poolID, att)
	}
	if att.State == domain.AttemptOffered {
		state, err := s.deps.Store.CancelOfferedAttempt(ctx, poolID, att.SystemID, attemptID, resolved.jobID, s.cfg.WritePin)
		if err != nil {
			return err
		}
		done, err := validateOfferedCancellationState(attemptID, state)
		if done || err != nil {
			return err
		}
	}
	return s.activateAndDeferCancellation(ctx, poolID, att, resolved.jobID, retryInterval)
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
