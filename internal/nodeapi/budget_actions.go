package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// ReconcileBudgetActions replays a bounded page of durable lifecycle and
// accounting obligations. The original pool transaction selects release or
// settlement; neither an expired budget deadline nor a changed Job may change
// that decision.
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
