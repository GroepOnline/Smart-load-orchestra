package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// ReapExpiredLeases runs the durable failover boundary for every configured
// pool and expires stale budget reservations. Expired claimed/running attempts
// become reconciling with a fresh fence generation; they are never blindly
// returned to queued. Failures are aggregated with errors.Join so a single
// malformed or failing entity cannot starve remaining pools or budgets.
func (s *reconciliationService) ReapExpiredLeases(ctx context.Context) (int64, error) {
	poolTotal, poolErr := s.svc.reapExpiredPoolLeases(ctx)
	budgetTotal, budgetErr := s.svc.reapExpiredBudgetReservations(ctx)
	return poolTotal + budgetTotal, errors.Join(poolErr, budgetErr)
}

func (s *reconciliationService) reapExpiredPoolLeases(ctx context.Context) (int64, error) {
	var (
		total   int64
		passErr error
	)
	cursor := ""
	for {
		items, next, err := s.svc.deps.Entities.Scan(ctx, domain.KindPool, cursor, s.svc.cfg.ChannelPageLimit)
		if err != nil {
			passErr = errors.Join(passErr, fmt.Errorf("nodeapi: scan pools for reaper: %w", err))
			break
		}
		for _, raw := range items {
			var pool domain.Pool
			if err := json.Unmarshal(raw, &pool); err != nil {
				passErr = errors.Join(passErr, fmt.Errorf("nodeapi: decode pool for reaper: %w", err))
				continue
			}
			reaped, err := s.svc.deps.Store.ReapExpiredLeases(ctx, pool.ID, s.svc.cfg.ReaperBatchSize, s.svc.cfg.WritePin)
			if err != nil {
				passErr = errors.Join(passErr, fmt.Errorf("nodeapi: reap pool %q: %w", pool.ID, err))
				continue
			}
			total += int64(len(reaped))
			if err := s.svc.releaseReapedAttemptBudgets(ctx, pool.ID, reaped); err != nil {
				passErr = errors.Join(passErr, err)
			}
			if len(reaped) > 0 {
				s.svc.wakePoolCapacity(ctx, pool.ID)
			}
		}
		if next == "" {
			break
		}
		cursor = next
	}
	return total, passErr
}

// Budget reservations share the lease lifetime chosen at dispatch. When
// the holder disappears, expiring the lease must also expire the reserved
// units exactly once; settlement remains the only path that converts them
// into spend.
func (s *reconciliationService) reapExpiredBudgetReservations(ctx context.Context) (int64, error) {
	var (
		total   int64
		passErr error
	)
	cursor := ""
	for {
		items, next, err := s.svc.deps.Entities.Scan(ctx, domain.KindBudget, cursor, s.svc.cfg.ChannelPageLimit)
		if err != nil {
			passErr = errors.Join(passErr, fmt.Errorf("nodeapi: scan budgets for reaper: %w", err))
			break
		}
		pageTotal, pageErr := s.reapExpiredBudgetPage(ctx, items)
		total += pageTotal
		passErr = errors.Join(passErr, pageErr)
		if next == "" {
			break
		}
		cursor = next
	}
	return total, passErr
}

func (s *reconciliationService) reapExpiredBudgetPage(ctx context.Context, items []json.RawMessage) (int64, error) {
	var (
		total   int64
		pageErr error
	)
	budgetIDs := make([]string, 0, len(items))
	for _, raw := range items {
		var budget domain.Budget
		if err := json.Unmarshal(raw, &budget); err != nil {
			pageErr = errors.Join(pageErr, fmt.Errorf("nodeapi: decode budget for reaper: %w", err))
			continue
		}
		budgetIDs = append(budgetIDs, budget.ID)
	}
	expiredIDs, probeErr := s.svc.deps.Store.FilterBudgetsWithExpiredReservations(ctx, budgetIDs)
	if probeErr != nil {
		pageErr = errors.Join(pageErr, wrapBudgetProbeErrors(probeErr))
	}
	for _, budgetID := range expiredIDs {
		released, err := s.svc.deps.Store.ReapExpiredReservations(ctx, budgetID, s.svc.cfg.ReaperBatchSize, s.svc.cfg.WritePin)
		if err != nil {
			pageErr = errors.Join(pageErr, fmt.Errorf("nodeapi: reap budget %q: %w", budgetID, err))
			continue
		}
		total += released
	}
	return total, pageErr
}

func wrapBudgetProbeErrors(err error) error {
	if err == nil {
		return nil
	}
	var wrapped error
	var appendErr func(error)
	appendErr = func(e error) {
		if e == nil {
			return
		}
		if joined, ok := e.(interface{ Unwrap() []error }); ok {
			for _, sub := range joined.Unwrap() {
				appendErr(sub)
			}
			return
		}
		if probeErr, ok := errors.AsType[*redisstore.BudgetExpiryProbeError](e); ok {
			wrapped = errors.Join(wrapped, fmt.Errorf("nodeapi: reap budget %q: %w", probeErr.BudgetID, probeErr.Err))
			return
		}
		wrapped = errors.Join(wrapped, fmt.Errorf("nodeapi: probe budgets for reaper: %w", e))
	}
	appendErr(err)
	return wrapped
}

func (s *reconciliationService) releaseReapedAttemptBudgets(ctx context.Context, poolID string, reaped []string) error {
	var passErr error
	for _, attemptID := range reaped {
		att, err := s.svc.readAttempt(ctx, poolID, attemptID)
		if err != nil {
			passErr = errors.Join(passErr, fmt.Errorf("nodeapi: read reaped attempt %q: %w", attemptID, err))
			s.svc.revokeAttemptCredentials(ctx, Attempt{ID: attemptID, PoolID: poolID}, "lease_expired")
			continue
		}
		s.svc.pruneReapedOffer(ctx, poolID, att)
		s.svc.revokeAttemptCredentials(ctx, att, "lease_expired")
		if err := s.svc.releaseAttemptBudget(ctx, att); err != nil {
			passErr = errors.Join(passErr, fmt.Errorf("nodeapi: release reaped attempt %q budget: %w", attemptID, err))
		}
	}
	return passErr
}
