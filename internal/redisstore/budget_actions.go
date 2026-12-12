package redisstore

import (
	"context"
	"math"
)

// EnqueueBudgetAction publishes a durable reconciliation obligation. The due
// time is caller-injected so tests and recovery remain deterministic.
func (s *Store) EnqueueBudgetAction(ctx context.Context, poolID, attemptID string, dueAtMs int64, pin Pin) error {
	key, err := PoolBudgetActionsKey(poolID)
	if err != nil {
		return err
	}
	if err := checkID("attempt", attemptID); err != nil {
		return err
	}
	if dueAtMs < 0 {
		return ErrBadInput
	}
	_, err = s.pin.Run(ctx, enqueueBudgetAction, []string{key}, []any{attemptID, dueAtMs}, pin)
	return err
}

// PendingBudgetActions returns a bounded batch of due pool reconciliation actions.
func (s *Store) PendingBudgetActions(ctx context.Context, poolID string, batch int) ([]string, error) {
	key, err := PoolBudgetActionsKey(poolID)
	if err != nil {
		return nil, err
	}
	return s.pin.RangeByScore(ctx, key, s.nowMs(), batch)
}

// AckBudgetAction deletes an action after its budget-slot mutation has succeeded.
func (s *Store) AckBudgetAction(ctx context.Context, poolID, attemptID string, pin Pin) error {
	key, err := PoolBudgetActionsKey(poolID)
	if err != nil {
		return err
	}
	if err := checkID("attempt", attemptID); err != nil {
		return err
	}
	_, err = s.pin.Run(ctx, ackBudgetAction, []string{key}, []any{attemptID}, pin)
	return err
}

// AckLifecycleAction deletes an active lifecycle obligation only when the
// pooled attempt is still in the exact state observed by the projection pass.
// The state comparison and ZREM are one atomic script, so a newer claim,
// start, completion or lease-loss mutation cannot have its obligation removed
// by a stale in-flight reconciliation.
func (s *Store) AckLifecycleAction(ctx context.Context, poolID, attemptID, observedState string, pin Pin) (bool, error) {
	actions, err := PoolBudgetActionsKey(poolID)
	if err != nil {
		return false, err
	}
	attempt, err := PoolAttemptKey(poolID, attemptID)
	if err != nil {
		return false, err
	}
	switch observedState {
	case "offered", "claimed", "running", "reconciling":
	default:
		return false, ErrBadInput
	}
	reply, err := s.pin.Run(ctx, ackLifecycleAction, []string{actions, attempt}, []any{attemptID, observedState}, pin)
	if err != nil {
		return false, err
	}
	acked, err := int64Reply(reply)
	return acked == 1, err
}

// DeferBudgetAction moves a failed action out of the due batch without recreating an acknowledged action.
func (s *Store) DeferBudgetAction(ctx context.Context, poolID, attemptID string, retryAtMs int64, pin Pin) error {
	key, err := PoolBudgetActionsKey(poolID)
	if err != nil {
		return err
	}
	if err := checkID("attempt", attemptID); err != nil {
		return err
	}
	_, err = s.pin.Run(ctx, retryBudgetAction, []string{key}, []any{attemptID, retryAtMs}, pin)
	return err
}

// HasPoolRuntimeState reports whether the pool still has lease or durable
// accounting state that must be reconciled before its control entity can disappear.
func (s *Store) HasPoolRuntimeState(ctx context.Context, poolID string) (bool, error) {
	leases, err := PoolLeasesKey(poolID)
	if err != nil {
		return false, err
	}
	members, err := s.pin.RangeByScore(ctx, leases, math.MaxInt64, 1)
	if err != nil {
		return false, err
	}
	if len(members) != 0 {
		return true, nil
	}
	actions, err := PoolBudgetActionsKey(poolID)
	if err != nil {
		return false, err
	}
	members, err = s.pin.RangeByScore(ctx, actions, math.MaxInt64, 1)
	if err != nil {
		return false, err
	}
	return len(members) != 0, nil
}
