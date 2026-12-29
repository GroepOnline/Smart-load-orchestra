package redisstore

import (
	"context"
	"math"
)

// EnqueueBudgetAction publishes a durable reconciliation obligation. The due
// time is caller-injected so tests and recovery remain deterministic.
func (s *budgetActionStore) EnqueueBudgetAction(ctx context.Context, poolID, attemptID string, dueAtMs int64, pin Pin) error {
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
	_, err = s.store.pin.Run(ctx, enqueueBudgetAction, []string{key}, []any{attemptID, dueAtMs}, pin)
	return err
}

// PendingBudgetActions returns a bounded batch of due pool reconciliation actions.
func (s *budgetActionStore) PendingBudgetActions(ctx context.Context, poolID string, batch int) ([]string, error) {
	key, err := PoolBudgetActionsKey(poolID)
	if err != nil {
		return nil, err
	}
	return s.store.pin.RangeByScore(ctx, key, s.store.nowMs(), batch)
}

// PendingCancellationActions returns a bounded batch of due cancellation
// propagation obligations. These are independent from lifecycle/budget actions
// because active cancellation can outlive the state transition that revealed it.
func (s *budgetActionStore) PendingCancellationActions(ctx context.Context, poolID string, batch int) ([]string, error) {
	key, err := PoolCancelActionsKey(poolID)
	if err != nil {
		return nil, err
	}
	return s.store.pin.RangeByScore(ctx, key, s.store.nowMs(), batch)
}

// AckCancellationAction removes cancellation propagation work after terminal
// runtime evidence is already present or when the canonical job is not cancelled.
func (s *budgetActionStore) AckCancellationAction(ctx context.Context, poolID, attemptID string, pin Pin) error {
	key, err := PoolCancelActionsKey(poolID)
	if err != nil {
		return err
	}
	if err := checkID("attempt", attemptID); err != nil {
		return err
	}
	_, err = s.store.pin.Run(ctx, ackCancellationAction, []string{key}, []any{attemptID}, pin)
	return err
}

// CleanupCancellationPlaceholder atomically removes a stateless legacy
// cancellation placeholder hash and acknowledges its cancel_actions entry.
// It returns false without mutating when a stateful attempt exists in the slot.
func (s *budgetActionStore) CleanupCancellationPlaceholder(ctx context.Context, poolID, attemptID string, pin Pin) (bool, error) {
	cancelActions, err := PoolCancelActionsKey(poolID)
	if err != nil {
		return false, err
	}
	attempt, err := PoolAttemptKey(poolID, attemptID)
	if err != nil {
		return false, err
	}
	reply, err := s.store.pin.Run(ctx, cleanupCancellationPlaceholder, []string{cancelActions, attempt}, []any{attemptID}, pin)
	if err != nil {
		return false, err
	}
	cleaned, err := int64Reply(reply)
	return cleaned == 1, err
}

// DeferCancellationAction moves an open cancellation obligation out of the due
// batch without recreating it after terminal evidence removed it.
func (s *budgetActionStore) DeferCancellationAction(ctx context.Context, poolID, attemptID string, retryAtMs int64, pin Pin) error {
	key, err := PoolCancelActionsKey(poolID)
	if err != nil {
		return err
	}
	if err := checkID("attempt", attemptID); err != nil {
		return err
	}
	_, err = s.store.pin.Run(ctx, retryCancellationAction, []string{key}, []any{attemptID, retryAtMs}, pin)
	return err
}

// AckBudgetAction deletes an action after its budget-slot mutation has succeeded.
func (s *budgetActionStore) AckBudgetAction(ctx context.Context, poolID, attemptID string, pin Pin) error {
	key, err := PoolBudgetActionsKey(poolID)
	if err != nil {
		return err
	}
	if err := checkID("attempt", attemptID); err != nil {
		return err
	}
	_, err = s.store.pin.Run(ctx, ackBudgetAction, []string{key}, []any{attemptID}, pin)
	return err
}

// AckLifecycleAction deletes an active lifecycle obligation only when the
// pooled attempt is still in the exact state observed by the projection pass.
// The state comparison and ZREM are one atomic script, so a newer claim,
// start, completion or lease-loss mutation cannot have its obligation removed
// by a stale in-flight reconciliation.
func (s *budgetActionStore) AckLifecycleAction(ctx context.Context, poolID, attemptID, observedState string, pin Pin) (bool, error) {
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
	reply, err := s.store.pin.Run(ctx, ackLifecycleAction, []string{actions, attempt}, []any{attemptID, observedState}, pin)
	if err != nil {
		return false, err
	}
	acked, err := int64Reply(reply)
	return acked == 1, err
}

// DeferBudgetAction moves a failed action out of the due batch without recreating an acknowledged action.
func (s *budgetActionStore) DeferBudgetAction(ctx context.Context, poolID, attemptID string, retryAtMs int64, pin Pin) error {
	key, err := PoolBudgetActionsKey(poolID)
	if err != nil {
		return err
	}
	if err := checkID("attempt", attemptID); err != nil {
		return err
	}
	_, err = s.store.pin.Run(ctx, retryBudgetAction, []string{key}, []any{attemptID, retryAtMs}, pin)
	return err
}

// HasPoolRuntimeState reports whether the pool still has lease or durable
// accounting state that must be reconciled before its control entity can disappear.
func (s *budgetActionStore) HasPoolRuntimeState(ctx context.Context, poolID string) (bool, error) {
	leases, err := PoolLeasesKey(poolID)
	if err != nil {
		return false, err
	}
	members, err := s.store.pin.RangeByScore(ctx, leases, math.MaxInt64, 1)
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
	members, err = s.store.pin.RangeByScore(ctx, actions, math.MaxInt64, 1)
	if err != nil {
		return false, err
	}
	if len(members) != 0 {
		return true, nil
	}
	cancelActions, err := PoolCancelActionsKey(poolID)
	if err != nil {
		return false, err
	}
	members, err = s.store.pin.RangeByScore(ctx, cancelActions, math.MaxInt64, 1)
	if err != nil {
		return false, err
	}
	return len(members) != 0, nil
}
