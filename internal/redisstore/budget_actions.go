package redisstore

import "context"

// PendingBudgetActions returns a bounded batch of due pool accounting actions.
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
