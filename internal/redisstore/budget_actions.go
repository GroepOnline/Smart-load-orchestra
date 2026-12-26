package redisstore

import (
	"context"
	"fmt"
	"math"
	"sync/atomic"
	"time"
)

const defaultCancellationPlaceholderTTL = 15 * time.Minute

type atomicPlaceholderTTL struct {
	ms atomic.Int64
}

func (a *atomicPlaceholderTTL) store(ttl time.Duration) {
	a.ms.Store(ttl.Milliseconds())
}

func (a *atomicPlaceholderTTL) loadMs() int64 {
	if ms := a.ms.Load(); ms > 0 {
		return ms
	}
	return defaultCancellationPlaceholderTTL.Milliseconds()
}

// SetCancellationPlaceholderTTL configures the bounded Valkey TTL applied when
// pre-commit or pre-offer cancellation writes a stateless placeholder hash.
// Passing zero resets to the built-in default bound.
func (s *Store) SetCancellationPlaceholderTTL(ttl time.Duration) error {
	if ttl < 0 || (ttl > 0 && ttl < time.Millisecond) {
		return ErrBadInput
	}
	s.placeholderTTL.store(ttl)
	return nil
}

// RequestAttemptCancellation records durable pending cancellation evidence
// before the canonical Job mutation and queues reconciliation. Pending evidence
// is deliberately invisible to runners and completion arbitration until
// ActivateAttemptCancellation proves the canonical cancellation committed.
func (s *Store) RequestAttemptCancellation(ctx context.Context, poolID, attemptID, jobID string, pin Pin) (string, error) {
	return s.attemptCancellationMode(ctx, poolID, attemptID, jobID, "pending", pin)
}

// ActivateAttemptCancellation promotes committed canonical cancellation into
// runner-visible same-slot evidence. A missing future offer retains the active
// marker so offer creation cannot erase the cancellation race evidence.
func (s *Store) ActivateAttemptCancellation(ctx context.Context, poolID, attemptID, jobID string, pin Pin) (string, error) {
	return s.attemptCancellationMode(ctx, poolID, attemptID, jobID, "active", pin)
}

func (s *Store) attemptCancellationMode(ctx context.Context, poolID, attemptID, jobID, mode string, pin Pin) (string, error) {
	ctr, err := PoolCtrKey(poolID)
	if err != nil {
		return "", err
	}
	att, err := PoolAttemptKey(poolID, attemptID)
	if err != nil {
		return "", err
	}
	cancelActions, err := PoolCancelActionsKey(poolID)
	if err != nil {
		return "", err
	}
	if err := checkID("job", jobID); err != nil {
		return "", err
	}
	reply, err := s.pin.Run(ctx, RequestAttemptCancellation, []string{ctr, att, cancelActions}, []any{s.nowMs(), attemptID, jobID, mode, s.placeholderTTL.loadMs()}, pin)
	if err != nil {
		return "", translate(err)
	}
	state, ok := reply.(string)
	if !ok || state == "" {
		return "", fmt.Errorf("redisstore: malformed cancellation request reply %T %v", reply, reply)
	}
	return state, nil
}

// CleanupCancellationPlaceholder atomically verifies that no live attempt state
// exists on the attempt key, deletes any stateless placeholder hash, and removes
// attemptID from the pool cancel_actions queue. Returns true when cleanup ran,
// or false when a real attempt now exists on that key.
func (s *Store) CleanupCancellationPlaceholder(ctx context.Context, poolID, attemptID string, pin Pin) (bool, error) {
	ctr, err := PoolCtrKey(poolID)
	if err != nil {
		return false, err
	}
	att, err := PoolAttemptKey(poolID, attemptID)
	if err != nil {
		return false, err
	}
	cancelActions, err := PoolCancelActionsKey(poolID)
	if err != nil {
		return false, err
	}
	reply, err := s.pin.Run(ctx, CleanupCancellationPlaceholder, []string{ctr, att, cancelActions}, []any{attemptID}, pin)
	if err != nil {
		return false, translate(err)
	}
	cleaned, err := int64Reply(reply)
	return cleaned == 1, err
}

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

// PendingCancellationActions returns a bounded batch of due cancellation
// propagation obligations. These are independent from lifecycle/budget actions
// because active cancellation can outlive the state transition that revealed it.
func (s *Store) PendingCancellationActions(ctx context.Context, poolID string, batch int) ([]string, error) {
	key, err := PoolCancelActionsKey(poolID)
	if err != nil {
		return nil, err
	}
	return s.pin.RangeByScore(ctx, key, s.nowMs(), batch)
}

// AckCancellationAction removes cancellation propagation work after terminal
// cancelled runtime evidence is already present. New completions normally remove
// it atomically; this is convergence for recovery and legacy partial state.
func (s *Store) AckCancellationAction(ctx context.Context, poolID, attemptID string, pin Pin) error {
	key, err := PoolCancelActionsKey(poolID)
	if err != nil {
		return err
	}
	if err := checkID("attempt", attemptID); err != nil {
		return err
	}
	_, err = s.pin.Run(ctx, ackCancellationAction, []string{key}, []any{attemptID}, pin)
	return err
}

// DeferCancellationAction moves an open cancellation obligation out of the due
// batch without recreating it after terminal evidence removed it.
func (s *Store) DeferCancellationAction(ctx context.Context, poolID, attemptID string, retryAtMs int64, pin Pin) error {
	key, err := PoolCancelActionsKey(poolID)
	if err != nil {
		return err
	}
	if err := checkID("attempt", attemptID); err != nil {
		return err
	}
	_, err = s.pin.Run(ctx, retryCancellationAction, []string{key}, []any{attemptID, retryAtMs}, pin)
	return err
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
	if len(members) != 0 {
		return true, nil
	}
	cancelActions, err := PoolCancelActionsKey(poolID)
	if err != nil {
		return false, err
	}
	members, err = s.pin.RangeByScore(ctx, cancelActions, math.MaxInt64, 1)
	if err != nil {
		return false, err
	}
	return len(members) != 0, nil
}
