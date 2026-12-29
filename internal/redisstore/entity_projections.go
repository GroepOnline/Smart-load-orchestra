package redisstore

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/redis/go-redis/v9"
)

// SyncPoolSystem atomically projects the dispatch-admission view of a System
// into its pool slot. The control plane uses this complete projection so offer_attempt can compare and act
// against the same admission facts the scheduler used.
func (s *journalProjectionStore) SyncPoolSystem(ctx context.Context, sys domain.System, entityRev int64) error {
	key, err := PoolSystemKey(sys.PoolID, sys.ID)
	if err != nil {
		return err
	}
	if sys.Status == "" || entityRev < 1 || sys.MaxConcurrency < 1 || sys.Resources.CPUMillis < 1 || sys.Resources.MemoryBytes < 1 {
		return ErrBadInput
	}
	disk := int64(0)
	if sys.Resources.DiskBytes != nil {
		if *sys.Resources.DiskBytes < 0 {
			return ErrBadInput
		}
		disk = *sys.Resources.DiskBytes
	}
	args := []any{
		string(sys.Status),
		entityRev,
		sys.MaxConcurrency,
		sys.Resources.CPUMillis,
		sys.Resources.MemoryBytes,
		disk,
		len(sys.HandoffModes),
	}
	for _, mode := range sys.HandoffModes {
		if mode == "" {
			return ErrBadInput
		}
		args = append(args, string(mode))
	}
	args = append(args, len(sys.SupportedIsolation))
	for _, isolation := range sys.SupportedIsolation {
		if isolation == "" {
			return ErrBadInput
		}
		args = append(args, isolation)
	}
	args = append(args, len(sys.Capabilities))
	for _, capability := range sys.Capabilities {
		if capability == "" {
			return ErrBadInput
		}
		args = append(args, capability)
	}
	_, err = s.store.pin.Run(ctx, ControlPoolSyncSys, []string{key}, args, s.store.writePin)
	return translateControl(err)
}

// ReserveBudget atomically reserves estimated units against {bud:<bid>}.
// The caller's validated absolute expiresAtMs is authoritative: translate it
// to the script's relative TTL on the store clock so the stored expiry is
// exactly that value instead of an independently derived one.
func (s *journalProjectionStore) ReserveBudget(ctx context.Context, budgetID, reservationID string, estimatedUnits, expiresAtMs int64) (int64, int64, error) {
	if estimatedUnits < 1 || estimatedUnits > 1<<53-1 {
		return 0, 0, ErrBadEstimate
	}
	if reservationID == "" || expiresAtMs < 1 {
		return 0, 0, ErrBadInput
	}
	keys, err := budgetKeys(budgetID)
	if err != nil {
		return 0, 0, err
	}
	nowMs := s.store.nowMs()
	ttlMs := expiresAtMs - nowMs
	if ttlMs < 1 {
		return 0, 0, ErrBadInput
	}
	reply, err := s.store.pin.Run(ctx, BudgetReserve, keys[:], []any{nowMs, ttlMs, reservationID, estimatedUnits}, s.store.writePin)
	if err != nil {
		return 0, 0, translateControl(err)
	}
	reserved, err := int64At(reply, 0)
	if err != nil {
		return 0, 0, err
	}
	remaining, err := int64At(reply, 1)
	if err != nil {
		return 0, 0, err
	}
	return reserved, remaining, nil
}

// ReleaseBudget idempotently releases a live reservation and reports whether
// one existed. A false result is not an error: crash recovery can safely retry.
func (s *journalProjectionStore) ReleaseBudget(ctx context.Context, budgetID, reservationID string) (bool, error) {
	if reservationID == "" {
		return false, ErrBadInput
	}
	keys, err := budgetKeys(budgetID)
	if err != nil {
		return false, err
	}
	reply, err := s.store.pin.Run(ctx, BudgetRelease, keys[:], []any{reservationID}, s.store.writePin)
	if err != nil {
		return false, translateControl(err)
	}
	released, err := int64Reply(reply)
	return released == 1, err
}

// SettleBudget converts a reservation into actual spend. The returned applied
// flag is false for an idempotent replay already present in the settled hash.
func (s *journalProjectionStore) SettleBudget(ctx context.Context, budgetID, reservationID string, actualUnits int64) (bool, int64, error) {
	if actualUnits < 0 || actualUnits > 1<<53-1 {
		return false, 0, ErrBadActual
	}
	if reservationID == "" {
		return false, 0, ErrBadInput
	}
	keys, err := budgetSettleKeys(budgetID)
	if err != nil {
		return false, 0, err
	}
	reply, err := s.store.pin.Run(ctx, BudgetSettle, keys[:], budgetSettleArgs(reservationID, actualUnits, s.store.nowMs(), s.store.ledgerRetention.load()), s.store.writePin)
	if err != nil {
		return false, 0, translateControl(err)
	}
	applied, err := int64At(reply, 0)
	if err != nil {
		return false, 0, err
	}
	spent, err := int64At(reply, 2)
	if err != nil {
		return false, 0, err
	}
	return applied == 1, spent, nil
}

// SyncBudgetLimit projects a Budget's limit into {bud:<bid>}.
func (s *journalProjectionStore) SyncBudgetLimit(ctx context.Context, budgetID string, limit, entityRev int64) error {
	key, err := BudgetKey(budgetID)
	if err != nil {
		return err
	}
	if limit < 1 || entityRev < 1 {
		return ErrBadInput
	}
	_, err = s.store.pin.Run(ctx, ControlBudgetSync, []string{key}, []any{limit, entityRev}, s.store.writePin)
	return translateControl(err)
}

// MarkPoolJobMeta records the Phase 2 job marker {pool:<pid>}:job:<jid>:meta.
func (s *journalProjectionStore) MarkPoolJobMeta(ctx context.Context, poolID, jobID string) error {
	key, err := PoolJobMetaKey(poolID, jobID)
	if err != nil {
		return err
	}
	_, err = s.store.pin.Run(ctx, ControlPoolJobMeta, []string{key}, []any{s.store.nowMs(), jobID}, s.store.writePin)
	return translateControl(err)
}

// HasPoolJobMeta reports whether {pool:<pid>}:job:<jid>:meta exists.
func (s *journalProjectionStore) HasPoolJobMeta(ctx context.Context, poolID, jobID string) (bool, error) {
	key, err := PoolJobMetaKey(poolID, jobID)
	if err != nil {
		return false, err
	}
	c, err := s.store.pin.Cmdable(ctx, key)
	if err != nil {
		return false, err
	}
	n, err := c.Exists(ctx, key).Result()
	if err != nil {
		return false, fmt.Errorf("redisstore: exists %q: %w", key, err)
	}
	return n > 0, nil
}

// PoolSystemReservedSlots returns the reserved attempt slot count for sysID
// stored in {pool:<pid>}:ctr field reserved:<sid>. A missing key or field
// returns 0.
func (s *journalProjectionStore) PoolSystemReservedSlots(ctx context.Context, poolID, sysID string) (int64, error) {
	ctrKey, err := PoolCtrKey(poolID)
	if err != nil {
		return 0, err
	}
	if err := checkID("system", sysID); err != nil {
		return 0, err
	}
	c, err := s.store.pin.Cmdable(ctx, ctrKey)
	if err != nil {
		return 0, err
	}
	raw, err := c.HGet(ctx, ctrKey, "reserved:"+sysID).Result()
	if errors.Is(err, redis.Nil) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("redisstore: hget %q reserved:%s: %w", ctrKey, sysID, err)
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("redisstore: parse %q reserved:%s=%q: %w", ctrKey, sysID, raw, err)
	}
	return n, nil
}
