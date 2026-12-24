package redisstore

import (
	"fmt"
	"sync/atomic"
	"time"
)

// LedgerRetentionConfig bounds per-budget settled ledger history while
// preserving settlement idempotency for at least MinRetention.
type LedgerRetentionConfig struct {
	MaxEntries   int64
	MinRetention time.Duration
}

type atomicLedgerRetention struct {
	v atomic.Pointer[LedgerRetentionConfig]
}

func (a *atomicLedgerRetention) store(cfg LedgerRetentionConfig) {
	c := cfg
	a.v.Store(&c)
}

func (a *atomicLedgerRetention) load() LedgerRetentionConfig {
	if p := a.v.Load(); p != nil {
		return *p
	}
	return LedgerRetentionConfig{}
}

func budgetSettleArgs(resvID string, actual, nowMs int64, cfg LedgerRetentionConfig) []any {
	return []any{resvID, actual, nowMs, cfg.MaxEntries, cfg.MinRetention.Milliseconds()}
}

// Validate checks that retention parameters are non-negative.
func (c LedgerRetentionConfig) Validate() error {
	if c.MaxEntries < 0 {
		return fmt.Errorf("%w: ledger max entries must be non-negative", ErrBadInput)
	}
	if c.MinRetention < 0 {
		return fmt.Errorf("%w: ledger min retention must be non-negative", ErrBadInput)
	}
	return nil
}

// SetLedgerRetention configures per-budget settled ledger pruning on Store.
func (s *Store) SetLedgerRetention(cfg LedgerRetentionConfig) error {
	if err := cfg.Validate(); err != nil {
		return err
	}
	s.ledgerRetention.store(cfg)
	return nil
}

// SetLedgerRetention configures per-budget settled ledger pruning on EntityStore.
func (s *EntityStore) SetLedgerRetention(cfg LedgerRetentionConfig) error {
	if err := cfg.Validate(); err != nil {
		return err
	}
	s.ledgerRetention.store(cfg)
	return nil
}

func budgetKeys(budgetID string) ([5]string, error) {
	var keys [5]string
	var err error
	if keys[0], err = BudgetKey(budgetID); err != nil {
		return keys, err
	}
	if keys[1], err = BudgetReservationsKey(budgetID); err != nil {
		return keys, err
	}
	if keys[2], err = BudgetReservationExpiryKey(budgetID); err != nil {
		return keys, err
	}
	if keys[3], err = BudgetSettledKey(budgetID); err != nil {
		return keys, err
	}
	keys[4], err = BudgetActiveExpiryKey(budgetID)
	return keys, err
}

func budgetSettleKeys(budgetID string) ([6]string, error) {
	var keys [6]string
	base, err := budgetKeys(budgetID)
	if err != nil {
		return keys, err
	}
	copy(keys[:5], base[:])
	keys[5], err = BudgetSettledIndexKey(budgetID)
	return keys, err
}
