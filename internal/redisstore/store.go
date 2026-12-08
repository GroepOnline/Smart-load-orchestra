package redisstore

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// Outcome is the terminal state an attempt settles into.
type Outcome string

const (
	OutcomeSucceeded Outcome = "succeeded"
	OutcomeFailed    Outcome = "failed"
	OutcomeCancelled Outcome = "cancelled"
)

// Store is the typed single-slot API on top of DurabilityPin. All timing is
// derived from the injected clock — never wall-clock inside scripts.
type Store struct {
	pin   DurabilityPin
	clock domain.Clock
}

// NewStore wires a DurabilityPin and clock into the typed store API.
func NewStore(pin DurabilityPin, clock domain.Clock) (*Store, error) {
	if pin == nil {
		return nil, errors.New("redisstore: nil DurabilityPin")
	}
	if clock == nil {
		return nil, errors.New("redisstore: nil Clock")
	}
	return &Store{pin: pin, clock: clock}, nil
}

func (s *Store) nowMs() int64 { return s.clock.Now().UnixMilli() }

func int64At(reply any, i int) (int64, error) {
	items, ok := reply.([]interface{})
	if !ok || i >= len(items) {
		return 0, fmt.Errorf("redisstore: malformed reply %T %v", reply, reply)
	}
	switch v := items[i].(type) {
	case int64:
		return v, nil
	case string:
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("redisstore: non-numeric reply %q", v)
		}
		return n, nil
	default:
		return 0, fmt.Errorf("redisstore: non-numeric reply %T %v", items[i], items[i])
	}
}

func int64Reply(reply any) (int64, error) {
	switch v := reply.(type) {
	case int64:
		return v, nil
	case string:
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("redisstore: non-numeric reply %q", v)
		}
		return n, nil
	default:
		return 0, fmt.Errorf("redisstore: non-numeric reply %T %v", reply, reply)
	}
}

// OfferAttemptInput is the validated admission boundary for one atomic dispatch offer.
type OfferAttemptInput struct {
	PoolID               string
	SystemID             string
	AttemptID            string
	JobID                string
	BudgetID             string // Original reservation owner; empty means no reservation.
	HandoffMode          domain.HandoffMode
	Isolation            string
	EstimatedUnits       int64
	Resources            domain.Resources
	RequiredCapabilities []string
	AcceptTTL            time.Duration
}

// OfferedAttempt is the authoritative pool-slot placement returned by the atomic offer.
type OfferedAttempt struct {
	SystemID         string
	FenceToken       int64
	LeaseExpiresAtMs int64
}

func stringAt(reply any, i int) (string, error) {
	items, ok := reply.([]interface{})
	if !ok || i >= len(items) {
		return "", fmt.Errorf("redisstore: malformed reply %T %v", reply, reply)
	}
	v, ok := items[i].(string)
	if !ok || v == "" {
		return "", fmt.Errorf("redisstore: malformed string reply %T %v", items[i], items[i])
	}
	return v, nil
}

func validateOfferAttemptInput(in OfferAttemptInput) (int64, error) {
	if in.JobID == "" || in.Isolation == "" || in.EstimatedUnits < 1 || in.AcceptTTL < time.Millisecond || in.Resources.CPUMillis < 1 || in.Resources.MemoryBytes < 1 {
		return 0, ErrBadInput
	}
	disk := int64(0)
	if in.Resources.DiskBytes != nil {
		if *in.Resources.DiskBytes < 0 {
			return 0, ErrBadInput
		}
		disk = *in.Resources.DiskBytes
	}
	for _, capability := range in.RequiredCapabilities {
		if capability == "" {
			return 0, ErrBadInput
		}
	}
	return disk, nil
}

func parseOfferedAttempt(reply any) (OfferedAttempt, error) {
	var zero OfferedAttempt
	systemID, err := stringAt(reply, 0)
	if err != nil {
		return zero, err
	}
	fence, err := int64At(reply, 1)
	if err != nil {
		return zero, err
	}
	expires, err := int64At(reply, 2)
	if err != nil {
		return zero, err
	}
	return OfferedAttempt{SystemID: systemID, FenceToken: fence, LeaseExpiresAtMs: expires}, nil
}

// OfferAttempt atomically validates current system admission, initializes the
// accept lease/fence, reserves one capacity slot, and creates or replays the
// offered attempt in one pool-slot compare-and-act mutation.
func (s *Store) OfferAttempt(ctx context.Context, in OfferAttemptInput, pin Pin) (OfferedAttempt, error) {
	var zero OfferedAttempt
	disk, err := validateOfferAttemptInput(in)
	if err != nil {
		return zero, err
	}
	ctr, sys, att, leases, err := poolKeys(in.PoolID, in.SystemID, in.AttemptID)
	if err != nil {
		return zero, err
	}
	args := make([]any, 0, 13+len(in.RequiredCapabilities))
	args = append(args, s.nowMs(), in.AcceptTTL.Milliseconds(), in.SystemID, in.AttemptID, in.JobID, string(in.HandoffMode), in.Isolation, in.EstimatedUnits, in.Resources.CPUMillis, in.Resources.MemoryBytes, disk, len(in.RequiredCapabilities))
	for _, capability := range in.RequiredCapabilities {
		args = append(args, capability)
	}
	args = append(args, in.BudgetID)
	reply, err := s.pin.Run(ctx, OfferAttempt, []string{ctr, sys, att, leases}, args, pin)
	if err != nil {
		return zero, translate(err)
	}
	return parseOfferedAttempt(reply)
}

// ClaimAttempt leases an offered attempt to an online system and
// returns its fence token and lease expiry (ms).
func (s *Store) ClaimAttempt(ctx context.Context, poolID, sysID, attemptID string, leaseTTL time.Duration, pin Pin) (int64, int64, error) {
	if leaseTTL < time.Millisecond {
		return 0, 0, ErrBadInput
	}
	ctr, sys, att, leases, err := poolKeys(poolID, sysID, attemptID)
	if err != nil {
		return 0, 0, err
	}
	reply, err := s.pin.Run(ctx, ClaimAttempt,
		[]string{ctr, sys, att, leases},
		[]any{s.nowMs(), leaseTTL.Milliseconds(), sysID, attemptID},
		pin)
	if err != nil {
		return 0, 0, err
	}
	fence, err := int64At(reply, 0)
	if err != nil {
		return 0, 0, err
	}
	exp, err := int64At(reply, 1)
	if err != nil {
		return 0, 0, err
	}
	return fence, exp, nil
}

// RenewLease extends a held lease (fence-checked, online system) and marks the
// attempt running; returns the new lease expiry (ms).
func (s *Store) RenewLease(ctx context.Context, poolID, sysID, attemptID string, fence int64, leaseTTL time.Duration, pin Pin) (int64, error) {
	if leaseTTL < time.Millisecond {
		return 0, ErrBadInput
	}
	_, sys, att, leases, err := poolKeys(poolID, sysID, attemptID)
	if err != nil {
		return 0, err
	}
	reply, err := s.pin.Run(ctx, RenewLease,
		[]string{sys, att, leases},
		[]any{s.nowMs(), leaseTTL.Milliseconds(), fence, sysID, attemptID},
		pin)
	if err != nil {
		return 0, err
	}
	return int64At(reply, 0)
}

// ProjectHeartbeat writes live node capacity through the same pinned script
// boundary as lease mutations, so WAITAOF covers the acknowledged heartbeat.
func (s *Store) ProjectHeartbeat(ctx context.Context, poolID, sysID string, status domain.SystemStatus, availableSlots int64, resources domain.Resources, pin Pin) error {
	if availableSlots < 0 || resources.CPUMillis < 1 || resources.MemoryBytes < 1 || status == "" {
		return ErrBadInput
	}
	sys, err := PoolSystemKey(poolID, sysID)
	if err != nil {
		return err
	}
	disk := ""
	if resources.DiskBytes != nil {
		if *resources.DiskBytes < 1 {
			return ErrBadInput
		}
		disk = strconv.FormatInt(*resources.DiskBytes, 10)
	}
	_, err = s.pin.Run(ctx, HeartbeatSystem, []string{sys}, []any{
		string(status), availableSlots, resources.CPUMillis, resources.MemoryBytes, s.nowMs(), disk,
	}, pin)
	return err
}

// AppendAttemptLogs atomically validates holder, fence, mutable state, and
// lease expiry before writing monotonically keyed log fields in the same slot.
func (s *Store) AppendAttemptLogs(ctx context.Context, poolID, sysID, attemptID string, fence, offset int64, messages []string, maxTotal int64, retention time.Duration, pin Pin) error {
	if fence < 1 || offset < 0 || len(messages) == 0 || maxTotal < 1 || retention < time.Millisecond {
		return ErrBadInput
	}
	_, sys, att, _, err := poolKeys(poolID, sysID, attemptID)
	if err != nil {
		return err
	}
	args := make([]any, 0, len(messages)+6)
	args = append(args, s.nowMs(), strconv.FormatInt(fence, 10), sysID, attemptID, offset, len(messages), maxTotal, retention.Milliseconds())
	for _, msg := range messages {
		args = append(args, msg)
	}
	_, err = s.pin.Run(ctx, AppendAttemptLogs, []string{sys, att, att + ":logs"}, args, pin)
	return translate(err)
}

// CompleteAttempt settles a held lease into a terminal outcome (fence-checked)
// and atomically records measured usage plus the same-slot settlement intent.
func (s *Store) CompleteAttempt(ctx context.Context, poolID, sysID, attemptID string, fence int64, outcome Outcome, outcomeClass domain.OutcomeClass, reason string, measuredUsage int64, pin Pin) error {
	if measuredUsage < 0 || measuredUsage > 1<<53-1 || !outcomeClass.Valid() {
		return ErrBadInput
	}
	if (outcome == OutcomeSucceeded || outcome == OutcomeFailed || outcome == OutcomeCancelled) && string(outcomeClass.TerminalAttemptState()) != string(outcome) {
		return ErrOutcomeClassMismatch
	}
	ctr, sys, att, leases, err := poolKeys(poolID, sysID, attemptID)
	if err != nil {
		return err
	}
	settle, err := PoolSettlementKey(poolID)
	if err != nil {
		return err
	}
	_, err = s.pin.Run(ctx, CompleteAttempt,
		[]string{ctr, att, leases, sys, settle},
		[]any{s.nowMs(), fence, sysID, attemptID, string(outcome), reason, measuredUsage, string(outcomeClass)},
		pin)
	return translate(err)
}

// PendingAttemptSettlements reads up to batch due completion-settlement intents in
// due-time order. Settlement itself stays idempotent in the budget slot.
func (s *Store) PendingAttemptSettlements(ctx context.Context, poolID string, batch int) ([]string, error) {
	if batch < 1 {
		return nil, ErrBadInput
	}
	key, err := PoolSettlementKey(poolID)
	if err != nil {
		return nil, err
	}
	return s.pin.RangeByScore(ctx, key, s.nowMs(), batch)
}

// AckAttemptSettlement removes a settlement intent after the budget mutation
// either succeeded idempotently or is proven unnecessary. A lost ack only
// causes a harmless idempotent retry on the next pass.
func (s *Store) AckAttemptSettlement(ctx context.Context, poolID, attemptID string) error {
	key, err := PoolSettlementKey(poolID)
	if err != nil {
		return err
	}
	if err := checkID("attempt", attemptID); err != nil {
		return err
	}
	_, err = s.pin.Run(ctx, AckAttemptSettlement, []string{key}, []any{attemptID}, Pin{})
	return err
}

// RetryAttemptSettlement defers a failed settlement intent without recreating
// it if a concurrent pass already acknowledged it.
func (s *Store) RetryAttemptSettlement(ctx context.Context, poolID, attemptID string, retryAtMs int64, pin Pin) error {
	key, err := PoolSettlementKey(poolID)
	if err != nil {
		return err
	}
	if err := checkID("attempt", attemptID); err != nil {
		return err
	}
	if retryAtMs < 0 || retryAtMs > 1<<53-1 {
		return ErrBadInput
	}
	_, err = s.pin.Run(ctx, RetryAttemptSettlement, []string{key}, []any{attemptID, retryAtMs}, pin)
	return err
}

// ReapExpiredLeases fences off leases expired at the clock's now and returns
// the reconciled attempt ids. It reads up to batch expired members first and
// declares each attempt key to the script, which re-checks every lease before
// acting because a holder may renew or complete between the read and the write.
// A member the attempt-id grammar rejects has no key to declare; it is passed
// after the candidates and only dropped from the lease zset, so one bad member
// cannot block the oldest-first read for every later lease in the pool.
func (s *Store) ReapExpiredLeases(ctx context.Context, poolID string, batch int, pin Pin) ([]string, error) {
	if batch < 1 {
		return nil, ErrBadInput
	}
	ctr, err := PoolCtrKey(poolID)
	if err != nil {
		return nil, err
	}
	leases, err := PoolLeasesKey(poolID)
	if err != nil {
		return nil, err
	}
	settle, err := PoolSettlementKey(poolID)
	if err != nil {
		return nil, err
	}
	now := s.nowMs()
	expired, err := s.pin.RangeByScore(ctx, leases, now, batch)
	if err != nil {
		return nil, err
	}
	if len(expired) == 0 {
		return []string{}, nil
	}
	keys := make([]string, 0, len(expired)+3)
	keys = append(keys, ctr, leases, settle)
	args := make([]any, 0, len(expired)+1)
	args = append(args, now)
	var unaddressable []any
	for _, aid := range expired {
		// poolID is already validated, so only the member's id can fail here.
		att, err := PoolAttemptKey(poolID, aid)
		if err != nil {
			unaddressable = append(unaddressable, aid)
			continue
		}
		keys = append(keys, att)
		args = append(args, aid)
	}
	args = append(args, unaddressable...)
	reply, err := s.pin.Run(ctx, ReapExpiredLeases, keys, args, pin)
	if err != nil {
		return nil, err
	}
	items, ok := reply.([]interface{})
	if !ok {
		return nil, fmt.Errorf("redisstore: malformed reap reply %T", reply)
	}
	reaped := make([]string, 0, len(items))
	for _, item := range items {
		aid, ok := item.(string)
		if !ok {
			return nil, fmt.Errorf("redisstore: non-string attempt id %T", item)
		}
		reaped = append(reaped, aid)
	}
	return reaped, nil
}

// BudgetReserve reserves est units for resvID, returning the new reserved
// total and the remaining spendable units.
func (s *Store) BudgetReserve(ctx context.Context, budgetID, resvID string, est int64, resvTTL time.Duration, pin Pin) (int64, int64, error) {
	if est < 1 || est > 1<<53-1 {
		return 0, 0, ErrBadEstimate
	}
	if resvID == "" || resvTTL < time.Millisecond {
		return 0, 0, ErrBadInput
	}
	keys, err := budgetKeys(budgetID)
	if err != nil {
		return 0, 0, err
	}
	reply, err := s.pin.Run(ctx, BudgetReserve,
		keys[:],
		[]any{s.nowMs(), resvTTL.Milliseconds(), resvID, est},
		pin)
	if err != nil {
		return 0, 0, err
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

// BudgetRelease idempotently releases a reservation; reports whether one was
// actually released.
func (s *Store) BudgetRelease(ctx context.Context, budgetID, resvID string, pin Pin) (bool, error) {
	if resvID == "" {
		return false, ErrBadInput
	}
	keys, err := budgetKeys(budgetID)
	if err != nil {
		return false, err
	}
	reply, err := s.pin.Run(ctx, BudgetRelease, keys[:3], []any{resvID}, pin)
	if err != nil {
		return false, err
	}
	released, err := int64Reply(reply)
	return released == 1, err
}

// BudgetSettle settles resvID at actual cost. applied is false when the settle
// was already recorded (idempotent replay); spent carries the new total.
func (s *Store) BudgetSettle(ctx context.Context, budgetID, resvID string, actual int64, pin Pin) (bool, int64, error) {
	if actual < 0 || actual > 1<<53-1 {
		return false, 0, ErrBadActual
	}
	if resvID == "" {
		return false, 0, ErrBadInput
	}
	keys, err := budgetKeys(budgetID)
	if err != nil {
		return false, 0, err
	}
	reply, err := s.pin.Run(ctx, BudgetSettle, keys[:4], []any{resvID, actual}, pin)
	if err != nil {
		return false, 0, err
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

// ReapExpiredReservations releases reservations expired at the clock's now and
// returns how many were released.
func (s *Store) ReapExpiredReservations(ctx context.Context, budgetID string, batch int, pin Pin) (int64, error) {
	if batch < 1 {
		return 0, ErrBadInput
	}
	keys, err := budgetKeys(budgetID)
	if err != nil {
		return 0, err
	}
	reply, err := s.pin.Run(ctx, ReapExpiredReservations, keys[:3], []any{s.nowMs(), batch}, pin)
	if err != nil {
		return 0, err
	}
	return int64Reply(reply)
}

func poolKeys(poolID, sysID, attemptID string) (ctr, sys, att, leases string, err error) {
	if ctr, err = PoolCtrKey(poolID); err != nil {
		return "", "", "", "", err
	}
	if sys, err = PoolSystemKey(poolID, sysID); err != nil {
		return "", "", "", "", err
	}
	if att, err = PoolAttemptKey(poolID, attemptID); err != nil {
		return "", "", "", "", err
	}
	if leases, err = PoolLeasesKey(poolID); err != nil {
		return "", "", "", "", err
	}
	return ctr, sys, att, leases, nil
}

func budgetKeys(budgetID string) ([4]string, error) {
	var keys [4]string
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
	keys[3], err = BudgetSettledKey(budgetID)
	return keys, err
}
