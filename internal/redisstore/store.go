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

// NowMs exposes the same store clock used inside every lease script so callers
// can coordinate a deadline across pool and budget slots without a second clock.
func (s *Store) NowMs() int64 { return s.nowMs() }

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
	AcceptDeadlineMs     int64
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
	if in.JobID == "" || in.Isolation == "" || in.EstimatedUnits < 1 || in.AcceptTTL < time.Millisecond || in.Resources.CPUMillis < 1 || in.Resources.MemoryBytes < 1 || in.AcceptDeadlineMs < 0 {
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
	offers, err := PoolSystemOffersKey(in.PoolID, in.SystemID)
	if err != nil {
		return zero, err
	}
	now := s.nowMs()
	leaseExpiresAt := in.AcceptDeadlineMs
	if leaseExpiresAt == 0 {
		leaseExpiresAt = now + in.AcceptTTL.Milliseconds()
	}
	args := make([]any, 0, 13+len(in.RequiredCapabilities))
	args = append(args, now, leaseExpiresAt, in.SystemID, in.AttemptID, in.JobID, string(in.HandoffMode), in.Isolation, in.EstimatedUnits, in.Resources.CPUMillis, in.Resources.MemoryBytes, disk, len(in.RequiredCapabilities))
	for _, capability := range in.RequiredCapabilities {
		args = append(args, capability)
	}
	args = append(args, in.BudgetID)
	reply, err := s.pin.Run(ctx, OfferAttempt, []string{ctr, sys, att, leases, offers}, args, pin)
	if err != nil {
		return zero, translate(err)
	}
	return parseOfferedAttempt(reply)
}

// ClaimAttempt leases an offered attempt to an online system and
// returns its fence token and lease expiry (ms).
func (s *Store) ClaimAttempt(ctx context.Context, poolID, sysID, attemptID string, leaseTTL time.Duration, pin Pin) (int64, int64, error) {
	return s.claimAttempt(ctx, poolID, sysID, attemptID, leaseTTL, "", pin)
}

// ClaimAttemptWithRecovery can replay the same still-live claim after a pool
// write succeeded but the cross-slot reservation update did not. claimRequest
// must be stable across retries of that one logical request.
func (s *Store) ClaimAttemptWithRecovery(ctx context.Context, poolID, sysID, attemptID string, leaseTTL time.Duration, claimRequest string, pin Pin) (int64, int64, error) {
	if claimRequest == "" {
		return 0, 0, ErrBadInput
	}
	return s.claimAttempt(ctx, poolID, sysID, attemptID, leaseTTL, claimRequest, pin)
}

func (s *Store) claimAttempt(ctx context.Context, poolID, sysID, attemptID string, leaseTTL time.Duration, claimRequest string, pin Pin) (int64, int64, error) {
	leaseExpiresAt, err := s.LeaseExpiryMs(leaseTTL)
	if err != nil {
		return 0, 0, err
	}
	return s.ClaimAttemptWithRecoveryAt(ctx, poolID, sysID, attemptID, leaseExpiresAt, claimRequest, pin)
}

// LeaseExpiryMs converts a policy TTL to the store clock deadline that a
// coordinated cross-slot budget protection and pool mutation must share.
func (s *Store) LeaseExpiryMs(leaseTTL time.Duration) (int64, error) {
	if leaseTTL < time.Millisecond {
		return 0, ErrBadInput
	}
	now := s.nowMs()
	ttl := leaseTTL.Milliseconds()
	if ttl > (1<<53-1)-now {
		return 0, ErrBadInput
	}
	return now + ttl, nil
}

// ClaimAttemptWithRecoveryAt is ClaimAttemptWithRecovery at a caller-owned
// exact deadline. The same deadline must first be installed in the budget slot.
func (s *Store) ClaimAttemptWithRecoveryAt(ctx context.Context, poolID, sysID, attemptID string, leaseExpiresAt int64, claimRequest string, pin Pin) (int64, int64, error) {
	if leaseExpiresAt < 1 {
		return 0, 0, ErrBadInput
	}
	ctr, sys, att, leases, err := poolKeys(poolID, sysID, attemptID)
	if err != nil {
		return 0, 0, err
	}
	actions, err := PoolBudgetActionsKey(poolID)
	if err != nil {
		return 0, 0, err
	}
	offers, err := PoolSystemOffersKey(poolID, sysID)
	if err != nil {
		return 0, 0, err
	}
	reply, err := s.pin.Run(ctx, ClaimAttempt,
		[]string{ctr, sys, att, leases, actions, offers},
		[]any{s.nowMs(), leaseExpiresAt, sysID, attemptID, claimRequest},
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
	leaseExpiresAt, err := s.LeaseExpiryMs(leaseTTL)
	if err != nil {
		return 0, err
	}
	return s.RenewLeaseAt(ctx, poolID, sysID, attemptID, fence, leaseExpiresAt, pin)
}

// RenewLeaseAt renews at the exact deadline already protected in the budget slot.
func (s *Store) RenewLeaseAt(ctx context.Context, poolID, sysID, attemptID string, fence int64, leaseExpiresAt int64, pin Pin) (int64, error) {
	if leaseExpiresAt < 1 {
		return 0, ErrBadInput
	}
	_, sys, att, leases, err := poolKeys(poolID, sysID, attemptID)
	if err != nil {
		return 0, err
	}
	actions, err := PoolBudgetActionsKey(poolID)
	if err != nil {
		return 0, err
	}
	reply, err := s.pin.Run(ctx, RenewLease,
		[]string{sys, att, leases, actions},
		[]any{s.nowMs(), leaseExpiresAt, fence, sysID, attemptID},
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

// CancelOfferedAttempt atomically cancels a never-claimed offer owned by the
// exact job. It returns the state after the atomic decision: terminal states
// are convergent facts, while claimed/running/reconciling are returned
// unchanged so the caller can fail closed instead of fabricating usage.
func (s *Store) CancelOfferedAttempt(ctx context.Context, poolID, sysID, attemptID, jobID string, pin Pin) (string, error) {
	ctr, err := PoolCtrKey(poolID)
	if err != nil {
		return "", err
	}
	att, err := PoolAttemptKey(poolID, attemptID)
	if err != nil {
		return "", err
	}
	leases, err := PoolLeasesKey(poolID)
	if err != nil {
		return "", err
	}
	actions, err := PoolBudgetActionsKey(poolID)
	if err != nil {
		return "", err
	}
	cancelActions, err := PoolCancelActionsKey(poolID)
	if err != nil {
		return "", err
	}
	offers, err := PoolSystemOffersKey(poolID, sysID)
	if err != nil {
		return "", err
	}
	if err := checkID("job", jobID); err != nil {
		return "", err
	}
	reply, err := s.pin.Run(ctx, CancelOfferedAttempt, []string{ctr, att, leases, actions, cancelActions, offers}, []any{s.nowMs(), attemptID, jobID, sysID}, pin)
	if err != nil {
		return "", translate(err)
	}
	state, ok := reply.(string)
	if !ok || state == "" {
		return "", fmt.Errorf("redisstore: malformed cancel reply %T %v", reply, reply)
	}
	return state, nil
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
	reply, err := s.pin.Run(ctx, RequestAttemptCancellation, []string{ctr, att, cancelActions}, []any{s.nowMs(), attemptID, jobID, mode}, pin)
	if err != nil {
		return "", translate(err)
	}
	state, ok := reply.(string)
	if !ok || state == "" {
		return "", fmt.Errorf("redisstore: malformed cancellation request reply %T %v", reply, reply)
	}
	return state, nil
}

// CompleteAttempt settles a held lease into a terminal outcome (fence-checked)
// and atomically records measured usage plus the same-slot settlement intent.
func (s *Store) CompleteAttempt(ctx context.Context, poolID, sysID, attemptID string, fence int64, outcome Outcome, outcomeClass domain.OutcomeClass, reason string, executorDigest string, measuredUsage int64, pin Pin) error {
	return s.completeAttempt(ctx, poolID, sysID, attemptID, fence, outcome, outcomeClass, reason, executorDigest, measuredUsage, nil, nil, nil, pin)
}

// CompleteAttemptWithLegacyBudget records the resolved Job budget only if the
// attempt has no dispatch snapshot. An empty budget ID means no budget.
func (s *Store) CompleteAttemptWithLegacyBudget(ctx context.Context, poolID, sysID, attemptID string, fence int64, outcome Outcome, outcomeClass domain.OutcomeClass, reason string, executorDigest string, measuredUsage int64, budgetID string, pin Pin) error {
	return s.completeAttempt(ctx, poolID, sysID, attemptID, fence, outcome, outcomeClass, reason, executorDigest, measuredUsage, nil, nil, &budgetID, pin)
}

// CompleteAttemptWithLegacyBudgetAndDuration additionally records exact
// wall-clock duration evidence when the caller has impact-derived timing.
func (s *Store) CompleteAttemptWithLegacyBudgetAndDuration(ctx context.Context, poolID, sysID, attemptID string, fence int64, outcome Outcome, outcomeClass domain.OutcomeClass, reason string, executorDigest string, measuredUsage int64, measuredDurationMS *int64, budgetID string, pin Pin) error {
	return s.completeAttempt(ctx, poolID, sysID, attemptID, fence, outcome, outcomeClass, reason, executorDigest, measuredUsage, measuredDurationMS, nil, &budgetID, pin)
}

// CompleteAttemptWithLegacyBudgetEvidence additionally records exact terminal
// log-completeness evidence when the caller can attest it.
func (s *Store) CompleteAttemptWithLegacyBudgetEvidence(ctx context.Context, poolID, sysID, attemptID string, fence int64, outcome Outcome, outcomeClass domain.OutcomeClass, reason string, executorDigest string, measuredUsage int64, measuredDurationMS *int64, logComplete *bool, budgetID string, pin Pin) error {
	return s.completeAttempt(ctx, poolID, sysID, attemptID, fence, outcome, outcomeClass, reason, executorDigest, measuredUsage, measuredDurationMS, logComplete, &budgetID, pin)
}

func validateCompletionEvidence(measuredUsage int64, measuredDurationMS *int64, outcome Outcome, outcomeClass domain.OutcomeClass, executorDigest string, legacyBudgetID *string) error {
	if measuredUsage < 0 || measuredUsage > 1<<53-1 || !outcomeClass.Valid() {
		return ErrBadInput
	}
	if measuredDurationMS != nil && (*measuredDurationMS < 0 || *measuredDurationMS > 1<<53-1) {
		return ErrBadInput
	}
	if executorDigest != "" && !domain.ValidSHA256Digest(executorDigest) {
		return ErrBadInput
	}
	if (outcome == OutcomeSucceeded || outcome == OutcomeFailed || outcome == OutcomeCancelled) && string(outcomeClass.TerminalAttemptState()) != string(outcome) {
		return ErrOutcomeClassMismatch
	}
	if legacyBudgetID != nil && *legacyBudgetID != "" {
		return checkID("budget", *legacyBudgetID)
	}
	return nil
}

func (s *Store) completeAttempt(ctx context.Context, poolID, sysID, attemptID string, fence int64, outcome Outcome, outcomeClass domain.OutcomeClass, reason string, executorDigest string, measuredUsage int64, measuredDurationMS *int64, logComplete *bool, legacyBudgetID *string, pin Pin) error {
	if err := validateCompletionEvidence(measuredUsage, measuredDurationMS, outcome, outcomeClass, executorDigest, legacyBudgetID); err != nil {
		return err
	}
	ctr, sys, att, leases, err := poolKeys(poolID, sysID, attemptID)
	if err != nil {
		return err
	}
	actions, err := PoolBudgetActionsKey(poolID)
	if err != nil {
		return err
	}
	cancelActions, err := PoolCancelActionsKey(poolID)
	if err != nil {
		return err
	}
	legacyBudget := ""
	if legacyBudgetID != nil {
		legacyBudget = *legacyBudgetID
	}
	measuredDuration := ""
	if measuredDurationMS != nil {
		measuredDuration = strconv.FormatInt(*measuredDurationMS, 10)
	}
	logCompleteRaw := ""
	if logComplete != nil {
		logCompleteRaw = strconv.FormatBool(*logComplete)
	}
	_, err = s.pin.Run(ctx, CompleteAttempt,
		[]string{ctr, att, leases, sys, actions, cancelActions},
		[]any{s.nowMs(), fence, sysID, attemptID, string(outcome), reason, measuredUsage, string(outcomeClass), legacyBudget, executorDigest, measuredDuration, logCompleteRaw},
		pin)
	return translate(err)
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
	now := s.nowMs()
	expired, err := s.pin.RangeByScore(ctx, leases, now, batch)
	if err != nil {
		return nil, err
	}
	if len(expired) == 0 {
		return []string{}, nil
	}
	actions, err := PoolBudgetActionsKey(poolID)
	if err != nil {
		return nil, err
	}
	keys := make([]string, 0, len(expired)+3)
	keys = append(keys, ctr, leases, actions)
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

// ProtectBudgetReservation monotonically extends the authoritative pending or
// active expiry without changing ownership state. A missing or settled
// reservation fails closed before the corresponding pool mutation is attempted.
func (s *Store) ProtectBudgetReservation(ctx context.Context, budgetID, resvID string, expiresAtMs int64, pin Pin) (int64, error) {
	if resvID == "" || expiresAtMs < 1 {
		return 0, ErrBadInput
	}
	keys, err := budgetKeys(budgetID)
	if err != nil {
		return 0, err
	}
	reply, err := s.pin.Run(ctx, BudgetProtectReservation, keys[:], []any{resvID, expiresAtMs, s.nowMs()}, pin)
	if err != nil {
		return 0, err
	}
	return int64Reply(reply)
}

// ExtendBudgetReservation monotonically extends a live reservation expiry.
// Settled or missing reservations fail closed; an already-later expiry is kept.
func (s *Store) ExtendBudgetReservation(ctx context.Context, budgetID, resvID string, expiresAtMs int64, pin Pin) (int64, error) {
	if resvID == "" || expiresAtMs < 1 {
		return 0, ErrBadInput
	}
	keys, err := budgetKeys(budgetID)
	if err != nil {
		return 0, err
	}
	reply, err := s.pin.Run(ctx, BudgetExtendReservation, keys[:], []any{resvID, expiresAtMs, s.nowMs()}, pin)
	if err != nil {
		return 0, err
	}
	return int64Reply(reply)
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
	reply, err := s.pin.Run(ctx, BudgetRelease, keys[:], []any{resvID}, pin)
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
	reply, err := s.pin.Run(ctx, BudgetSettle, keys[:], []any{resvID, actual}, pin)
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
