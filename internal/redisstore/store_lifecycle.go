package redisstore

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore/cachetelemetry"
)

const maxCacheTelemetryJSONBytes = 4096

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
	sysLeases, err := PoolSystemLeasesKey(poolID, sysID)
	if err != nil {
		return "", err
	}
	if err := checkID("job", jobID); err != nil {
		return "", err
	}
	reply, err := s.pin.Run(ctx, CancelOfferedAttempt, []string{ctr, att, leases, actions, cancelActions, offers, sysLeases}, []any{s.nowMs(), attemptID, jobID, sysID}, pin)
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
	state, err := s.attemptCancellationMode(ctx, poolID, attemptID, jobID, "active", pin)
	if err != nil {
		return "", err
	}
	if pub := s.push.Get(); pub != nil {
		switch domain.AttemptState(state) {
		case domain.AttemptOffered, domain.AttemptClaimed, domain.AttemptRunning, domain.AttemptReconciling:
			if sysID := lookupAttemptSystemBestEffort(ctx, s.pin, poolID, attemptID); sysID != "" {
				publishNodeSignalBestEffort(ctx, pub, NodePushSignal{
					Type:      "cancel",
					PoolID:    poolID,
					SystemID:  sysID,
					AttemptID: attemptID,
					JobID:     jobID,
				})
			}
		default:
			// Terminal or unknown attempt states do not require live cancel push delivery.
		}
	}
	return state, nil
}

func (s *Store) attemptCancellationMode(ctx context.Context, poolID, attemptID, jobID, mode string, pin Pin) (string, error) {
	base, err := PoolBase(poolID)
	if err != nil {
		return "", err
	}
	if err := checkID("attempt", attemptID); err != nil {
		return "", err
	}
	if err := checkID("job", jobID); err != nil {
		return "", err
	}
	ctr := base + ":ctr"
	att := base + ":att:" + attemptID
	cancelActions := base + ":cancel_actions"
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

// CompleteAttemptWithLegacyBudgetEvidence additionally records exact terminal
// log-completeness evidence when the caller can attest it.
func (s *Store) CompleteAttemptWithLegacyBudgetEvidence(ctx context.Context, poolID, sysID, attemptID string, fence int64, outcome Outcome, outcomeClass domain.OutcomeClass, reason string, executorDigest string, measuredUsage int64, measuredDurationMS *int64, logComplete *bool, budgetID string, pin Pin) error {
	return s.completeAttempt(ctx, poolID, sysID, attemptID, fence, outcome, outcomeClass, reason, executorDigest, measuredUsage, measuredDurationMS, logComplete, "", "", "", "", &budgetID, pin)
}

// CompleteAttemptWithEvidence atomically settles an attempt and persists optional
// outputs, cache telemetry, step summary, and annotations in the same Lua transition.
func CompleteAttemptWithEvidence(ctx context.Context, s *Store, poolID, sysID, attemptID string, fence int64, outcome Outcome, outcomeClass domain.OutcomeClass, reason, executorDigest string, measuredUsage int64, measuredDurationMS *int64, logComplete *bool, outputsJSON, cacheTelemetryJSON, summary, annotationsJSON, budgetID string, pin Pin) error {
	return s.completeAttempt(ctx, poolID, sysID, attemptID, fence, outcome, outcomeClass, reason, executorDigest, measuredUsage, measuredDurationMS, logComplete, outputsJSON, cacheTelemetryJSON, summary, annotationsJSON, &budgetID, pin)
}

func validateCompletionEvidence(measuredUsage int64, measuredDurationMS *int64, outcome Outcome, outcomeClass domain.OutcomeClass, executorDigest string, legacyBudgetID *string) error {
	if measuredUsage < 0 || measuredUsage > 1<<53-1 || !outcomeClass.Valid() ||
		(measuredDurationMS != nil && (*measuredDurationMS < 0 || *measuredDurationMS > 1<<53-1)) ||
		(executorDigest != "" && !domain.ValidSHA256Digest(executorDigest)) {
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

func (s *Store) completeAttempt(ctx context.Context, poolID, sysID, attemptID string, fence int64, outcome Outcome, outcomeClass domain.OutcomeClass, reason string, executorDigest string, measuredUsage int64, measuredDurationMS *int64, logComplete *bool, outputsJSON, cacheTelemetryJSON, summary, annotationsJSON string, legacyBudgetID *string, pin Pin) error {
	if err := validateCompletionEvidence(measuredUsage, measuredDurationMS, outcome, outcomeClass, executorDigest, legacyBudgetID); err != nil {
		return err
	}
	if err := cachetelemetry.ValidateJSON(cacheTelemetryJSON, maxCacheTelemetryJSONBytes, ErrBadInput); err != nil {
		return err
	}
	ctr, sys, att, leases, err := poolKeys(poolID, sysID, attemptID)
	actions, errA := PoolBudgetActionsKey(poolID)
	cancelActions, errC := PoolCancelActionsKey(poolID)
	sysLeases, errS := PoolSystemLeasesKey(poolID, sysID)
	if err = cmp.Or(err, errA, errC, errS); err != nil {
		return err
	}
	legacyBudget, measuredDuration, logCompleteRaw := "", "", ""
	if legacyBudgetID != nil {
		legacyBudget = *legacyBudgetID
	}
	if measuredDurationMS != nil {
		measuredDuration = strconv.FormatInt(*measuredDurationMS, 10)
	}
	if logComplete != nil {
		logCompleteRaw = strconv.FormatBool(*logComplete)
	}
	_, err = s.pin.Run(ctx, CompleteAttempt,
		[]string{ctr, att, leases, sys, actions, cancelActions, sysLeases},
		[]any{s.nowMs(), fence, sysID, attemptID, string(outcome), reason, measuredUsage, string(outcomeClass), legacyBudget, executorDigest, measuredDuration, logCompleteRaw, outputsJSON, cacheTelemetryJSON, summary, annotationsJSON},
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
	validAttemptKeys := make([]string, 0, len(expired))
	validAttemptIDs := make([]any, 0, len(expired))
	var unaddressable []any
	for _, aid := range expired {
		// poolID is already validated, so only the member's id can fail here.
		att, err := PoolAttemptKey(poolID, aid)
		if err != nil {
			unaddressable = append(unaddressable, aid)
			continue
		}
		validAttemptKeys = append(validAttemptKeys, att)
		validAttemptIDs = append(validAttemptIDs, aid)
	}
	keys = append(keys, validAttemptKeys...)
	sysIDs := s.lookupExpiredAttemptSystems(ctx, leases, validAttemptKeys)
	sysArgs := make([]any, 0, len(sysIDs))
	for _, sid := range sysIDs {
		sysLeasesKey, keyErr := PoolSystemLeasesKey(poolID, sid)
		if keyErr != nil {
			continue
		}
		keys = append(keys, sysLeasesKey)
		sysArgs = append(sysArgs, sid)
	}
	args := make([]any, 0, 2+len(validAttemptIDs)+len(sysArgs)+len(unaddressable))
	args = append(args, now, len(validAttemptIDs))
	args = append(args, validAttemptIDs...)
	args = append(args, sysArgs...)
	args = append(args, unaddressable...)
	reply, err := s.pin.Run(ctx, ReapExpiredLeases, keys, args, pin)
	if err != nil {
		return nil, err
	}
	items, ok := reply.([]any)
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

// ReapExpiredReservations releases reservations expired at the clock's now and
// returns how many were released. It probes {bud:<bid>}:resv_exp read-only
// first so idle budgets avoid pinned EVALSHA and WAITAOF fsyncs.
func (s *Store) ReapExpiredReservations(ctx context.Context, budgetID string, batch int, pin Pin) (int64, error) {
	if batch < 1 {
		return 0, ErrBadInput
	}
	if err := pin.Validate(); err != nil {
		return 0, err
	}
	keys, err := budgetKeys(budgetID)
	if err != nil {
		return 0, err
	}
	now := s.nowMs()
	expired, err := s.pin.RangeByScore(ctx, keys[2], now, 1)
	if err != nil {
		return 0, err
	}
	if len(expired) == 0 {
		return 0, nil
	}
	reply, err := s.pin.Run(ctx, ReapExpiredReservations, keys[:3], []any{now, batch}, pin)
	if err != nil {
		return 0, err
	}
	return int64Reply(reply)
}

func (s *Store) lookupExpiredAttemptSystems(ctx context.Context, leasesKey string, attemptKeys []string) []string {
	if len(attemptKeys) == 0 {
		return nil
	}
	slots, ok := s.pin.(SlotClientProvider)
	if !ok || slots == nil {
		return nil
	}
	c, err := slots.Cmdable(ctx, leasesKey)
	if err != nil {
		return nil
	}
	pipe := c.Pipeline()
	cmds := make([]*redis.StringCmd, len(attemptKeys))
	for i, attKey := range attemptKeys {
		cmds[i] = pipe.HGet(ctx, attKey, "sys")
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil
	}
	seen := make(map[string]struct{}, len(attemptKeys))
	out := make([]string, 0, len(attemptKeys))
	for _, cmd := range cmds {
		sid, cmdErr := cmd.Result()
		if cmdErr != nil || sid == "" {
			continue
		}
		if _, dup := seen[sid]; dup {
			continue
		}
		seen[sid] = struct{}{}
		out = append(out, sid)
	}
	return out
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
