package nodeapi

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strconv"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// Keep the original scope, key and bytes together through replay, abort and
// commit. Unknown store failures must retain the pending key for recovery.
type attemptMutation struct {
	scope, key string
	raw        []byte
	poolID     string
	before     Attempt
}

func (s *attemptLifecycleService) beginAttemptMutation(ctx context.Context, m *attemptMutation, sysID, attemptID string, requireOnline bool) (redisstore.IdempotencyRecord, error) {
	rec, err := s.svc.beginIdem(ctx, m.scope, m.key, m.raw)
	if err != nil {
		return redisstore.IdempotencyRecord{}, err
	}
	replay := rec.Outcome == redisstore.IdemReplay
	sys, err := s.svc.systemAndPool(ctx, sysID)
	if err == nil && requireOnline && sys.Status != domain.SystemOnline {
		err = fmt.Errorf("%w: system is not online", ErrConflict)
	}
	if err == nil {
		m.poolID = sys.PoolID
		m.before, err = s.svc.readAttempt(ctx, m.poolID, attemptID)
	}
	if err != nil {
		if !replay {
			s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		}
		return redisstore.IdempotencyRecord{}, err
	}
	return rec, nil
}

// validateAttemptReplay authorizes a replay against the current holder and
// fence before exposing the stored response. Lease-establishing and
// lease-extending responses are additionally valid only while that lease is
// still live; terminal completion evidence may be replayed after the lease is
// gone because a successful terminal transition cannot be re-entered.
func validateAttemptHolderFence(before Attempt, sysID string, fence *int64) error {
	if before.SystemID != sysID {
		return translateLeaseErr(redisstore.ErrNotHolder)
	}
	if fence != nil && *fence != before.FenceToken {
		return translateLeaseErr(redisstore.ErrFenceMismatch)
	}
	return nil
}

func validateAttemptReplay(rec redisstore.IdempotencyRecord, before Attempt, sysID string, fence *int64, requireLiveLease bool, nowMs int64) error {
	var replayed Attempt
	if err := json.Unmarshal(rec.Body, &replayed); err != nil || replayed.ID != before.ID || replayed.SystemID != sysID {
		return ErrConflict
	}
	if err := validateAttemptHolderFence(before, sysID, fence); err != nil {
		return err
	}
	if before.FenceToken != replayed.FenceToken {
		return translateLeaseErr(redisstore.ErrFenceMismatch)
	}
	if requireLiveLease {
		switch {
		case before.State != domain.AttemptClaimed && before.State != domain.AttemptRunning:
			return translateLeaseErr(redisstore.ErrAttemptState)
		case before.LeaseExpiresAtMs <= nowMs:
			return translateLeaseErr(redisstore.ErrNoLease)
		}
	}
	return nil
}

func (s *attemptLifecycleService) commitAttemptMutation(ctx context.Context, m attemptMutation, att Attempt) (Attempt, int, []byte, error) {
	body, err := json.Marshal(att)
	if err != nil {
		return Attempt{}, 0, nil, err
	}
	if err := s.svc.commitIdem(ctx, m.scope, m.key, m.raw, 200, body); err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return Attempt{}, 0, nil, err
	}
	return att, 200, body, nil
}

func (s *attemptLifecycleService) ClaimLease(ctx context.Context, sysID, idemKey string, rawBody []byte, attemptID string) (Attempt, int, []byte, error) {
	if attemptID == "" {
		return Attempt{}, 0, nil, fmt.Errorf("%w: attempt_id is required", ErrUnprocessable)
	}
	m := attemptMutation{scope: "claim/" + sysID, key: idemKey, raw: rawBody}
	rec, err := s.svc.beginAttemptMutation(ctx, &m, sysID, attemptID, true)
	if err != nil {
		return Attempt{}, rec.StatusCode, rec.Body, err
	}
	if rec.Outcome == redisstore.IdemReplay {
		if err := validateAttemptReplay(rec, m.before, sysID, nil, true, s.svc.deps.Store.NowMs()); err != nil {
			return Attempt{}, 0, nil, err
		}
		return Attempt{}, rec.StatusCode, rec.Body, nil
	}
	before := m.before
	leaseExpiresAt, err := s.svc.deps.Store.LeaseExpiryMs(s.svc.cfg.RunningLeaseTTL)
	if err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return Attempt{}, 0, nil, err
	}
	if before.State == domain.AttemptOffered {
		var preflightErr error
		switch {
		case before.SystemID != "" && before.SystemID != sysID:
			preflightErr = redisstore.ErrNotHolder
		case before.LeaseExpiresAtMs <= s.svc.deps.Store.NowMs():
			preflightErr = redisstore.ErrNoLease
		}
		if preflightErr != nil {
			return Attempt{}, 0, nil, s.svc.translateLeaseFailure(ctx, m.scope, m.key, m.raw, preflightErr)
		}
		if err := s.svc.protectAttemptBudget(ctx, before, leaseExpiresAt); err != nil {
			s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
			return Attempt{}, 0, nil, translateLeaseErr(err)
		}
	}
	// Bind recovery to this exact request, not merely to the assigned system.
	claimRequest := hashRequest([]byte(hashRequest([]byte(idemKey)) + hashRequest(rawBody)))
	_, _, err = s.svc.deps.Store.ClaimAttemptWithRecoveryAt(ctx, m.poolID, sysID, attemptID, leaseExpiresAt, claimRequest, s.svc.cfg.WritePin)
	if err != nil {
		return Attempt{}, 0, nil, s.svc.translateLeaseFailure(ctx, m.scope, m.key, m.raw, err)
	}
	return s.svc.finishLeaseMutation(ctx, attemptID, m)
}

func (s *attemptLifecycleService) RenewLease(ctx context.Context, sysID, attemptID string, fence int64, idemKey string, rawBody []byte) (Attempt, int, []byte, error) {
	m := attemptMutation{scope: "renew/" + attemptID, key: idemKey, raw: rawBody}
	rec, err := s.svc.beginAttemptMutation(ctx, &m, sysID, attemptID, false)
	if err != nil {
		return Attempt{}, rec.StatusCode, rec.Body, err
	}
	if rec.Outcome == redisstore.IdemReplay {
		if err := validateAttemptReplay(rec, m.before, sysID, &fence, true, s.svc.deps.Store.NowMs()); err != nil {
			return Attempt{}, 0, nil, err
		}
		return Attempt{}, rec.StatusCode, rec.Body, nil
	}
	before := m.before
	var preflightErr error
	switch {
	case before.FenceToken != fence:
		preflightErr = redisstore.ErrFenceMismatch
	case before.SystemID != sysID:
		preflightErr = redisstore.ErrNotHolder
	case before.State != domain.AttemptClaimed && before.State != domain.AttemptRunning:
		preflightErr = redisstore.ErrAttemptState
	case before.LeaseExpiresAtMs <= s.svc.deps.Store.NowMs():
		preflightErr = redisstore.ErrNoLease
	}
	if preflightErr != nil {
		return Attempt{}, 0, nil, s.svc.translateLeaseFailure(ctx, m.scope, m.key, m.raw, preflightErr)
	}
	leaseExpiresAt, err := s.svc.deps.Store.LeaseExpiryMs(s.svc.cfg.RunningLeaseTTL)
	if err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return Attempt{}, 0, nil, err
	}
	if err := s.svc.protectAttemptBudget(ctx, before, leaseExpiresAt); err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return Attempt{}, 0, nil, translateLeaseErr(err)
	}
	_, err = s.svc.deps.Store.RenewLeaseAt(ctx, m.poolID, sysID, attemptID, fence, leaseExpiresAt, s.svc.cfg.WritePin)
	if err != nil {
		return Attempt{}, 0, nil, s.svc.translateLeaseFailure(ctx, m.scope, m.key, m.raw, err)
	}
	return s.svc.finishLeaseMutation(ctx, attemptID, m)
}

func (s *attemptLifecycleService) finishLeaseMutation(ctx context.Context, attemptID string, m attemptMutation) (Attempt, int, []byte, error) {
	att, err := s.svc.readAttempt(ctx, m.poolID, attemptID)
	if err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return Attempt{}, 0, nil, err
	}
	att.CancelRequested = &att.cancelRequested
	// Only a validated lease mutation can extend the budget reservation.
	if err := s.svc.extendAttemptBudget(ctx, att, att.LeaseExpiresAtMs); err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return Attempt{}, 0, nil, translateLeaseErr(err)
	}
	return s.svc.commitAttemptMutation(ctx, m, att)
}

func normalizeOutcomeClass(exitCode int64, raw string) (domain.OutcomeClass, error) {
	if raw == "" {
		if exitCode == 0 {
			return domain.OutcomeClassPassed, nil
		}
		return domain.OutcomeClassFailed, nil
	}
	class := domain.OutcomeClass(raw)
	if !class.Valid() {
		return "", fmt.Errorf("%w: outcome_class must be passed, failed, skipped, cancelled, superseded, timed_out, infra_error or missing_evidence", ErrUnprocessable)
	}
	if class == domain.OutcomeClassPassed && exitCode != 0 {
		return "", fmt.Errorf("%w: outcome_class passed requires exit_code 0", ErrUnprocessable)
	}
	return class, nil
}

func completionMeasuredUsage(before Attempt, measuredUsage *int64) (int64, error) {
	if measuredUsage == nil {
		return before.EstimatedUnits, nil
	}
	if *measuredUsage < 0 || *measuredUsage > 1<<53-1 {
		return 0, fmt.Errorf("%w: measured_usage must be between 0 and 9007199254740991", ErrUnprocessable)
	}
	return *measuredUsage, nil
}

func completionMeasuredDurationMS(measuredDurationMS *int64) (*int64, error) {
	if measuredDurationMS == nil {
		return nil, nil
	}
	if *measuredDurationMS < 0 || *measuredDurationMS > 1<<53-1 {
		return nil, fmt.Errorf("%w: measured_duration_ms must be between 0 and 9007199254740991", ErrUnprocessable)
	}
	return measuredDurationMS, nil
}

func (s *attemptLifecycleService) legacyCompletionBudget(ctx context.Context, before Attempt, sysID string, fence int64) (string, error) {
	if before.budgetID != nil || before.FenceToken != fence || before.SystemID != sysID {
		return "", nil
	}
	return s.svc.attemptBudgetID(ctx, before)
}

func (s *attemptLifecycleService) logDeferredSettlement(ctx context.Context, att Attempt, err error) {
	if err == nil {
		return
	}
	budgetID := ""
	if att.budgetID != nil {
		budgetID = *att.budgetID
	}
	s.svc.cfg.Logger.WarnContext(ctx, "attempt budget settlement deferred", "attempt_id", att.ID, "budget_id", budgetID, "error", err)
}

func (s *attemptLifecycleService) CompleteAttempt(ctx context.Context, sysID, attemptID string, fence int64, exitCode int64, measuredUsage *int64, idemKey string, rawBody []byte) (Attempt, int, []byte, error) {
	return s.svc.CompleteAttemptWithTelemetry(ctx, sysID, attemptID, fence, exitCode, "", "", measuredUsage, nil, nil, nil, idemKey, rawBody)
}

func (s *attemptLifecycleService) CompleteAttemptWithOutcomeClass(ctx context.Context, sysID, attemptID string, fence int64, exitCode int64, outcomeClassRaw string, executorDigest string, measuredUsage *int64, measuredDurationMS *int64, logComplete *bool, idemKey string, rawBody []byte) (Attempt, int, []byte, error) {
	return s.svc.CompleteAttemptWithTelemetry(ctx, sysID, attemptID, fence, exitCode, outcomeClassRaw, executorDigest, measuredUsage, measuredDurationMS, logComplete, nil, idemKey, rawBody)
}

func (s *attemptLifecycleService) CompleteAttemptWithTelemetry(ctx context.Context, sysID, attemptID string, fence int64, exitCode int64, outcomeClassRaw string, executorDigest string, measuredUsage *int64, measuredDurationMS *int64, logComplete *bool, cacheTelemetry *domain.AttemptCacheTelemetry, idemKey string, rawBody []byte) (Attempt, int, []byte, error) {
	m := attemptMutation{scope: "complete/" + attemptID, key: idemKey, raw: rawBody}
	rec, err := s.svc.beginAttemptMutation(ctx, &m, sysID, attemptID, false)
	if err != nil {
		return Attempt{}, rec.StatusCode, rec.Body, err
	}
	if rec.Outcome == redisstore.IdemReplay {
		status, body, replayErr := s.handleCompleteAttemptReplay(ctx, m, rec, sysID, attemptID, fence, cacheTelemetry)
		return Attempt{}, status, body, replayErr
	}
	outcomeClass, measured, measuredDuration, err := validateCompletionInputs(m.before, exitCode, outcomeClassRaw, executorDigest, measuredUsage, measuredDurationMS, cacheTelemetry)
	if err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return Attempt{}, 0, nil, err
	}
	// Legacy ownership lives in a different slot. Resolve it before the
	// fenced completion records both the snapshot and the settlement intent.
	legacyBudgetID, err := s.svc.legacyCompletionBudget(ctx, m.before, sysID, fence)
	if err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return Attempt{}, 0, nil, err
	}
	if err := s.svc.deps.Store.CompleteAttemptWithLegacyBudgetEvidence(ctx, m.poolID, sysID, attemptID, fence, redisstore.Outcome(outcomeClass.TerminalAttemptState()), outcomeClass, strconv.FormatInt(exitCode, 10), executorDigest, measured, measuredDuration, logComplete, legacyBudgetID, s.svc.cfg.WritePin); err != nil {
		return Attempt{}, 0, nil, s.svc.translateLeaseFailure(ctx, m.scope, m.key, m.raw, err)
	}
	if err := s.persistOptionalAttemptCacheTelemetry(ctx, m.poolID, attemptID, cacheTelemetry); err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return Attempt{}, 0, nil, err
	}
	att, err := s.svc.readAttempt(ctx, m.poolID, attemptID)
	if err != nil {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return Attempt{}, 0, nil, err
	}
	// Terminal replays must settle the amount stored by the first completion.
	s.svc.logDeferredSettlement(ctx, att, s.svc.settleAttemptBudget(ctx, att))
	s.svc.revokeAttemptCredentials(ctx, att, "attempt_completed")
	committed, status, body, err := s.svc.commitAttemptMutation(ctx, m, att)
	if err != nil {
		return Attempt{}, 0, nil, err
	}
	s.svc.publishAttemptTerminalLogSignal(ctx, m.poolID, committed)
	s.svc.recordAttemptOutcomeLearning(ctx, m.poolID, sysID, committed)
	return committed, status, body, nil
}

func (s *attemptLifecycleService) handleCompleteAttemptReplay(ctx context.Context, m attemptMutation, rec redisstore.IdempotencyRecord, sysID, attemptID string, fence int64, cacheTelemetry *domain.AttemptCacheTelemetry) (int, []byte, error) {
	if err := validateAttemptReplay(rec, m.before, sysID, &fence, false, s.svc.deps.Store.NowMs()); err != nil {
		return 0, nil, err
	}
	if cacheTelemetry != nil && m.before.CacheTelemetry == nil {
		if err := s.persistAttemptCacheTelemetry(ctx, m.poolID, attemptID, *cacheTelemetry); err != nil {
			return 0, nil, err
		}
	}
	return rec.StatusCode, rec.Body, nil
}

func validateCompletionInputs(before Attempt, exitCode int64, outcomeClassRaw, executorDigest string, measuredUsage, measuredDurationMS *int64, cacheTelemetry *domain.AttemptCacheTelemetry) (domain.OutcomeClass, int64, *int64, error) {
	outcomeClass, err := normalizeOutcomeClass(exitCode, outcomeClassRaw)
	if err != nil {
		return "", 0, nil, err
	}
	if executorDigest != "" && !domain.ValidSHA256Digest(executorDigest) {
		return "", 0, nil, fmt.Errorf("%w: executor_digest must use sha256:<64 lowercase hex>", ErrUnprocessable)
	}
	if cacheTelemetry != nil {
		if err := cacheTelemetry.Validate(domain.KindAttempt); err != nil {
			return "", 0, nil, fmt.Errorf("%w: %w", ErrUnprocessable, err)
		}
	}
	measured, err := completionMeasuredUsage(before, measuredUsage)
	if err != nil {
		return "", 0, nil, err
	}
	measuredDuration, err := completionMeasuredDurationMS(measuredDurationMS)
	if err != nil {
		return "", 0, nil, err
	}
	return outcomeClass, measured, measuredDuration, nil
}

func (s *attemptLifecycleService) persistOptionalAttemptCacheTelemetry(ctx context.Context, poolID, attemptID string, cacheTelemetry *domain.AttemptCacheTelemetry) error {
	if cacheTelemetry == nil {
		return nil
	}
	return s.persistAttemptCacheTelemetry(ctx, poolID, attemptID, *cacheTelemetry)
}

func (s *attemptLifecycleService) persistAttemptCacheTelemetry(ctx context.Context, poolID, attemptID string, ct domain.AttemptCacheTelemetry) error {
	key, err := redisstore.PoolAttemptKey(poolID, attemptID)
	if err != nil {
		return err
	}
	encoded, err := json.Marshal(ct)
	if err != nil {
		return err
	}
	c, err := s.svc.deps.Slots.Cmdable(ctx, key)
	if err != nil {
		return err
	}
	return c.HSet(ctx, key, "cache_telemetry", string(encoded)).Err()
}

func (s *attemptLifecycleService) publishAttemptTerminalLogSignal(ctx context.Context, poolID string, att Attempt) {
	if s.svc.deps.Push == nil || poolID == "" || att.ID == "" {
		return
	}
	channel, err := redisstore.PoolAttemptLogChannel(poolID, att.ID)
	if err != nil {
		return
	}
	payload, err := redisstore.EncodeAttemptLogPushSignal(redisstore.AttemptLogPushSignal{
		Type:      "terminal",
		AttemptID: att.ID,
		State:     string(att.State),
	})
	if err != nil {
		return
	}
	_ = s.svc.deps.Push.Publish(ctx, channel, payload)
}

func (s *attemptLifecycleService) recordAttemptOutcomeLearning(ctx context.Context, poolID, sysID string, att Attempt) {
	if att.State != domain.AttemptSucceeded && att.State != domain.AttemptFailed {
		return
	}
	nowMs := s.svc.deps.Store.NowMs()
	var latencyMs int64
	switch {
	case att.MeasuredDurationMS != nil && *att.MeasuredDurationMS >= 0:
		latencyMs = *att.MeasuredDurationMS
	case att.claimedAtMs > 0 && nowMs >= att.claimedAtMs:
		latencyMs = nowMs - att.claimedAtMs
	}
	var usage int64
	if att.MeasuredUsage != nil && *att.MeasuredUsage > 0 {
		usage = *att.MeasuredUsage
	}
	const microScale int64 = 1_000_000
	costMicro := min(usage, math.MaxInt64/microScale) * microScale
	var gammaMicro, peakGammaMicro int64
	if s.svc.cfg.LearnEWMADecay > 0 && s.svc.cfg.LearnEWMADecay < 1 {
		gammaMicro = ilb.Quantize(s.svc.cfg.LearnEWMADecay)
	}
	if s.svc.cfg.LearnPeakDecay > 0 && s.svc.cfg.LearnPeakDecay < 1 {
		peakGammaMicro = ilb.Quantize(s.svc.cfg.LearnPeakDecay)
	}
	cacheHitRatioMicro, hasCacheOutcome := attemptCacheHitRatioMicro(att.CacheTelemetry, microScale)
	if err := redisstore.RecordPoolSystemOutcomeWithCache(ctx, s.svc.deps.Slots, poolID, sysID, att.ID, latencyMs, costMicro, att.State == domain.AttemptFailed, cacheHitRatioMicro, hasCacheOutcome, gammaMicro, peakGammaMicro, nowMs); err != nil {
		s.svc.cfg.Logger.WarnContext(ctx, "record system outcome learning failed", "pool_id", poolID, "system_id", sysID, "attempt_id", att.ID, "error", err)
	}
}

func attemptCacheHitRatioMicro(ct *domain.AttemptCacheTelemetry, microScale int64) (int64, bool) {
	if ct == nil {
		return 0, false
	}
	total := ct.Hits + ct.Misses
	if total <= 0 {
		return 0, false
	}
	return min(ct.Hits, math.MaxInt64/microScale) * microScale / total, true
}
