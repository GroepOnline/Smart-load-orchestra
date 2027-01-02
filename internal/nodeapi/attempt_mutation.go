package nodeapi

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/nodeapi/cachepresign"
	"github.com/GroepOnline/Smart-load-orchestra/internal/nodeapi/ilbexec"
	domainoutputs "github.com/GroepOnline/Smart-load-orchestra/internal/outputs"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// Keep the original scope, key and bytes together through replay, abort and
// commit. Unknown store failures must retain the pending key for recovery.
type attemptMutation struct {
	scope, key string
	raw        []byte
	poolID     string
	sysStatus  domain.SystemStatus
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
		m.sysStatus = sys.Status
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
		return "", fmt.Errorf("%w: outcome_class must be passed, failed, skipped, cancelled, evicted, superseded, timed_out, infra_error or missing_evidence", ErrUnprocessable)
	}
	if class == domain.OutcomeClassPassed && exitCode != 0 {
		return "", fmt.Errorf("%w: outcome_class passed requires exit_code 0", ErrUnprocessable)
	}
	return class, nil
}

func completionMeasuredBounds(before Attempt, measuredUsage, measuredDurationMS *int64) (int64, *int64, error) {
	measured := before.EstimatedUnits
	if measuredUsage != nil {
		if *measuredUsage < 0 || *measuredUsage > 1<<53-1 {
			return 0, nil, fmt.Errorf("%w: measured_usage must be between 0 and 9007199254740991", ErrUnprocessable)
		}
		measured = *measuredUsage
	}
	if measuredDurationMS != nil && (*measuredDurationMS < 0 || *measuredDurationMS > 1<<53-1) {
		return 0, nil, fmt.Errorf("%w: measured_duration_ms must be between 0 and 9007199254740991", ErrUnprocessable)
	}
	return measured, measuredDurationMS, nil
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
	return s.svc.CompleteAttemptWithOutputs(ctx, sysID, attemptID, fence, exitCode, "", "", measuredUsage, nil, nil, nil, idemKey, rawBody)
}

func (s *attemptLifecycleService) CompleteAttemptWithOutcomeClass(ctx context.Context, sysID, attemptID string, fence int64, exitCode int64, outcomeClassRaw string, executorDigest string, measuredUsage *int64, measuredDurationMS *int64, logComplete *bool, idemKey string, rawBody []byte) (Attempt, int, []byte, error) {
	return s.svc.CompleteAttemptWithOutputs(ctx, sysID, attemptID, fence, exitCode, outcomeClassRaw, executorDigest, measuredUsage, measuredDurationMS, logComplete, nil, idemKey, rawBody)
}
func (s *attemptLifecycleService) CompleteAttemptWithOutputs(ctx context.Context, sysID, attemptID string, fence int64, exitCode int64, outcomeClassRaw string, executorDigest string, measuredUsage *int64, measuredDurationMS *int64, logComplete *bool, outputs map[string]string, idemKey string, rawBody []byte) (Attempt, int, []byte, error) {
	return s.svc.CompleteAttemptWithOutputsAndTelemetry(ctx, sysID, attemptID, fence, exitCode, outcomeClassRaw, executorDigest, measuredUsage, measuredDurationMS, logComplete, outputs, nil, idemKey, rawBody)
}
func (s *attemptLifecycleService) CompleteAttemptWithOutputsAndTelemetry(ctx context.Context, sysID, attemptID string, fence int64, exitCode int64, outcomeClassRaw string, executorDigest string, measuredUsage *int64, measuredDurationMS *int64, logComplete *bool, outputs map[string]string, cacheTelemetry *domain.AttemptCacheTelemetry, idemKey string, rawBody []byte) (Attempt, int, []byte, error) {
	return s.svc.CompleteAttemptWithEvidence(ctx, sysID, attemptID, fence, exitCode, outcomeClassRaw, executorDigest, measuredUsage, measuredDurationMS, logComplete, outputs, cacheTelemetry, "", nil, idemKey, rawBody)
}

func (s *attemptLifecycleService) CompleteAttemptWithEvidence(ctx context.Context, sysID, attemptID string, fence int64, exitCode int64, outcomeClassRaw string, executorDigest string, measuredUsage *int64, measuredDurationMS *int64, logComplete *bool, outputs map[string]string, cacheTelemetry *domain.AttemptCacheTelemetry, summary string, annotations []domain.AttemptAnnotation, idemKey string, rawBody []byte) (Attempt, int, []byte, error) {
	m := attemptMutation{scope: "complete/" + attemptID, key: idemKey, raw: rawBody}
	rec, err := s.svc.beginAttemptMutation(ctx, &m, sysID, attemptID, false)
	if err != nil {
		return Attempt{}, rec.StatusCode, rec.Body, err
	}
	if rec.Outcome == redisstore.IdemReplay {
		if err := validateAttemptReplay(rec, m.before, sysID, &fence, false, s.svc.deps.Store.NowMs()); err != nil {
			return Attempt{}, 0, nil, err
		}
		return Attempt{}, rec.StatusCode, rec.Body, nil
	}
	abort := func(err error) (Attempt, int, []byte, error) {
		s.svc.abortIdem(ctx, m.scope, m.key, m.raw)
		return Attempt{}, 0, nil, err
	}
	outcomeClass, measured, measuredDuration, err := validateCompletionInputs(m.before, m.sysStatus, exitCode, outcomeClassRaw, executorDigest, measuredUsage, measuredDurationMS, cacheTelemetry)
	if err != nil {
		return abort(err)
	}
	cacheTelemetryJSON, err := cachepresign.EncodeOptionalCacheTelemetry(cacheTelemetry)
	if err != nil {
		return abort(err)
	}
	outputsJSON, err := domainoutputs.EncodeSanitizedJSON(outputs)
	if err != nil {
		return abort(fmt.Errorf("%w: %w", ErrUnprocessable, err))
	}
	sanitizedSummary, annotationsJSON, err := cachepresign.PrepareAttemptEvidence(summary, annotations)
	if err != nil {
		return abort(fmt.Errorf("%w: %w", ErrUnprocessable, err))
	}
	// Resolve legacy budget ownership before fenced completion records snapshot + settlement intent.
	legacyBudgetID, err := s.svc.legacyCompletionBudget(ctx, m.before, sysID, fence)
	if err != nil {
		return abort(err)
	}
	if err := redisstore.CompleteAttemptWithEvidence(ctx, s.svc.deps.Store, m.poolID, sysID, attemptID, fence, redisstore.Outcome(outcomeClass.TerminalAttemptState()), outcomeClass, strconv.FormatInt(exitCode, 10), executorDigest, measured, measuredDuration, logComplete, outputsJSON, cacheTelemetryJSON, sanitizedSummary, annotationsJSON, legacyBudgetID, s.svc.cfg.WritePin); err != nil {
		return Attempt{}, 0, nil, s.svc.translateLeaseFailure(ctx, m.scope, m.key, m.raw, err)
	}
	att, err := s.svc.readAttempt(ctx, m.poolID, attemptID)
	if err != nil {
		return abort(err)
	}
	s.svc.logDeferredSettlement(ctx, att, s.svc.settleAttemptBudget(ctx, att))
	s.svc.revokeAttemptCredentials(ctx, att, "attempt_completed")
	committed, status, body, err := s.svc.commitAttemptMutation(ctx, m, att)
	if err != nil {
		return Attempt{}, 0, nil, err
	}
	s.svc.publishAttemptTerminalLogSignal(ctx, m.poolID, committed)
	s.svc.ilbExecMetric.RecordTerminal(ctx, s.svc.deps.ILBCounters, s.svc.deps.Slots, s.svc.cfg.Logger, m.poolID, sysID, ilbexec.AttemptInput{ID: committed.ID, State: committed.State, OutcomeClass: committed.OutcomeClass, MeasuredDurationMS: committed.MeasuredDurationMS, MeasuredUsage: committed.MeasuredUsage, CacheTelemetry: committed.CacheTelemetry, ClaimedAtMs: committed.claimedAtMs, PolicyMeta: committed.policyMeta}, s.svc.deps.Store.NowMs(), s.svc.cfg.ILBExecLatencyThresholdMS, s.svc.cfg.LearnEWMADecay, s.svc.cfg.LearnPeakDecay)
	return committed, status, body, nil
}

func validateCompletionInputs(before Attempt, sysStatus domain.SystemStatus, exitCode int64, outcomeClassRaw, executorDigest string, measuredUsage, measuredDurationMS *int64, cacheTelemetry *domain.AttemptCacheTelemetry) (domain.OutcomeClass, int64, *int64, error) {
	outcomeClass, err := normalizeOutcomeClass(exitCode, outcomeClassRaw)
	if err != nil {
		return "", 0, nil, err
	}
	if outcomeClass == domain.OutcomeClassEvicted && sysStatus != domain.SystemDraining && sysStatus != domain.SystemDecommissioned {
		return "", 0, nil, fmt.Errorf("%w: outcome_class evicted requires a draining system", ErrConflict)
	}
	if executorDigest != "" && !domain.ValidSHA256Digest(executorDigest) {
		return "", 0, nil, fmt.Errorf("%w: executor_digest must use sha256:<64 lowercase hex>", ErrUnprocessable)
	}
	if cacheTelemetry != nil {
		if err := cacheTelemetry.Validate(domain.KindAttempt); err != nil {
			return "", 0, nil, fmt.Errorf("%w: %w", ErrUnprocessable, err)
		}
	}
	measured, measuredDuration, err := completionMeasuredBounds(before, measuredUsage, measuredDurationMS)
	if err != nil {
		return "", 0, nil, err
	}
	return outcomeClass, measured, measuredDuration, nil
}

func (s *attemptLifecycleService) publishAttemptTerminalLogSignal(ctx context.Context, poolID string, att Attempt) {
	if s.svc.deps.Push == nil || poolID == "" || att.ID == "" {
		return
	}
	channel, err := redisstore.PoolAttemptLogChannel(poolID, att.ID)
	payload, errP := redisstore.EncodeAttemptLogPushSignal(redisstore.AttemptLogPushSignal{Type: "terminal", AttemptID: att.ID, State: string(att.State)})
	if err != nil || errP != nil {
		return
	}
	_ = s.svc.deps.Push.Publish(ctx, channel, payload)
}
