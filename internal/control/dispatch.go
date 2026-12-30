package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type dispatchPlan struct {
	trace          domain.DecisionTrace
	traceRaw       json.RawMessage
	traceUpdateRev int64
	attempt        domain.Attempt
	resources      domain.Resources
	acceptTTL      time.Duration
}

// dispatchAcceptedJob performs the control-side dispatch transition:
// deterministic ILB placement, durable DecisionTrace, Attempt entity creation,
// pool-slot offered-attempt projection and budget reservation. Canary and live
// dispatch accepted work; shadow dispatches only jit_ephemeral verification
// work, because external-ci/http-burst/cd can have effects outside an ephemeral
// shadow sandbox. Unknown or future modes fail closed without dispatch.
func (s *dispatchService) dispatchAcceptedJob(ctx context.Context, job domain.Job, policy domain.PlatformPolicy, impactDecision *impactDedupeDecision) error {
	_, err := s.svc.dispatchAcceptedJobNewly(ctx, job, policy, impactDecision)
	return err
}

// dispatchAcceptedJobNewly reports whether this invocation created the first
// dispatch plan. Idempotent recovery still repairs evidence but is not new
// workflow-concurrency dispatch work.
func (s *dispatchService) dispatchAcceptedJobNewly(ctx context.Context, job domain.Job, policy domain.PlatformPolicy, impactDecision *impactDedupeDecision) (bool, error) {
	return s.svc.dispatchAcceptedJobForGeneration(ctx, job, policy, impactDecision, 0, nil)
}

func (s *dispatchService) dispatchAcceptedJobForGeneration(ctx context.Context, job domain.Job, policy domain.PlatformPolicy, impactDecision *impactDedupeDecision, generation int64, schedMeta *domain.TraceScheduling) (bool, error) {
	dispatchMode := policy.DispatchMode
	allowed := dispatchMode == domain.DispatchLive || dispatchMode == domain.DispatchCanary ||
		(dispatchMode == domain.DispatchShadow && job.HandoffMode == domain.HandoffJITEphemeral)
	if !allowed {
		return false, nil
	}
	if policy.ID == "" {
		return false, notFound("platform policy not configured", redisstore.ErrNotFound)
	}
	attemptID := dispatchAttemptIDForGeneration(job.ID, generation)
	traceID := dispatchTraceIDForGeneration(job.ID, generation)
	if recovered, ok, err := s.svc.recoverDispatchPlanForGeneration(ctx, job.ID, attemptID, traceID); err != nil {
		return false, err
	} else if ok {
		return false, s.svc.emitDispatchLifecycle(ctx, job, recovered)
	}
	if s.svc.deps.Attempts == nil {
		return false, fmt.Errorf("control: dispatch requires an attempt offer store")
	}
	var (
		plan dispatchPlan
		err  error
	)
	if generation == 0 && schedMeta == nil {
		plan, err = s.svc.prepareDispatch(ctx, job, policy, impactDecision)
	} else {
		plan, err = s.svc.prepareDispatchForGeneration(ctx, job, policy, impactDecision, generation, schedMeta)
	}
	if err != nil {
		return false, err
	}
	if err := s.svc.persistDispatch(ctx, job, plan); err != nil {
		return false, err
	}
	if err := s.svc.activateCancellationAfterDispatch(ctx, job.ID); err != nil {
		return false, err
	}
	return true, nil
}

func dispatchTraceID(jobID string) string {
	return deterministicEntityID(domain.KindDecisionTrace, "dispatch", "trace", jobID)
}

func dispatchAttemptID(jobID string) string {
	return deterministicEntityID(domain.KindAttempt, "dispatch", "attempt", jobID)
}

func (s *dispatchService) prepareDispatch(ctx context.Context, job domain.Job, policy domain.PlatformPolicy, impact *impactDedupeDecision) (dispatchPlan, error) {
	return s.svc.prepareDispatchForGeneration(ctx, job, policy, impact, 0, nil)
}

func (s *dispatchService) prepareDispatchForGeneration(ctx context.Context, job domain.Job, policy domain.PlatformPolicy, impact *impactDedupeDecision, generation int64, schedMeta *domain.TraceScheduling) (dispatchPlan, error) {
	var plan dispatchPlan
	profile, _, err := getEntity[domain.ExecutionProfile](ctx, s.svc, domain.KindExecutionProfile, job.ProfileID)
	if err != nil {
		return plan, err
	}
	if len(profile.PreferredIsolationOrder) == 0 || profile.PreferredIsolationOrder[0] == "" {
		return plan, unprocessable(ErrCodeUnprocessable, "execution profile has no preferred isolation", nil)
	}
	plan.resources = jobResources(job, profile)
	if plan.resources.CPUMillis < 1 || plan.resources.MemoryBytes < 1 {
		return plan, unprocessable(ErrCodeUnprocessable, "execution profile resource shape is empty", nil)
	}
	trace, raw, updateRev, systemID, err := s.svc.prepareDispatchTraceForGeneration(ctx, job, profile, impact, generation, schedMeta)
	if err != nil {
		return plan, err
	}
	plan.trace, plan.traceRaw, plan.traceUpdateRev = trace, raw, updateRev
	plan.acceptTTL = time.Duration(policy.AcceptTTLMs) * time.Millisecond
	plan.attempt, err = s.svc.prepareDispatchAttemptForGeneration(ctx, job, dispatchAttemptIDForGeneration(job.ID, generation), systemID, profile.PreferredIsolationOrder[0], trace.CreatedAt.Add(plan.acceptTTL).UnixMilli(), trace.Traceparent, trace.Tracestate)
	return plan, err
}

func (s *dispatchService) recoverDispatchPlanForGeneration(ctx context.Context, jobID, attemptID, traceID string) (dispatchPlan, bool, error) {
	var zero dispatchPlan
	attemptRaw, _, err := s.svc.deps.Entities.Load(ctx, domain.KindAttempt, attemptID)
	if err != nil {
		if errors.Is(err, redisstore.ErrNotFound) {
			return zero, false, nil
		}
		return zero, false, translateError(err)
	}
	var attempt domain.Attempt
	if err := json.Unmarshal(attemptRaw, &attempt); err != nil {
		return zero, false, fmt.Errorf("control: decode recovered dispatch attempt %q: %w", attemptID, err)
	}
	if attempt.ID != attemptID || attempt.JobID != jobID {
		return zero, false, conflict(ErrCodeStateConflict, "deterministic dispatch attempt belongs to another job", nil)
	}
	trace, err := s.svc.loadDispatchTraceByID(ctx, jobID, traceID)
	if err != nil {
		return zero, false, err
	}
	if *trace.ToSystemID != attempt.SystemID {
		return zero, false, conflict(ErrCodeStateConflict, "dispatch trace does not match the stored attempt", nil)
	}
	return dispatchPlan{trace: trace, attempt: attempt}, true, nil
}

func (s *dispatchService) loadDispatchTraceByID(ctx context.Context, jobID, id string) (domain.DecisionTrace, error) {
	trace, _, err := getEntity[domain.DecisionTrace](ctx, s.svc, domain.KindDecisionTrace, id)
	if err != nil {
		return domain.DecisionTrace{}, err
	}
	if trace.ID != id || trace.JobID != jobID || trace.ToSystemID == nil || *trace.ToSystemID == "" {
		return domain.DecisionTrace{}, conflict(ErrCodeStateConflict, "recovered dispatch trace has no matching target system", nil)
	}
	return trace, nil
}

func (s *dispatchService) prepareDispatchTraceForGeneration(ctx context.Context, job domain.Job, profile domain.ExecutionProfile, impactDecision *impactDedupeDecision, generation int64, schedMeta *domain.TraceScheduling) (domain.DecisionTrace, json.RawMessage, int64, string, error) {
	traceID := dispatchTraceIDForGeneration(job.ID, generation)
	var updateRev int64
	if existing, err := s.svc.loadDispatchTraceByID(ctx, job.ID, traceID); err == nil {
		if schedMeta == nil {
			return existing, nil, 0, *existing.ToSystemID, nil
		}
		updateRev = existing.Revision
	} else if ce, ok := AsControlError(err); !ok || ce.Code != ErrCodeNotFound {
		return domain.DecisionTrace{}, nil, 0, "", err
	}
	dec, err := s.svc.placeJob(ctx, job, profile)
	if err != nil {
		return domain.DecisionTrace{}, nil, 0, "", err
	}
	trace := toDomainTrace(traceID, job.ID, dec.Trace, s.svc.nowUTC())
	trace.Impact = impactDecision.traceImpact(job)
	if span := observability.SpanFromContext(ctx); span != nil {
		sc := span.Context()
		trace.Traceparent = sc.Traceparent()
		trace.Tracestate = sc.Tracestate
	}
	trace.Scheduling = schedMeta
	if updateRev > 0 {
		trace.Revision = updateRev + 1
	}
	traceRaw, err := json.Marshal(trace)
	if err != nil {
		return domain.DecisionTrace{}, nil, 0, "", err
	}
	if err := s.svc.validateRawAndDomain(ctx, domain.KindDecisionTrace, traceRaw, trace.Validate); err != nil {
		return domain.DecisionTrace{}, nil, 0, "", err
	}
	return trace, traceRaw, updateRev, dec.Chosen.SystemID, nil
}

func (s *dispatchService) prepareDispatchAttemptForGeneration(ctx context.Context, job domain.Job, attemptID, systemID, isolation string, deadline int64, traceparent, tracestate string) (domain.Attempt, error) {
	now := s.svc.nowUTC()
	if traceparent == "" {
		if span := observability.SpanFromContext(ctx); span != nil {
			sc := span.Context()
			traceparent = sc.Traceparent()
			tracestate = sc.Tracestate
		}
	}
	attempt := domain.Attempt{
		ID:               attemptID,
		SchemaVersion:    domain.SchemaV1,
		Revision:         1,
		CreatedAt:        now,
		UpdatedAt:        now,
		JobID:            job.ID,
		SystemID:         systemID,
		FenceToken:       1,
		LeaseExpiresAtMs: deadline,
		HandoffMode:      job.HandoffMode,
		IsolationClass:   isolation,
		EstimatedUnits:   job.EstimatedUnits,
		State:            domain.AttemptOffered,
		Traceparent:      traceparent,
		Tracestate:       tracestate,
	}
	attemptRaw, err := json.Marshal(attempt)
	if err != nil {
		return domain.Attempt{}, err
	}
	if err := s.svc.validateRawAndDomain(ctx, domain.KindAttempt, attemptRaw, attempt.Validate); err != nil {
		return domain.Attempt{}, err
	}
	return attempt, nil
}

func (s *dispatchService) placeJob(ctx context.Context, job domain.Job, profile domain.ExecutionProfile) (ilb.Decision, error) {
	in, err := s.svc.buildScheduleInput(ctx, job, profile)
	if err != nil {
		return ilb.Decision{}, err
	}
	state := s.svc.ilbState.Load()
	dec, schedErr := state.active.Schedule(in)
	if state.shadow != nil {
		s.svc.evaluateShadow(ctx, state, in, dec, schedErr)
	}
	if schedErr != nil {
		return ilb.Decision{}, translateError(schedErr)
	}
	if dec.Chosen.SystemID == "" {
		return ilb.Decision{}, conflict(ErrCodeStateConflict, "live dispatch selected no system", nil)
	}
	return dec, nil
}

// A concurrent retry may have won the create after placement. Only the
// durable trace can supply the candidate order, CAS revision and deadline.
func (s *dispatchService) persistDispatchTrace(ctx context.Context, plan *dispatchPlan) error {
	if plan.traceRaw == nil {
		return nil
	}
	if plan.traceUpdateRev > 0 {
		if _, err := s.svc.deps.Entities.Save(ctx, domain.KindDecisionTrace, plan.traceRaw, plan.traceUpdateRev); err != nil {
			return translateError(err)
		}
		return nil
	}
	err := s.svc.deps.Entities.Create(ctx, domain.KindDecisionTrace, plan.traceRaw)
	if !errors.Is(err, redisstore.ErrAlreadyExists) {
		return translateError(err)
	}
	trace, err := s.svc.loadDispatchTraceByID(ctx, plan.attempt.JobID, plan.trace.ID)
	if err != nil {
		return err
	}
	plan.trace = trace
	plan.attempt.SystemID = *trace.ToSystemID
	plan.attempt.LeaseExpiresAtMs = trace.CreatedAt.Add(plan.acceptTTL).UnixMilli()
	return nil
}

func (s *dispatchService) persistDispatch(ctx context.Context, job domain.Job, plan dispatchPlan) error {
	// Persist the trace first: it is the durable explanation for every later
	// runtime mutation and lets recovery reconstruct the original placement.
	if err := s.svc.persistDispatchTrace(ctx, &plan); err != nil {
		return err
	}
	if err := s.svc.reserveDispatchBudget(ctx, job, plan); err != nil {
		return err
	}
	offer, err := s.svc.offerDispatchCandidates(ctx, job, plan)
	if err != nil {
		if retryableDispatchOffer(err) && job.BudgetID != nil && *job.BudgetID != "" {
			_, _ = s.svc.deps.Aux.ReleaseBudget(ctx, *job.BudgetID, plan.attempt.ID)
		}
		return err
	}

	if err := s.svc.retargetDispatchTrace(ctx, &plan, offer.SystemID); err != nil {
		return err
	}
	if err := s.svc.emitDecisionTraceEvent(ctx, MutateOptions{}, plan.trace.ID, plan.trace, job.ID); err != nil {
		return err
	}
	plan.attempt.SystemID = offer.SystemID
	plan.attempt.FenceToken = offer.FenceToken
	plan.attempt.LeaseExpiresAtMs = offer.LeaseExpiresAtMs
	attemptRaw, err := json.Marshal(plan.attempt)
	if err != nil {
		return err
	}
	if err := s.svc.validateRawAndDomain(ctx, domain.KindAttempt, attemptRaw, plan.attempt.Validate); err != nil {
		return err
	}
	if err := s.svc.createDispatchAttempt(ctx, plan, attemptRaw); err != nil {
		return err
	}
	s.svc.recordDispatchOfferTelemetry(ctx, job, plan)
	return s.svc.emitDispatchLifecycle(ctx, job, plan)
}

func (s *dispatchService) recordDispatchOfferTelemetry(ctx context.Context, job domain.Job, plan dispatchPlan) {
	activePol := s.svc.activeScheduler().Policy()
	gammaMicro := ilb.Quantize(activePol.EWMADecay)
	peakGammaMicro := ilb.Quantize(activePol.PeakDecay)
	if err := s.svc.deps.Aux.RecordPoolSystemAssignment(
		ctx,
		job.PoolID,
		plan.attempt.SystemID,
		plan.attempt.ID,
		job.HandoffMode,
		gammaMicro,
		peakGammaMicro,
		s.svc.nowUTC().UnixMilli(),
	); err != nil {
		slog.WarnContext(ctx, "control: record pool system assignment telemetry failed",
			"pool_id", job.PoolID,
			"system_id", plan.attempt.SystemID,
			"attempt_id", plan.attempt.ID,
			"error", err,
		)
	}
}

func (s *dispatchService) createDispatchAttempt(ctx context.Context, plan dispatchPlan, attemptRaw json.RawMessage) error {
	err := s.svc.deps.Entities.Create(ctx, domain.KindAttempt, attemptRaw)
	if err != nil && !errors.Is(err, redisstore.ErrAlreadyExists) {
		return translateError(err)
	}
	return nil
}

func (s *dispatchService) emitDispatchLifecycle(ctx context.Context, job domain.Job, plan dispatchPlan) error {
	if err := s.svc.emitAttemptOffered(ctx, job.ID, plan); err != nil {
		return err
	}
	return s.svc.enqueueDispatchLifecycle(ctx, job, plan)
}

func (s *dispatchService) enqueueDispatchLifecycle(ctx context.Context, job domain.Job, plan dispatchPlan) error {
	if err := s.svc.deps.Attempts.EnqueueBudgetAction(ctx, job.PoolID, plan.attempt.ID, s.svc.nowUTC().UnixMilli(), s.svc.deps.AttemptPin); err != nil {
		return translateError(err)
	}
	return nil
}

func (s *dispatchService) emitAttemptOffered(ctx context.Context, jobID string, plan dispatchPlan) error {
	payload := map[string]any{
		"attempt_id": plan.attempt.ID,
		"job_id":     jobID,
		"system_id":  plan.attempt.SystemID,
		"trace_id":   plan.trace.ID,
	}
	traceparent := plan.attempt.Traceparent
	tracestate := plan.attempt.Tracestate
	if traceparent == "" {
		traceparent = plan.trace.Traceparent
		tracestate = plan.trace.Tracestate
	}
	if traceparent == "" {
		if span := observability.SpanFromContext(ctx); span != nil {
			sc := span.Context()
			traceparent = sc.Traceparent()
			tracestate = sc.Tracestate
		}
	}
	if traceparent != "" {
		payload["traceparent"] = traceparent
	}
	if tracestate != "" {
		payload["tracestate"] = tracestate
	}
	return s.svc.emitEventWithID(ctx, deterministicEventID("control-attempt-offered-v1", plan.attempt.ID), "attempt.offered", plan.attempt.ID, nil, &plan.attempt.SystemID, payload)
}

func dispatchCandidateIDs(trace domain.DecisionTrace) []string {
	out := make([]string, 0, len(trace.Candidates))
	for _, candidate := range trace.Candidates {
		if len(candidate.RejectionReasons) == 0 && candidate.SystemID != "" {
			out = append(out, candidate.SystemID)
		}
	}
	return out
}

func retryableDispatchOffer(err error) bool {
	return errors.Is(err, redisstore.ErrSystemNotOnline) || errors.Is(err, redisstore.ErrSystemNotEligible) || errors.Is(err, redisstore.ErrSystemAtCapacity)
}

func (s *dispatchService) decodeDispatchCandidateSystem(ctx context.Context, systemID string, loaded []redisstore.LoadedEntity, idx int) (domain.System, int64, error) {
	if loaded == nil {
		return getEntity[domain.System](ctx, s.svc, domain.KindSystem, systemID)
	}
	entry := loaded[idx]
	if !entry.Found {
		return domain.System{}, 0, translateError(redisstore.ErrNotFound)
	}
	var sys domain.System
	if err := json.Unmarshal(entry.Payload, &sys); err != nil {
		return domain.System{}, 0, fmt.Errorf("control: decode %s %q: %w", domain.KindSystem, systemID, err)
	}
	return sys, entry.Revision, nil
}

func (s *dispatchService) offerDispatchCandidates(ctx context.Context, job domain.Job, plan dispatchPlan) (redisstore.OfferedAttempt, error) {
	var zero redisstore.OfferedAttempt
	candidates := dispatchCandidateIDs(plan.trace)
	if len(candidates) == 0 {
		return zero, conflict(ErrCodeStateConflict, "live dispatch trace has no eligible candidate", nil)
	}
	candidateSet := make(map[string]bool, len(candidates))
	for _, systemID := range candidates {
		candidateSet[systemID] = true
	}
	var loaded []redisstore.LoadedEntity
	if len(candidates) > 1 {
		for _, systemID := range candidates {
			if err := domain.ValidateEntityID(domain.KindSystem, systemID); err != nil {
				return zero, badRequest(err.Error(), err)
			}
		}
		var err error
		loaded, err = s.svc.deps.Aux.LoadSystemsBatch(ctx, candidates)
		if err != nil {
			return zero, translateError(err)
		}
		if len(loaded) != len(candidates) {
			return zero, fmt.Errorf("control: unexpected batch system load count %d for %d ids", len(loaded), len(candidates))
		}
	}
	var lastErr error
	var budgetID string
	if job.BudgetID != nil {
		budgetID = *job.BudgetID
	}
	for i, systemID := range candidates {
		sys, sysRev, err := s.svc.decodeDispatchCandidateSystem(ctx, systemID, loaded, i)
		if err != nil {
			return zero, err
		}
		if err := s.svc.deps.Aux.SyncPoolSystem(ctx, sys, sysRev); err != nil {
			return zero, translateError(err)
		}
		offer, err := s.svc.deps.Attempts.OfferAttempt(ctx, redisstore.OfferAttemptInput{
			PoolID:           job.PoolID,
			SystemID:         systemID,
			AttemptID:        plan.attempt.ID,
			JobID:            job.ID,
			BudgetID:         budgetID,
			HandoffMode:      job.HandoffMode,
			Isolation:        plan.attempt.IsolationClass,
			EstimatedUnits:   job.EstimatedUnits,
			Resources:        plan.resources,
			AcceptTTL:        plan.acceptTTL,
			AcceptDeadlineMs: plan.attempt.LeaseExpiresAtMs,
		}, s.svc.deps.AttemptPin)
		if err == nil {
			if !candidateSet[offer.SystemID] {
				return zero, conflict(ErrCodeStateConflict, "recovered pool attempt is outside the DecisionTrace candidate set", nil)
			}
			return offer, nil
		}
		if !retryableDispatchOffer(err) {
			return zero, translateError(err)
		}
		lastErr = err
	}
	return zero, translateError(lastErr)
}

func (s *dispatchService) retargetDispatchTrace(ctx context.Context, plan *dispatchPlan, systemID string) error {
	if plan.trace.ToSystemID != nil && *plan.trace.ToSystemID == systemID {
		return nil
	}
	plan.trace.ToSystemID = &systemID
	preRev := plan.trace.Revision
	plan.trace.Revision++
	plan.trace.UpdatedAt = s.svc.nowUTC()
	raw, err := json.Marshal(plan.trace)
	if err != nil {
		return err
	}
	if err := s.svc.validateRawAndDomain(ctx, domain.KindDecisionTrace, raw, plan.trace.Validate); err != nil {
		return err
	}
	if _, err := s.svc.deps.Entities.Save(ctx, domain.KindDecisionTrace, raw, preRev); err != nil {
		return translateError(err)
	}

	return nil
}

func (s *dispatchService) reserveDispatchBudget(ctx context.Context, job domain.Job, plan dispatchPlan) error {
	if job.BudgetID == nil || *job.BudgetID == "" {
		return nil
	}
	// The durable trace timestamp owns the accept deadline. Budget accounting and
	// every pool offer replay use that one deadline instead of independent clocks.
	expiresAt := plan.attempt.LeaseExpiresAtMs
	_, _, err := s.svc.deps.Aux.ReserveBudget(ctx, *job.BudgetID, plan.attempt.ID, job.EstimatedUnits, expiresAt)
	if errors.Is(err, redisstore.ErrDupReservation) {
		return nil
	}
	return translateError(err)
}
