package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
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
	policyEpoch    int64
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

func dispatchAllowedForPolicy(job domain.Job, policy domain.PlatformPolicy) bool {
	if job.IsApprovalGate() {
		return false
	}
	return policy.DispatchMode == domain.DispatchLive || policy.DispatchMode == domain.DispatchCanary ||
		(policy.DispatchMode == domain.DispatchShadow && job.HandoffMode == domain.HandoffJITEphemeral)
}

func (s *dispatchService) dispatchAcceptedJobForAttempt(ctx context.Context, job domain.Job, policy domain.PlatformPolicy, impactDecision *impactDedupeDecision, attemptNumber int64) (bool, error) {
	return s.svc.dispatchAcceptedJobForAttemptAndGeneration(ctx, job, policy, impactDecision, attemptNumber, 0, nil)
}

func (s *dispatchService) dispatchAcceptedJobForGeneration(ctx context.Context, job domain.Job, policy domain.PlatformPolicy, impactDecision *impactDedupeDecision, generation int64, schedMeta *domain.TraceScheduling) (bool, error) {
	attemptNumber := max(job.AttemptCount+1, 1)
	return s.svc.dispatchAcceptedJobForAttemptAndGeneration(ctx, job, policy, impactDecision, attemptNumber, generation, schedMeta)
}

func (s *dispatchService) dispatchAcceptedJobForAttemptAndGeneration(ctx context.Context, job domain.Job, policy domain.PlatformPolicy, impactDecision *impactDedupeDecision, attemptNumber, generation int64, schedMeta *domain.TraceScheduling) (bool, error) {
	if !dispatchAllowedForPolicy(job, policy) {
		return false, nil
	}
	if policy.ID == "" {
		return false, notFound("platform policy not configured", redisstore.ErrNotFound)
	}
	attemptID, err := dispatchAttemptIDForAttemptAndGeneration(job.ID, attemptNumber, generation)
	if err != nil {
		return false, translateError(err)
	}
	traceID := dispatchTraceIDForAttemptAndGeneration(job.ID, attemptNumber, generation)
	if recovered, ok, err := s.svc.recoverDispatchPlanForGeneration(ctx, job.ID, attemptID, traceID); err != nil {
		return false, err
	} else if ok {
		return false, s.svc.emitDispatchLifecycle(ctx, job, recovered)
	}
	if s.svc.deps.Attempts == nil {
		return false, fmt.Errorf("control: dispatch requires an attempt offer store")
	}
	plan, err := s.svc.prepareDispatchPlan(ctx, job, policy, impactDecision, attemptNumber, generation, schedMeta)
	if err != nil {
		return false, err
	}
	if err := s.svc.persistDispatch(ctx, job, plan); err != nil {
		return false, err
	}
	if err := s.svc.activateCancellationAfterDispatch(ctx, job.ID, plan.attempt.ID); err != nil {
		return false, err
	}
	return true, nil
}

func (s *dispatchService) prepareDispatchPlan(ctx context.Context, job domain.Job, policy domain.PlatformPolicy, impactDecision *impactDedupeDecision, attemptNumber, generation int64, schedMeta *domain.TraceScheduling) (dispatchPlan, error) {
	if attemptNumber <= 1 && generation == 0 && schedMeta == nil {
		return s.svc.prepareDispatch(ctx, job, policy, impactDecision)
	}
	return s.svc.prepareDispatchForAttemptAndGeneration(ctx, job, policy, impactDecision, attemptNumber, generation, schedMeta)
}

func dispatchTraceID(jobID string, attemptNumber ...int64) string {
	seq := int64(1)
	if len(attemptNumber) > 0 && attemptNumber[0] > 1 {
		seq = attemptNumber[0]
	}
	return domain.DeterministicNumberedEntityID(domain.KindDecisionTrace, seq, "dispatch", "trace", jobID)
}

func dispatchAttemptID(jobID string, attemptNumber ...int64) string {
	seq := int64(1)
	if len(attemptNumber) > 0 && attemptNumber[0] > 1 {
		seq = attemptNumber[0]
	}
	return domain.DeterministicNumberedEntityID(domain.KindAttempt, seq, "dispatch", "attempt", jobID)
}

func dispatchTraceIDForAttemptAndGeneration(jobID string, attemptNumber, generation int64) string {
	if generation <= 0 {
		return dispatchTraceID(jobID, attemptNumber)
	}
	if attemptNumber <= 1 {
		return dispatchTraceIDForGeneration(jobID, generation)
	}
	return domain.DeterministicNumberedEntityID(domain.KindDecisionTrace, attemptNumber, "dispatch", "trace", jobID, "gen", strconv.FormatInt(generation, 10))
}

func dispatchAttemptIDForAttemptAndGeneration(jobID string, attemptNumber, generation int64) (string, error) {
	if generation <= 0 {
		return dispatchAttemptID(jobID, attemptNumber), nil
	}
	if attemptNumber <= 1 {
		return dispatchAttemptIDForGeneration(jobID, generation)
	}
	baseID := dispatchAttemptID(jobID, attemptNumber)
	return domain.DeterministicGenerationEntityID(domain.KindAttempt, baseID, generation, "dispatch", "attempt", jobID)
}

func (s *dispatchService) prepareDispatch(ctx context.Context, job domain.Job, policy domain.PlatformPolicy, impact *impactDedupeDecision) (dispatchPlan, error) {
	return s.svc.prepareDispatchForAttemptAndGeneration(ctx, job, policy, impact, 1, 0, nil)
}

func (s *dispatchService) prepareDispatchForAttemptAndGeneration(ctx context.Context, job domain.Job, policy domain.PlatformPolicy, impact *impactDedupeDecision, attemptNumber, generation int64, schedMeta *domain.TraceScheduling) (dispatchPlan, error) {
	var plan dispatchPlan
	profile, ok := resolvedExecutionProfileFromContext(ctx, job.ProfileID)
	if !ok {
		var err error
		profile, _, err = getEntity[domain.ExecutionProfile](ctx, s.svc, domain.KindExecutionProfile, job.ProfileID)
		if err != nil {
			return plan, err
		}
	}
	if len(profile.PreferredIsolationOrder) == 0 || profile.PreferredIsolationOrder[0] == "" {
		return plan, unprocessable(ErrCodeUnprocessable, "execution profile has no preferred isolation", nil)
	}
	plan.resources = jobResources(job, profile)
	if plan.resources.CPUMillis < 1 || plan.resources.MemoryBytes < 1 {
		return plan, unprocessable(ErrCodeUnprocessable, "execution profile resource shape is empty", nil)
	}
	traceID := dispatchTraceIDForAttemptAndGeneration(job.ID, attemptNumber, generation)
	trace, raw, updateRev, systemID, policyEpoch, err := s.svc.prepareDispatchTraceByID(ctx, job, profile, impact, traceID, schedMeta)
	if err != nil {
		return plan, err
	}
	plan.trace, plan.traceRaw, plan.traceUpdateRev, plan.policyEpoch = trace, raw, updateRev, policyEpoch
	plan.acceptTTL = time.Duration(policy.AcceptTTLMs) * time.Millisecond
	attemptID, err := dispatchAttemptIDForAttemptAndGeneration(job.ID, attemptNumber, generation)
	if err != nil {
		return plan, translateError(err)
	}
	plan.attempt, err = s.svc.prepareDispatchAttemptForGeneration(ctx, job, attemptID, systemID, profile.PreferredIsolationOrder[0], trace.CreatedAt.Add(plan.acceptTTL).UnixMilli(), trace.Traceparent, trace.Tracestate)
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

func (s *dispatchService) prepareDispatchTraceByID(ctx context.Context, job domain.Job, profile domain.ExecutionProfile, impactDecision *impactDedupeDecision, traceID string, schedMeta *domain.TraceScheduling) (domain.DecisionTrace, json.RawMessage, int64, string, int64, error) {
	var updateRev int64
	if existing, err := s.svc.loadDispatchTraceByID(ctx, job.ID, traceID); err == nil {
		if schedMeta == nil {
			return existing, nil, 0, *existing.ToSystemID, s.svc.currentPolicyEpochForTrace(existing), nil
		}
		updateRev = existing.Revision
	} else if ce, ok := AsControlError(err); !ok || ce.Code != ErrCodeNotFound {
		return domain.DecisionTrace{}, nil, 0, "", 0, err
	}
	placed, err := s.svc.placeJob(ctx, job, profile)
	if err != nil {
		return domain.DecisionTrace{}, nil, 0, "", 0, err
	}
	trace := toDomainTrace(traceID, job.ID, placed.decision.Trace, s.svc.nowUTC())
	trace.PolicyRole = placed.policyRole
	trace.PolicyDigest = placed.policyDigest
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
		return domain.DecisionTrace{}, nil, 0, "", 0, err
	}
	if err := s.svc.validateRawAndDomain(ctx, domain.KindDecisionTrace, traceRaw, trace.Validate); err != nil {
		return domain.DecisionTrace{}, nil, 0, "", 0, err
	}
	return trace, traceRaw, updateRev, placed.decision.Chosen.SystemID, placed.policyEpoch, nil
}

func (s *dispatchService) currentPolicyEpochForTrace(trace domain.DecisionTrace) int64 {
	if trace.PolicyDigest == "" {
		return 0
	}
	st := s.svc.ilbState.Load()
	if st == nil {
		return -1
	}
	if trace.PolicyRole == ilbPolicyRoleCanary && st.shadowDigest == trace.PolicyDigest {
		if !st.shadowStagedAt.IsZero() && trace.CreatedAt.Before(st.shadowStagedAt) {
			return -1
		}
		return st.epochs.shadow
	}
	if trace.PolicyRole == ilbPolicyRoleActive && st.activeDigest == trace.PolicyDigest {
		if !st.promotedAt.IsZero() && trace.CreatedAt.Before(st.promotedAt) {
			return -1
		}
		return st.epochs.active
	}
	return -1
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
	if err := attempt.Validate(); err != nil {
		return domain.Attempt{}, translateError(err)
	}
	return attempt, nil
}

func (s *dispatchService) placeJob(ctx context.Context, job domain.Job, profile domain.ExecutionProfile) (ilbPlacementResult, error) {
	in, err := s.svc.buildScheduleInput(ctx, job, profile)
	if err != nil {
		return ilbPlacementResult{}, err
	}
	return s.svc.placeJobWithILB(ctx, job.ID, in)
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
	plan.policyEpoch = s.svc.currentPolicyEpochForTrace(trace)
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
	if plan.trace.ToSystemID != nil && *plan.trace.ToSystemID != offer.SystemID && plan.policyEpoch >= 0 {
		s.svc.recordDispatchFailoverMetric(ctx, plan.trace.PolicyRole, plan.trace.PolicyDigest, plan.policyEpoch)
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
	if plan.trace.PolicyRole != "" {
		payload["policy_role"] = plan.trace.PolicyRole
	}
	if plan.trace.PolicyDigest != "" {
		payload["policy_digest"] = plan.trace.PolicyDigest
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
