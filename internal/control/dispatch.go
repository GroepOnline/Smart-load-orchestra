package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type dispatchPlan struct {
	recovered  bool
	policy     domain.PlatformPolicy
	trace      domain.DecisionTrace
	traceRaw   json.RawMessage
	attempt    domain.Attempt
	attemptRaw json.RawMessage
	systemID   string
}

// dispatchAcceptedJob performs the control-side dispatch transition:
// deterministic ILB placement, durable DecisionTrace, Attempt entity creation,
// pool-slot offered-attempt projection and budget reservation. Canary and live
// dispatch accepted work; shadow dispatches only jit_ephemeral verification
// work, because external-ci/http-burst/cd can have effects outside an ephemeral
// shadow sandbox. Unknown or future modes fail closed without dispatch.
func (s *Service) dispatchAcceptedJob(ctx context.Context, job domain.Job, dispatchMode domain.DispatchMode, impactDecision *impactDedupeDecision) error {
	_, err := s.dispatchAcceptedJobNewly(ctx, job, dispatchMode, impactDecision)
	return err
}

// dispatchAcceptedJobNewly reports whether this invocation created the first
// dispatch plan. Idempotent recovery still repairs evidence but is not new
// workflow-concurrency dispatch work.
func (s *Service) dispatchAcceptedJobNewly(ctx context.Context, job domain.Job, dispatchMode domain.DispatchMode, impactDecision *impactDedupeDecision) (bool, error) {
	allowed := dispatchMode == domain.DispatchLive || dispatchMode == domain.DispatchCanary ||
		(dispatchMode == domain.DispatchShadow && job.HandoffMode == domain.HandoffJITEphemeral)
	if !allowed {
		return false, nil
	}
	plan, err := s.prepareDispatch(ctx, job, impactDecision)
	if err != nil {
		return false, err
	}
	if err := s.persistDispatch(ctx, job, plan); err != nil {
		return false, err
	}
	if err := s.activateCancellationAfterDispatch(ctx, job.ID); err != nil {
		return false, err
	}
	return !plan.recovered, nil
}

func dispatchTraceID(jobID string) string {
	return deterministicEntityID(domain.KindDecisionTrace, "dispatch", "trace", jobID)
}

func dispatchAttemptID(jobID string) string {
	return deterministicEntityID(domain.KindAttempt, "dispatch", "attempt", jobID)
}

func (s *Service) prepareDispatch(ctx context.Context, job domain.Job, impactDecision *impactDedupeDecision) (dispatchPlan, error) {
	var zero dispatchPlan
	policy, _, err := s.loadActivePolicy(ctx)
	if err != nil {
		return zero, err
	}
	if s.deps.Attempts == nil {
		return zero, fmt.Errorf("control: dispatch requires an attempt offer store")
	}
	traceID := dispatchTraceID(job.ID)
	attemptID := dispatchAttemptID(job.ID)
	if recovered, ok, err := s.recoverDispatchPlan(ctx, job.ID, traceID, attemptID); err != nil || ok {
		recovered.policy = policy
		return recovered, err
	}
	trace, traceRaw, systemID, err := s.prepareDispatchTrace(ctx, job, traceID, impactDecision)
	if err != nil {
		return zero, err
	}
	isolation, err := s.dispatchIsolation(ctx, job.ProfileID)
	if err != nil {
		return zero, err
	}
	attempt, attemptRaw, err := s.prepareDispatchAttempt(ctx, job, attemptID, systemID, isolation, policy)
	if err != nil {
		return zero, err
	}
	return dispatchPlan{policy: policy, trace: trace, traceRaw: traceRaw, attempt: attempt, attemptRaw: attemptRaw, systemID: systemID}, nil
}

func (s *Service) recoverDispatchPlan(ctx context.Context, jobID, traceID, attemptID string) (dispatchPlan, bool, error) {
	var zero dispatchPlan
	attemptRaw, _, err := s.deps.Entities.Load(ctx, domain.KindAttempt, attemptID)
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
	traceRaw, _, err := s.deps.Entities.Load(ctx, domain.KindDecisionTrace, traceID)
	if err != nil {
		return zero, false, translateError(err)
	}
	var trace domain.DecisionTrace
	if err := json.Unmarshal(traceRaw, &trace); err != nil {
		return zero, false, fmt.Errorf("control: decode recovered dispatch trace %q: %w", traceID, err)
	}
	if trace.ID != traceID || trace.JobID != jobID {
		return zero, false, conflict(ErrCodeStateConflict, "deterministic dispatch trace belongs to another job", nil)
	}
	return dispatchPlan{recovered: true, trace: trace, traceRaw: traceRaw, attempt: attempt, attemptRaw: attemptRaw, systemID: attempt.SystemID}, true, nil
}

func (s *Service) prepareDispatchTrace(ctx context.Context, job domain.Job, traceID string, impactDecision *impactDedupeDecision) (domain.DecisionTrace, json.RawMessage, string, error) {
	if raw, _, err := s.deps.Entities.Load(ctx, domain.KindDecisionTrace, traceID); err == nil {
		var trace domain.DecisionTrace
		if err := json.Unmarshal(raw, &trace); err != nil {
			return domain.DecisionTrace{}, nil, "", fmt.Errorf("control: decode dispatch trace %q: %w", traceID, err)
		}
		if trace.JobID != job.ID || trace.ToSystemID == nil || *trace.ToSystemID == "" {
			return domain.DecisionTrace{}, nil, "", conflict(ErrCodeStateConflict, "recovered dispatch trace has no matching target system", nil)
		}
		return trace, raw, *trace.ToSystemID, nil
	} else if !errors.Is(err, redisstore.ErrNotFound) {
		return domain.DecisionTrace{}, nil, "", translateError(err)
	}
	dec, err := s.placeJob(ctx, job)
	if err != nil {
		return domain.DecisionTrace{}, nil, "", err
	}
	trace := toDomainTrace(traceID, job.ID, dec.Trace, s.nowUTC())
	trace.Impact = impactDecision.traceImpact(job)
	traceRaw, err := json.Marshal(trace)
	if err != nil {
		return domain.DecisionTrace{}, nil, "", err
	}
	if err := s.validateRawAndDomain(ctx, domain.KindDecisionTrace, traceRaw, trace.Validate); err != nil {
		return domain.DecisionTrace{}, nil, "", err
	}
	return trace, traceRaw, dec.Chosen.SystemID, nil
}

func (s *Service) prepareDispatchAttempt(ctx context.Context, job domain.Job, attemptID, systemID, isolation string, policy domain.PlatformPolicy) (domain.Attempt, json.RawMessage, error) {
	now := s.nowUTC()
	attempt := domain.Attempt{
		Envelope: domain.Envelope{
			ID:            attemptID,
			SchemaVersion: domain.SchemaV1,
			Revision:      1,
			CreatedAt:     now,
			UpdatedAt:     now,
		},
		JobID:            job.ID,
		SystemID:         systemID,
		FenceToken:       1,
		LeaseExpiresAtMs: now.Add(time.Duration(policy.AcceptTTLMs) * time.Millisecond).UnixMilli(),
		HandoffMode:      job.HandoffMode,
		IsolationClass:   isolation,
		EstimatedUnits:   job.EstimatedUnits,
		State:            domain.AttemptOffered,
	}
	attemptRaw, err := json.Marshal(attempt)
	if err != nil {
		return domain.Attempt{}, nil, err
	}
	if err := s.validateRawAndDomain(ctx, domain.KindAttempt, attemptRaw, attempt.Validate); err != nil {
		return domain.Attempt{}, nil, err
	}
	return attempt, attemptRaw, nil
}

func (s *Service) placeJob(ctx context.Context, job domain.Job) (ilb.Decision, error) {
	in, err := s.buildScheduleInput(ctx, job)
	if err != nil {
		return ilb.Decision{}, err
	}
	dec, schedErr := s.scheduler.Schedule(in)
	if schedErr != nil {
		return ilb.Decision{}, translateError(schedErr)
	}
	if dec.Chosen.SystemID == "" {
		return ilb.Decision{}, conflict(ErrCodeStateConflict, "live dispatch selected no system", nil)
	}
	return dec, nil
}

func (s *Service) dispatchIsolation(ctx context.Context, profileID string) (string, error) {
	profile, _, err := getEntity[domain.ExecutionProfile](ctx, s, domain.KindExecutionProfile, profileID)
	if err != nil {
		return "", err
	}
	if len(profile.PreferredIsolationOrder) == 0 || profile.PreferredIsolationOrder[0] == "" {
		return "", unprocessable(ErrCodeUnprocessable, "execution profile has no preferred isolation", nil)
	}
	return profile.PreferredIsolationOrder[0], nil
}

func (s *Service) persistDispatch(ctx context.Context, job domain.Job, plan dispatchPlan) error {
	if plan.recovered {
		// The attempt entity is created after the pool offer and reservation.
		// Recovery republishes the deterministic evidence and restores the
		// durable lifecycle obligation even after expiry.
		return s.emitDispatchLifecycle(ctx, job, plan)
	}
	// Persist the trace first: it is the durable explanation for every later
	// runtime mutation and lets recovery reconstruct the original placement.
	if err := s.createDecisionTrace(ctx, plan.traceRaw); err != nil {
		return err
	}
	resources, err := s.dispatchResources(ctx, job)
	if err != nil {
		return err
	}
	if err := s.reserveDispatchBudget(ctx, job, plan); err != nil {
		return err
	}
	offer, err := s.offerDispatchCandidates(ctx, job, plan, resources)
	if err != nil {
		if retryableDispatchOffer(err) && job.BudgetID != nil && *job.BudgetID != "" {
			_, _ = s.deps.Aux.ReleaseBudget(ctx, *job.BudgetID, plan.attempt.ID)
		}
		return err
	}
	plan.systemID = offer.SystemID
	if err := s.retargetDispatchTrace(ctx, &plan, offer.SystemID); err != nil {
		return err
	}
	if err := s.emitDecisionTraceEvent(ctx, MutateOptions{}, plan.trace.ID, plan.trace, job.ID); err != nil {
		return err
	}
	plan.attempt.SystemID = offer.SystemID
	plan.attempt.FenceToken = offer.FenceToken
	plan.attempt.LeaseExpiresAtMs = offer.LeaseExpiresAtMs
	plan.attemptRaw, err = json.Marshal(plan.attempt)
	if err != nil {
		return err
	}
	if err := s.validateRawAndDomain(ctx, domain.KindAttempt, plan.attemptRaw, plan.attempt.Validate); err != nil {
		return err
	}
	if err := s.createDispatchAttempt(ctx, plan); err != nil {
		return err
	}
	return s.emitDispatchLifecycle(ctx, job, plan)
}

func (s *Service) createDispatchAttempt(ctx context.Context, plan dispatchPlan) error {
	err := s.deps.Entities.Create(ctx, domain.KindAttempt, plan.attemptRaw)
	if err != nil && !errors.Is(err, redisstore.ErrAlreadyExists) {
		return translateError(err)
	}
	return nil
}

func (s *Service) emitDispatchLifecycle(ctx context.Context, job domain.Job, plan dispatchPlan) error {
	if err := s.emitAttemptOffered(ctx, job.ID, plan); err != nil {
		return err
	}
	return s.enqueueDispatchLifecycle(ctx, job, plan)
}

func (s *Service) enqueueDispatchLifecycle(ctx context.Context, job domain.Job, plan dispatchPlan) error {
	if err := s.deps.Attempts.EnqueueBudgetAction(ctx, job.PoolID, plan.attempt.ID, s.nowUTC().UnixMilli(), s.deps.AttemptPin); err != nil {
		return translateError(err)
	}
	return nil
}

func (s *Service) emitAttemptOffered(ctx context.Context, jobID string, plan dispatchPlan) error {
	return s.emitEventWithID(ctx, deterministicEventID("control-attempt-offered-v1", plan.attempt.ID), "attempt.offered", plan.attempt.ID, nil, &plan.systemID, map[string]any{
		"attempt_id": plan.attempt.ID,
		"job_id":     jobID,
		"system_id":  plan.systemID,
		"trace_id":   plan.trace.ID,
	})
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

func (s *Service) offerDispatchCandidates(ctx context.Context, job domain.Job, plan dispatchPlan, resources domain.Resources) (redisstore.OfferedAttempt, error) {
	var zero redisstore.OfferedAttempt
	candidates := dispatchCandidateIDs(plan.trace)
	if len(candidates) == 0 {
		return zero, conflict(ErrCodeStateConflict, "live dispatch trace has no eligible candidate", nil)
	}
	candidateSet := make(map[string]bool, len(candidates))
	for _, systemID := range candidates {
		candidateSet[systemID] = true
	}
	var lastErr error
	var budgetID string
	if job.BudgetID != nil {
		budgetID = *job.BudgetID
	}
	for _, systemID := range candidates {
		sys, sysRev, err := getEntity[domain.System](ctx, s, domain.KindSystem, systemID)
		if err != nil {
			return zero, err
		}
		if err := s.deps.Aux.SyncPoolSystem(ctx, sys, sysRev); err != nil {
			return zero, translateError(err)
		}
		offer, err := s.deps.Attempts.OfferAttempt(ctx, redisstore.OfferAttemptInput{
			PoolID:           job.PoolID,
			SystemID:         systemID,
			AttemptID:        plan.attempt.ID,
			JobID:            job.ID,
			BudgetID:         budgetID,
			HandoffMode:      job.HandoffMode,
			Isolation:        plan.attempt.IsolationClass,
			EstimatedUnits:   job.EstimatedUnits,
			Resources:        resources,
			AcceptTTL:        time.Duration(plan.policy.AcceptTTLMs) * time.Millisecond,
			AcceptDeadlineMs: dispatchAcceptDeadlineMs(plan.trace, plan.policy),
		}, s.deps.AttemptPin)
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

func (s *Service) retargetDispatchTrace(ctx context.Context, plan *dispatchPlan, systemID string) error {
	if plan.trace.ToSystemID != nil && *plan.trace.ToSystemID == systemID {
		return nil
	}
	plan.trace.ToSystemID = &systemID
	preRev := plan.trace.Revision
	plan.trace.Revision++
	plan.trace.UpdatedAt = s.nowUTC()
	raw, err := json.Marshal(plan.trace)
	if err != nil {
		return err
	}
	if err := s.validateRawAndDomain(ctx, domain.KindDecisionTrace, raw, plan.trace.Validate); err != nil {
		return err
	}
	if _, err := s.deps.Entities.Save(ctx, domain.KindDecisionTrace, raw, preRev); err != nil {
		return translateError(err)
	}
	plan.traceRaw = raw
	return nil
}

func (s *Service) dispatchResources(ctx context.Context, job domain.Job) (domain.Resources, error) {
	profile, _, err := getEntity[domain.ExecutionProfile](ctx, s, domain.KindExecutionProfile, job.ProfileID)
	if err != nil {
		return domain.Resources{}, err
	}
	res := profile.DefaultResources
	if job.ResourcesOverride != nil {
		res = *job.ResourcesOverride
	}
	if res.CPUMillis < 1 || res.MemoryBytes < 1 {
		return domain.Resources{}, unprocessable(ErrCodeUnprocessable, "execution profile resource shape is empty", nil)
	}
	return res, nil
}

func dispatchAcceptDeadlineMs(trace domain.DecisionTrace, policy domain.PlatformPolicy) int64 {
	return trace.CreatedAt.Add(time.Duration(policy.AcceptTTLMs) * time.Millisecond).UnixMilli()
}

func (s *Service) reserveDispatchBudget(ctx context.Context, job domain.Job, plan dispatchPlan) error {
	if job.BudgetID == nil || *job.BudgetID == "" {
		return nil
	}
	// The durable trace timestamp owns the accept deadline. Budget accounting and
	// every pool offer replay use that one deadline instead of independent clocks.
	expiresAt := dispatchAcceptDeadlineMs(plan.trace, plan.policy)
	_, _, err := s.deps.Aux.ReserveBudget(ctx, *job.BudgetID, plan.attempt.ID, job.EstimatedUnits, expiresAt)
	if errors.Is(err, redisstore.ErrDupReservation) {
		return nil
	}
	return translateError(err)
}
