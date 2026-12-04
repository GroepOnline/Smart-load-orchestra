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
	policy     domain.PlatformPolicy
	trace      domain.DecisionTrace
	traceRaw   json.RawMessage
	attempt    domain.Attempt
	attemptRaw json.RawMessage
	systemID   string
}

// dispatchAcceptedJob performs the live M4 control-side dispatch transition:
// deterministic ILB placement, durable DecisionTrace, Attempt entity creation,
// pool-slot offered-attempt projection and budget reservation. Shadow/canary
// modes intentionally do not create runtime capacity mutations.
func (s *Service) dispatchAcceptedJob(ctx context.Context, job domain.Job, dispatchMode domain.DispatchMode) error {
	if dispatchMode != domain.DispatchLive {
		return nil
	}
	plan, err := s.prepareDispatch(ctx, job)
	if err != nil {
		return err
	}
	return s.persistDispatch(ctx, job, plan)
}

func dispatchTraceID(jobID string) string {
	return deterministicEntityID(domain.KindDecisionTrace, "dispatch", "trace", jobID)
}

func dispatchAttemptID(jobID string) string {
	return deterministicEntityID(domain.KindAttempt, "dispatch", "attempt", jobID)
}

func (s *Service) prepareDispatch(ctx context.Context, job domain.Job) (dispatchPlan, error) {
	var zero dispatchPlan
	policy, _, err := s.loadActivePolicy(ctx)
	if err != nil {
		return zero, err
	}
	if s.deps.Attempts == nil {
		return zero, fmt.Errorf("control: live dispatch requires an attempt offer store")
	}
	traceID := dispatchTraceID(job.ID)
	attemptID := dispatchAttemptID(job.ID)
	if recovered, ok, err := s.recoverDispatchPlan(ctx, job.ID, traceID, attemptID); err != nil || ok {
		recovered.policy = policy
		return recovered, err
	}
	trace, traceRaw, systemID, err := s.prepareDispatchTrace(ctx, job, traceID)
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
	return dispatchPlan{trace: trace, traceRaw: traceRaw, attempt: attempt, attemptRaw: attemptRaw, systemID: attempt.SystemID}, true, nil
}

func (s *Service) prepareDispatchTrace(ctx context.Context, job domain.Job, traceID string) (domain.DecisionTrace, json.RawMessage, string, error) {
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
	// Persist the trace first: it is the durable explanation for every later
	// runtime mutation and lets recovery reconstruct the original placement.
	if err := s.persistDecisionTrace(ctx, MutateOptions{}, plan.trace.ID, plan.trace, plan.traceRaw, job.ID); err != nil {
		return err
	}
	if err := s.deps.Entities.Create(ctx, domain.KindAttempt, plan.attemptRaw); err != nil && !errors.Is(err, redisstore.ErrAlreadyExists) {
		return translateError(err)
	}
	if err := s.deps.Attempts.OfferAttempt(ctx, job.PoolID, plan.systemID, plan.attempt.ID, job.ID, job.HandoffMode, plan.attempt.IsolationClass, job.EstimatedUnits, s.deps.AttemptPin); err != nil && !errors.Is(err, redisstore.ErrAttemptExists) {
		return translateError(err)
	}
	if err := s.reserveDispatchBudget(ctx, job, plan); err != nil {
		return err
	}
	return s.emitEventWithID(ctx, deterministicEventID("control-attempt-offered-v1", plan.attempt.ID), "attempt.offered", plan.attempt.ID, nil, &plan.systemID, map[string]any{
		"attempt_id": plan.attempt.ID,
		"job_id":     job.ID,
		"system_id":  plan.systemID,
		"trace_id":   plan.trace.ID,
	})
}

func (s *Service) reserveDispatchBudget(ctx context.Context, job domain.Job, plan dispatchPlan) error {
	if job.BudgetID == nil || *job.BudgetID == "" {
		return nil
	}
	expiresAt := plan.attempt.CreatedAt.Add(time.Duration(plan.policy.RunningLeaseTTLMs) * time.Millisecond).UnixMilli()
	_, _, err := s.deps.Aux.ReserveBudget(ctx, *job.BudgetID, plan.attempt.ID, job.EstimatedUnits, expiresAt)
	if errors.Is(err, redisstore.ErrDupReservation) {
		return nil
	}
	return translateError(err)
}
