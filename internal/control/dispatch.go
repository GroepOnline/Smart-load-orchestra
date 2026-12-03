package control

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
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

func (s *Service) prepareDispatch(ctx context.Context, job domain.Job) (dispatchPlan, error) {
	var zero dispatchPlan
	policy, _, err := s.loadActivePolicy(ctx)
	if err != nil {
		return zero, err
	}
	if s.deps.Attempts == nil {
		return zero, fmt.Errorf("control: live dispatch requires an attempt offer store")
	}
	dec, err := s.placeJob(ctx, job)
	if err != nil {
		return zero, err
	}
	isolation, err := s.dispatchIsolation(ctx, job.ProfileID)
	if err != nil {
		return zero, err
	}
	now := s.nowUTC()
	traceID, err := s.deps.IDs.NewEntityID(domain.KindDecisionTrace)
	if err != nil {
		return zero, err
	}
	trace := toDomainTrace(traceID, job.ID, dec.Trace, now)
	traceRaw, err := json.Marshal(trace)
	if err != nil {
		return zero, err
	}
	if err := s.validateRawAndDomain(ctx, domain.KindDecisionTrace, traceRaw, trace.Validate); err != nil {
		return zero, err
	}
	attemptID, err := s.deps.IDs.NewEntityID(domain.KindAttempt)
	if err != nil {
		return zero, err
	}
	attempt := domain.Attempt{
		Envelope: domain.Envelope{
			ID:            attemptID,
			SchemaVersion: domain.SchemaV1,
			Revision:      1,
			CreatedAt:     now,
			UpdatedAt:     now,
		},
		JobID:            job.ID,
		SystemID:         dec.Chosen.SystemID,
		FenceToken:       1,
		LeaseExpiresAtMs: now.Add(time.Duration(policy.AcceptTTLMs) * time.Millisecond).UnixMilli(),
		HandoffMode:      job.HandoffMode,
		IsolationClass:   isolation,
		EstimatedUnits:   job.EstimatedUnits,
		State:            domain.AttemptOffered,
	}
	attemptRaw, err := json.Marshal(attempt)
	if err != nil {
		return zero, err
	}
	if err := s.validateRawAndDomain(ctx, domain.KindAttempt, attemptRaw, attempt.Validate); err != nil {
		return zero, err
	}
	return dispatchPlan{
		policy:     policy,
		trace:      trace,
		traceRaw:   traceRaw,
		attempt:    attempt,
		attemptRaw: attemptRaw,
		systemID:   dec.Chosen.SystemID,
	}, nil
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
	// runtime mutation and is independently recoverable by id/traces.
	if err := s.persistDecisionTrace(ctx, MutateOptions{}, plan.trace.ID, plan.trace, plan.traceRaw, job.ID); err != nil {
		return err
	}
	if err := s.deps.Entities.Create(ctx, domain.KindAttempt, plan.attemptRaw); err != nil {
		return translateError(err)
	}
	if err := s.deps.Attempts.OfferAttempt(ctx, job.PoolID, plan.systemID, plan.attempt.ID, job.ID, job.HandoffMode, plan.attempt.IsolationClass, job.EstimatedUnits, s.deps.AttemptPin); err != nil {
		return translateError(err)
	}
	if err := s.reserveDispatchBudget(ctx, job, plan); err != nil {
		return err
	}
	return s.emitEvent(ctx, "attempt.offered", plan.attempt.ID, nil, &plan.systemID, map[string]any{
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
	return translateError(err)
}
