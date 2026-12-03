package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// dispatchAcceptedJob performs the live M4 control-side dispatch transition:
// deterministic ILB placement, durable DecisionTrace, Attempt entity creation,
// pool-slot offered-attempt projection and budget reservation. Shadow/canary
// modes intentionally do not create runtime capacity mutations.
func (s *Service) dispatchAcceptedJob(ctx context.Context, job domain.Job, dispatchMode domain.DispatchMode) error {
	if dispatchMode != domain.DispatchLive {
		return nil
	}
	policy, _, err := s.loadActivePolicy(ctx)
	if err != nil {
		return err
	}
	if s.deps.Attempts == nil {
		return fmt.Errorf("control: live dispatch requires an attempt offer store")
	}
	in, err := s.buildScheduleInput(ctx, job)
	if err != nil {
		return err
	}
	dec, schedErr := s.scheduler.Schedule(in)
	if schedErr != nil {
		return translateError(schedErr)
	}
	if dec.Chosen.SystemID == "" {
		return conflict(ErrCodeStateConflict, "live dispatch selected no system", nil)
	}
	profile, _, err := getEntity[domain.ExecutionProfile](ctx, s, domain.KindExecutionProfile, job.ProfileID)
	if err != nil {
		return err
	}
	if len(profile.PreferredIsolationOrder) == 0 || profile.PreferredIsolationOrder[0] == "" {
		return unprocessable(ErrCodeUnprocessable, "execution profile has no preferred isolation", nil)
	}
	now := s.nowUTC()
	traceID, err := s.deps.IDs.NewEntityID(domain.KindDecisionTrace)
	if err != nil {
		return err
	}
	trace := toDomainTrace(traceID, job.ID, dec.Trace, now)
	traceRaw, err := json.Marshal(trace)
	if err != nil {
		return err
	}
	if err := s.validateRawAndDomain(ctx, domain.KindDecisionTrace, traceRaw, trace.Validate); err != nil {
		return err
	}
	attemptID, err := s.deps.IDs.NewEntityID(domain.KindAttempt)
	if err != nil {
		return err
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
		IsolationClass:   profile.PreferredIsolationOrder[0],
		EstimatedUnits:   job.EstimatedUnits,
		State:            domain.AttemptOffered,
	}
	attemptRaw, err := json.Marshal(attempt)
	if err != nil {
		return err
	}
	if err := s.validateRawAndDomain(ctx, domain.KindAttempt, attemptRaw, attempt.Validate); err != nil {
		return err
	}

	// Persist the trace first: it is the durable explanation for every later
	// runtime mutation and is independently recoverable by id/traces.
	if err := s.persistDecisionTrace(ctx, MutateOptions{}, traceID, trace, traceRaw, job.ID); err != nil {
		return err
	}
	if err := s.deps.Entities.Create(ctx, domain.KindAttempt, attemptRaw); err != nil {
		return translateError(err)
	}
	if err := s.deps.Attempts.OfferAttempt(ctx, job.PoolID, dec.Chosen.SystemID, attemptID, job.ID, job.HandoffMode, attempt.IsolationClass, job.EstimatedUnits, s.deps.AttemptPin); err != nil {
		return translateError(err)
	}
	if job.BudgetID != nil && *job.BudgetID != "" {
		expiresAt := now.Add(time.Duration(policy.RunningLeaseTTLMs) * time.Millisecond).UnixMilli()
		if _, _, err := s.deps.Aux.ReserveBudget(ctx, *job.BudgetID, attemptID, job.EstimatedUnits, expiresAt); err != nil {
			return translateError(err)
		}
	}
	if err := s.emitEvent(ctx, "attempt.offered", attemptID, nil, &dec.Chosen.SystemID, map[string]any{
		"attempt_id": attemptID,
		"job_id":     job.ID,
		"system_id":  dec.Chosen.SystemID,
		"trace_id":   traceID,
	}); err != nil {
		return err
	}
	return nil
}

func isDeadDispatch(err error) bool {
	var ce *ControlError
	return errors.As(err, &ce) && ce.Code == ErrCodeNotFound
}
