package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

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
	loaded, err := s.loadDispatchCandidateSystems(ctx, candidates)
	if err != nil {
		return zero, err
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
		var policyRole, policyDigest string
		var policyEpoch int64
		if plan.policyEpoch >= 0 {
			policyRole = plan.trace.PolicyRole
			policyDigest = plan.trace.PolicyDigest
			policyEpoch = plan.policyEpoch
		}
		offer, err := s.svc.deps.Attempts.OfferAttempt(ctx, redisstore.OfferAttemptInput{
			PoolID:           job.PoolID,
			SystemID:         systemID,
			AttemptID:        plan.attempt.ID,
			JobID:            job.ID,
			BudgetID:         budgetID,
			PolicyRole:       policyRole,
			PolicyDigest:     policyDigest,
			PolicyEpoch:      policyEpoch,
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

func (s *dispatchService) loadDispatchCandidateSystems(ctx context.Context, candidates []string) ([]redisstore.LoadedEntity, error) {
	if len(candidates) <= 1 {
		return nil, nil
	}
	for _, systemID := range candidates {
		if err := domain.ValidateEntityID(domain.KindSystem, systemID); err != nil {
			return nil, badRequest(err.Error(), err)
		}
	}
	loaded, err := s.svc.deps.Aux.LoadSystemsBatch(ctx, candidates)
	if err != nil {
		return nil, translateError(err)
	}
	if len(loaded) != len(candidates) {
		return nil, fmt.Errorf("control: unexpected batch system load count %d for %d ids", len(loaded), len(candidates))
	}
	return loaded, nil
}
