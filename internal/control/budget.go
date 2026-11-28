package control

import (
	"context"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// AttemptBudgetSettlement reports the idempotent settlement outcome for one
// budget touched by an attempt.
type AttemptBudgetSettlement struct {
	BudgetID string
	Applied  bool
	Spent    int64
}

// ReserveAttemptBudget reserves the attempt's estimated units in the job's
// budget. The attempt ID is the reservation ID in the {bud:<bid>} slot. A
// crash after reservation is bounded by the caller-supplied TTL and reaper.
// System budget_ref remains an ILB grouping/placement input here; charging it
// requires a rate-card/unit conversion contract and is deliberately separate.
func (s *Service) ReserveAttemptBudget(ctx context.Context, attemptID string, ttl time.Duration) error {
	if ttl < time.Millisecond {
		return badRequest("budget reservation ttl must be at least 1ms", redisstore.ErrBadInput)
	}
	attempt, job, err := s.loadAttemptBudgetContext(ctx, attemptID)
	if err != nil {
		return err
	}
	budgetIDs := attemptBudgetIDs(job)
	for _, budgetID := range budgetIDs {
		reservation, err := domain.NewBudgetReservation(attempt.ID, budgetID, job.ID, attempt.EstimatedUnits, s.nowUTC().Add(ttl).UnixMilli())
		if err != nil {
			return badRequest(err.Error(), err)
		}
		if err := reservation.Validate(); err != nil {
			return badRequest(err.Error(), err)
		}
		if _, _, err := s.deps.Aux.ReserveBudget(ctx, budgetID, reservation.ID, reservation.EstimatedUnits, reservation.ExpiresAtMs); err != nil {
			return translateError(err)
		}
	}
	return nil
}

// ReleaseAttemptBudget idempotently releases all live reservations for an
// attempt that never consumed budget. Missing reservations are success.
func (s *Service) ReleaseAttemptBudget(ctx context.Context, attemptID string) error {
	_, job, err := s.loadAttemptBudgetContext(ctx, attemptID)
	if err != nil {
		return err
	}
	var first error
	for _, budgetID := range attemptBudgetIDs(job) {
		if _, err := s.deps.Aux.ReleaseBudget(ctx, budgetID, attemptID); err != nil && first == nil {
			first = translateError(err)
		}
	}
	return first
}

// SettleAttemptBudget idempotently converts all reservations for an attempt
// into actual spend. A missing reservation is fail-closed: silently settling
// it would corrupt the budget ledger after expiry or incomplete recovery.
func (s *Service) SettleAttemptBudget(ctx context.Context, attemptID string, actualUnits int64) ([]AttemptBudgetSettlement, error) {
	if actualUnits < 0 {
		return nil, badRequest("actual units must be >= 0", redisstore.ErrBadActual)
	}
	_, job, err := s.loadAttemptBudgetContext(ctx, attemptID)
	if err != nil {
		return nil, err
	}
	budgetIDs := attemptBudgetIDs(job)
	out := make([]AttemptBudgetSettlement, 0, len(budgetIDs))
	for _, budgetID := range budgetIDs {
		applied, spent, err := s.deps.Aux.SettleBudget(ctx, budgetID, attemptID, actualUnits)
		if err != nil {
			return out, translateError(err)
		}
		out = append(out, AttemptBudgetSettlement{BudgetID: budgetID, Applied: applied, Spent: spent})
	}
	return out, nil
}

func (s *Service) loadAttemptBudgetContext(ctx context.Context, attemptID string) (domain.Attempt, domain.Job, error) {
	var zeroAttempt domain.Attempt
	var zeroJob domain.Job
	if err := domain.ValidateEntityID(domain.KindAttempt, attemptID); err != nil {
		return zeroAttempt, zeroJob, badRequest(err.Error(), err)
	}
	attempt, _, err := getEntity[domain.Attempt](ctx, s, domain.KindAttempt, attemptID)
	if err != nil {
		return zeroAttempt, zeroJob, err
	}
	job, _, err := getEntity[domain.Job](ctx, s, domain.KindJob, attempt.JobID)
	if err != nil {
		return zeroAttempt, zeroJob, err
	}
	return attempt, job, nil
}

func attemptBudgetIDs(job domain.Job) []string {
	if job.BudgetID == nil || *job.BudgetID == "" {
		return nil
	}
	return []string{*job.BudgetID}
}
