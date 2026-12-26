package control

import (
	"context"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func (s *Service) syncCancelledJobProjection(ctx context.Context, next domain.Job) error {
	if next.State != domain.JobCancelled || s.deps.Attempts == nil {
		return nil
	}
	_, err := s.deps.Attempts.ActivateAttemptCancellation(ctx, next.PoolID, dispatchAttemptID(next.ID), next.ID, s.deps.AttemptPin)
	return translateError(err)
}

func (s *Service) afterJobPutSave(ctx context.Context, _, next domain.Job) error {
	return s.syncCancelledJobProjection(ctx, next)
}

func (s *Service) activateCommittedCancellation(ctx context.Context, job domain.Job) {
	if job.State != domain.JobCancelled || s.deps.Attempts == nil {
		return
	}
	// Superseded jobs are already committed as JobCancelled by CreateJobAdmission.
	// Post-commit activation is best-effort here because concurrent dispatch runs
	// activateCancellationAfterDispatch and node lifecycle reconciliation enforces
	// canonical JobCancelled convergence on any live attempt.
	_, _ = s.deps.Attempts.ActivateAttemptCancellation(ctx, job.PoolID, dispatchAttemptID(job.ID), job.ID, s.deps.AttemptPin)
}

func (s *Service) activateSupersededJobCancellations(ctx context.Context, superseded []domain.Job) {
	for _, existing := range superseded {
		committed := existing
		committed.State = domain.JobCancelled
		s.activateCommittedCancellation(ctx, committed)
	}
}
