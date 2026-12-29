package control

import (
	"context"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func (s *jobLifecycleService) syncCancelledJobProjection(ctx context.Context, next domain.Job) error {
	if next.State != domain.JobCancelled || s.svc.deps.Attempts == nil {
		return nil
	}
	_, err := s.svc.deps.Attempts.ActivateAttemptCancellation(ctx, next.PoolID, dispatchAttemptID(next.ID), next.ID, s.svc.deps.AttemptPin)
	return translateError(err)
}

func (s *jobLifecycleService) syncJobTerminalProjections(ctx context.Context, next domain.Job) error {
	if err := s.svc.syncCancelledJobProjection(ctx, next); err != nil {
		return err
	}
	if jobRetryableTerminal(next.State) {
		if _, err := s.svc.deps.Aux.WakeSchedulesForJob(ctx, next.ID); err != nil {
			return translateError(err)
		}
		if len(next.DependsOn) > 0 && !skipDepPruneFromContext(ctx) {
			if _, err := s.svc.deps.Aux.PruneWaitingDependentJob(ctx, next.ID, jobDependencyUpstreamIDs(next.DependsOn), false); err != nil {
				return translateError(err)
			}
		}
	}
	return nil
}

func (s *jobLifecycleService) wakeSchedulesForDeletedJob(ctx context.Context, jobID string) error {
	_, err := s.svc.deps.Aux.WakeSchedulesForJob(ctx, jobID)
	return translateError(err)
}

func (s *jobLifecycleService) afterJobPutSave(ctx context.Context, _, next domain.Job) error {
	return s.svc.syncJobTerminalProjections(ctx, next)
}

func (s *jobLifecycleService) activateCommittedCancellation(ctx context.Context, job domain.Job) {
	if job.State != domain.JobCancelled {
		return
	}
	if s.svc.deps.Attempts != nil {
		// Superseded jobs are already committed as JobCancelled by CreateJobAdmission.
		// Post-commit activation is best-effort here because concurrent dispatch runs
		// activateCancellationAfterDispatch and node lifecycle reconciliation enforces
		// canonical JobCancelled convergence on any live attempt.
		_, _ = s.svc.deps.Attempts.ActivateAttemptCancellation(ctx, job.PoolID, dispatchAttemptID(job.ID), job.ID, s.svc.deps.AttemptPin)
	}
	_, _ = s.svc.deps.Aux.WakeSchedulesForJob(ctx, job.ID)
}

func (s *jobLifecycleService) activateSupersededJobCancellations(ctx context.Context, superseded []domain.Job) {
	for _, existing := range superseded {
		committed := existing
		committed.State = domain.JobCancelled
		s.svc.activateCommittedCancellation(ctx, committed)
	}
}
