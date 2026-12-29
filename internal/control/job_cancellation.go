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

func (s *Service) syncJobTerminalProjections(ctx context.Context, next domain.Job) error {
	if err := s.syncCancelledJobProjection(ctx, next); err != nil {
		return err
	}
	if jobRetryableTerminal(next.State) {
		if _, err := s.deps.Aux.WakeSchedulesForJob(ctx, next.ID); err != nil {
			return translateError(err)
		}
		if len(next.DependsOn) > 0 && !skipDepPruneFromContext(ctx) {
			var pruneUpstreams []string
			if next.State != domain.JobCancelled {
				pruneUpstreams = jobDependencyUpstreamIDs(next.DependsOn)
			}
			if _, err := s.deps.Aux.PruneWaitingDependentJob(ctx, next.ID, pruneUpstreams, false); err != nil {
				return translateError(err)
			}
		}
	}
	return nil
}

func (s *Service) wakeSchedulesForDeletedJob(ctx context.Context, jobID string) error {
	_, err := s.deps.Aux.WakeSchedulesForJob(ctx, jobID)
	return translateError(err)
}

func (s *Service) afterJobPutSave(ctx context.Context, _, next domain.Job) error {
	return s.syncJobTerminalProjections(ctx, next)
}

func (s *Service) activateCommittedCancellation(ctx context.Context, job domain.Job) {
	if job.State != domain.JobCancelled {
		return
	}
	if s.deps.Attempts != nil {
		// Superseded jobs are already committed as JobCancelled by CreateJobAdmission.
		// Post-commit activation is best-effort here because concurrent dispatch runs
		// activateCancellationAfterDispatch and node lifecycle reconciliation enforces
		// canonical JobCancelled convergence on any live attempt.
		_, _ = s.deps.Attempts.ActivateAttemptCancellation(ctx, job.PoolID, dispatchAttemptID(job.ID), job.ID, s.deps.AttemptPin)
	}
	_, _ = s.deps.Aux.WakeSchedulesForJob(ctx, job.ID)
}

func (s *Service) activateSupersededJobCancellations(ctx context.Context, superseded []domain.Job) {
	for _, existing := range superseded {
		committed := existing
		committed.State = domain.JobCancelled
		s.activateCommittedCancellation(ctx, committed)
	}
}
