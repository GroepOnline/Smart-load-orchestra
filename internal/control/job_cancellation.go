package control

import (
	"context"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func (s *jobLifecycleService) syncCancelledJobProjection(ctx context.Context, prev *domain.Job, next domain.Job) error {
	if next.State != domain.JobCancelled {
		return nil
	}
	if err := s.svc.deps.Aux.RemoveJobRetry(ctx, next.ID); err != nil {
		return translateError(err)
	}
	if next.IsApprovalGate() {
		return s.svc.invalidateApprovalGatePendingApproval(ctx, next.ID)
	}
	if next.PoolID != "" {
		if _, err := s.svc.deps.Aux.RemovePoolBacklog(ctx, next.PoolID, next.ID, next.TenantID); err != nil {
			return translateError(err)
		}
	}
	if s.svc.deps.Attempts == nil || next.PoolID == "" {
		return nil
	}
	var attID string
	if prev != nil && prev.State == domain.JobQueued && prev.Revision == 1 {
		attID = dispatchAttemptID(next.ID)
	} else {
		attID = s.svc.cancellationAttemptID(ctx, next.ID)
	}
	_, err := s.svc.deps.Attempts.ActivateAttemptCancellation(ctx, next.PoolID, attID, next.ID, s.svc.deps.AttemptPin)
	return translateError(err)
}

func (s *jobLifecycleService) cancellationAttemptID(ctx context.Context, jobID string) string {
	if reader, ok := s.svc.deps.Entities.(jobAttemptLatestReader); ok {
		if latest, found, err := reader.LatestJobAttemptID(ctx, jobID); err == nil && found && latest != "" {
			return latest
		}
	}
	if reader, ok := s.svc.deps.Aux.(jobAttemptLatestReader); ok {
		if latest, found, err := reader.LatestJobAttemptID(ctx, jobID); err == nil && found && latest != "" {
			return latest
		}
	}
	return dispatchAttemptID(jobID)
}

func (s *jobLifecycleService) syncJobTerminalProjections(ctx context.Context, next domain.Job) error {
	return syncJobTerminalProjectionsWithPrev(ctx, s.svc, nil, next)
}

func syncJobTerminalProjectionsWithPrev(ctx context.Context, svc *Service, prev *domain.Job, next domain.Job) error {
	if err := svc.syncCancelledJobProjection(ctx, prev, next); err != nil {
		return err
	}
	if jobRetryableTerminal(next.State) {
		if _, err := svc.deps.Aux.WakeSchedulesForJob(ctx, next.ID); err != nil {
			return translateError(err)
		}
		if len(next.DependsOn) > 0 && !skipDepPruneFromContext(ctx) {
			if _, err := svc.deps.Aux.PruneWaitingDependentJob(ctx, next.ID, jobDependencyUpstreamIDs(next.DependsOn), false); err != nil {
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

func (s *jobLifecycleService) afterJobPutSave(ctx context.Context, prev, next domain.Job) error {
	return syncJobTerminalProjectionsWithPrev(ctx, s.svc, &prev, next)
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
		attID := s.svc.cancellationAttemptID(ctx, job.ID)
		_, _ = s.svc.deps.Attempts.ActivateAttemptCancellation(ctx, job.PoolID, attID, job.ID, s.svc.deps.AttemptPin)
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
