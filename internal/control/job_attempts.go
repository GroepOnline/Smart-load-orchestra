package control

import (
	"context"
	"errors"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type jobAttemptLatestReader interface {
	LatestJobAttemptID(ctx context.Context, jobID string) (string, bool, error)
}

func (s *jobLifecycleService) getJobWithLatestAttempt(ctx context.Context, id string) (domain.Job, int64, error) {
	job, rev, err := getEntity[domain.Job](ctx, s.svc, domain.KindJob, id)
	if err != nil {
		return domain.Job{}, 0, err
	}
	if err := s.svc.populateJobLatestAttemptID(ctx, &job); err != nil {
		return domain.Job{}, 0, err
	}
	return job, rev, nil
}

func (s *jobLifecycleService) populateJobLatestAttemptID(ctx context.Context, job *domain.Job) error {
	if job == nil || job.ID == "" {
		return nil
	}
	job.LatestAttemptID = nil
	if reader, ok := s.svc.deps.Entities.(jobAttemptLatestReader); ok {
		attID, found, err := reader.LatestJobAttemptID(ctx, job.ID)
		if err != nil {
			return translateError(err)
		}
		if found {
			job.LatestAttemptID = &attID
			return nil
		}
	}
	// Fallback O(1) check for deterministic dispatch attempt IDs in case
	// the backing store is a minimal mock or predates the secondary index.
	maxSeq := max(job.AttemptCount+1, 1)
	for seq := maxSeq; seq >= 1; seq-- {
		attID := dispatchAttemptID(job.ID, seq)
		if _, _, err := s.svc.deps.Entities.Load(ctx, domain.KindAttempt, attID); err == nil {
			job.LatestAttemptID = &attID
			return nil
		} else if !errors.Is(err, redisstore.ErrNotFound) {
			return translateError(err)
		}
	}
	return nil
}
