package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type poolBacklogEnqueuer interface {
	EnqueuePoolBacklog(ctx context.Context, poolID, jobID, tenantID string, priority int64, frontOfTier bool) (bool, error)
}

func (s *drainReconciliationService) maybeRequeueDrainEvictedJob(ctx context.Context, job domain.Job, revision int64, att Attempt) (bool, error) {
	if att.OutcomeClass == nil || *att.OutcomeClass != domain.OutcomeClassEvicted {
		return false, nil
	}
	// User cancellation always takes precedence over drain eviction.
	if att.cancelRequested || job.State == domain.JobCancelled {
		return false, nil
	}
	return s.svc.requeueDrainJob(ctx, job, revision, att, "drain_eviction")
}

func (s *drainReconciliationService) requeueDrainReapedJob(ctx context.Context, att Attempt) error {
	if att.cancelRequested {
		return nil
	}
	raw, revision, err := s.svc.deps.Entities.Load(ctx, domain.KindJob, att.JobID)
	if errors.Is(err, redisstore.ErrNotFound) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("nodeapi: load canonical job %q for drain reap requeue: %w", att.JobID, err)
	}
	var job domain.Job
	if err := json.Unmarshal(raw, &job); err != nil {
		return fmt.Errorf("nodeapi: decode canonical job %q for drain reap requeue: %w", att.JobID, err)
	}
	switch job.State {
	case domain.JobSucceeded, domain.JobFailed, domain.JobCancelled:
		s.svc.wakeBufferedSchedulesForJob(ctx, job.ID)
		return nil
	default:
	}
	_, err = s.svc.requeueDrainJob(ctx, job, revision, att, "drain_deadline_exceeded")
	return err
}

func (s *drainReconciliationService) requeueDrainJob(ctx context.Context, job domain.Job, revision int64, att Attempt, reason string) (bool, error) {
	enqueuer, ok := s.svc.deps.Entities.(poolBacklogEnqueuer)
	if !ok {
		return false, nil
	}
	poolID := att.PoolID
	if poolID == "" {
		poolID = job.PoolID
	}
	if poolID == "" {
		return false, nil
	}
	oldAdmissionClass := nodeJobAdmissionClass(job.State)
	prevState := job.State
	if err := requeuePreemptedJob(&job); err != nil {
		return true, err
	}
	if job.State != prevState {
		job.Revision = revision + 1
		job.UpdatedAt = s.svc.deps.Clock.Now().UTC()
		if err := job.Validate(); err != nil {
			return true, fmt.Errorf("nodeapi: drain-evicted job %q requeue is invalid: %w", job.ID, err)
		}
		updated, err := json.Marshal(job)
		if err != nil {
			return true, err
		}
		saver, ok := s.svc.deps.Entities.(jobAdmissionSaver)
		if !ok {
			return true, fmt.Errorf("nodeapi: entity store does not support atomic job admission reconciliation")
		}
		if _, err := saver.SaveJobAdmission(ctx, updated, revision, job.TenantID, oldAdmissionClass, nodeJobAdmissionClass(domain.JobQueued)); err != nil {
			return true, fmt.Errorf("nodeapi: save drain-requeued job %q: %w", job.ID, err)
		}
	}
	if _, err := enqueuer.EnqueuePoolBacklog(ctx, poolID, job.ID, job.TenantID, job.Priority, true); err != nil {
		return true, fmt.Errorf("nodeapi: re-enqueue drain-evicted job %q: %w", job.ID, err)
	}
	s.svc.wakePoolCapacity(ctx, poolID)
	if err := s.svc.emitDrainRequeued(ctx, job, att, poolID, reason); err != nil {
		return true, err
	}
	return true, nil
}

func (s *drainReconciliationService) emitDrainRequeued(ctx context.Context, job domain.Job, att Attempt, poolID, reason string) error {
	if s.svc.deps.Outbox == nil {
		return nil
	}
	now := s.svc.deps.Clock.Now().UTC()
	eventID := domain.DeterministicEntityID(domain.KindEvent, "nodeapi-drain-requeued-v1", att.ID)
	ev := domain.Event{
		ID:            eventID,
		SchemaVersion: domain.SchemaV1,
		Revision:      1,
		CreatedAt:     now,
		UpdatedAt:     now,
		Type:          "job.drain.requeued",
		Provenance:    domain.EventProvenanceInternal,
		Shard:         s.svc.shardFor(job.ID),
		FromSystemID:  &att.SystemID,
		Data: map[string]any{
			"pool_id":       poolID,
			"job_id":        job.ID,
			"attempt_id":    att.ID,
			"reason":        reason,
			"front_of_tier": true,
		},
	}
	if err := s.svc.deps.Outbox.Append(ctx, ev); err != nil {
		return fmt.Errorf("nodeapi: append drain_requeued event for attempt %q: %w", att.ID, err)
	}
	return nil
}
