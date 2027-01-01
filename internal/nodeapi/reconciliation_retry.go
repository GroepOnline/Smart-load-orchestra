package nodeapi

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type jobRetryIndexEnqueuer interface {
	EnqueueJobRetry(ctx context.Context, jobID string, nextRetryAt time.Time) error
}

func advanceJobRetryWaitLifecycle(job *domain.Job, att Attempt) error {
	if att.claimedAtMs == 0 && job.State != domain.JobReconciling {
		return fmt.Errorf("nodeapi: terminal pool attempt %q lacks exact claim evidence", att.ID)
	}
	if job.State == domain.JobQueued {
		if err := job.Apply(domain.JobDispatch); err != nil {
			return err
		}
	}
	if job.State == domain.JobDispatching {
		if err := job.Apply(domain.JobAccept); err != nil {
			return err
		}
	}
	return job.Apply(domain.JobWaitRetry)
}

func deterministicRetryRandFloat64(jobID, attemptID string) func() float64 {
	return func() float64 {
		h := sha256.New()
		_, _ = h.Write([]byte("nodeapi-retry-jitter-v1:"))
		_, _ = h.Write([]byte(jobID))
		_, _ = h.Write([]byte(":"))
		_, _ = h.Write([]byte(attemptID))
		var sum [32]byte
		h.Sum(sum[:0])
		bits := binary.BigEndian.Uint64(sum[:8]) >> 11
		return float64(bits) / float64(uint64(1)<<53)
	}
}

func scheduledRetryDelay(policy *domain.RetryPolicy, completedAttempts int64, jobID, attemptID string) time.Duration {
	return policy.NextDelay(max(completedAttempts-1, 0), deterministicRetryRandFloat64(jobID, attemptID))
}

func (s *reconciliationService) maybeScheduleCanonicalJobRetry(ctx context.Context, job domain.Job, revision int64, att Attempt) (bool, error) {
	if job.State == domain.JobRetryWait {
		return true, reconcileExistingRetryWait(ctx, s, job, att)
	}
	if att.State != domain.AttemptFailed || att.OutcomeClass == nil || job.RetryPolicy == nil {
		return false, nil
	}
	completedAttempts := job.AttemptCount + 1
	if completedAttempts >= job.RetryPolicy.EffectiveMaxAttempts() {
		return false, nil
	}
	if !job.RetryPolicy.ShouldRetry(*att.OutcomeClass) {
		return false, nil
	}
	originalJob := job
	oldAdmissionClass := nodeJobAdmissionClass(job.State)
	if err := advanceJobRetryWaitLifecycle(&job, att); err != nil {
		return true, fmt.Errorf("nodeapi: replay canonical job %q retry_wait lifecycle: %w", job.ID, err)
	}
	now := s.svc.deps.Clock.Now().UTC()
	delay := scheduledRetryDelay(job.RetryPolicy, completedAttempts, job.ID, att.ID)
	nextRetryAt := now.Add(delay).UTC()
	job.AttemptCount = completedAttempts
	job.NextRetryAt = &nextRetryAt
	job.Revision = revision + 1
	job.UpdatedAt = now
	if err := job.Validate(); err != nil {
		return true, fmt.Errorf("nodeapi: canonical job %q retry_wait reconciliation is invalid: %w", job.ID, err)
	}
	updated, err := json.Marshal(job)
	if err != nil {
		return true, err
	}
	saver, ok := s.svc.deps.Entities.(jobAdmissionSaver)
	if !ok {
		return true, fmt.Errorf("nodeapi: entity store does not support atomic job admission reconciliation")
	}
	newRev, err := saver.SaveJobAdmission(ctx, updated, revision, job.TenantID, oldAdmissionClass, nodeJobAdmissionClass(domain.JobRetryWait))
	if err != nil {
		return true, fmt.Errorf("nodeapi: save retry_wait canonical job %q: %w", job.ID, err)
	}
	if err := enqueueJobRetryIndex(ctx, s, job.ID, nextRetryAt); err != nil {
		if rbErr := rollbackRetryWaitSave(ctx, saver, originalJob, newRev, oldAdmissionClass); rbErr != nil {
			return true, fmt.Errorf("%w (rollback failed: %w)", err, rbErr)
		}
		return true, err
	}
	if err := emitJobRetryScheduled(ctx, s, job, att, nextRetryAt, delay); err != nil {
		return true, err
	}
	return true, nil
}

func rollbackRetryWaitSave(ctx context.Context, saver jobAdmissionSaver, original domain.Job, currentRev int64, oldAdmissionClass string) error {
	restored := original
	restored.Revision = currentRev + 1
	raw, err := json.Marshal(restored)
	if err != nil {
		return err
	}
	_, err = saver.SaveJobAdmission(ctx, raw, currentRev, restored.TenantID, nodeJobAdmissionClass(domain.JobRetryWait), oldAdmissionClass)
	return err
}

func reconcileExistingRetryWait(ctx context.Context, s *reconciliationService, job domain.Job, att Attempt) error {
	if job.NextRetryAt == nil {
		return nil
	}
	if err := enqueueJobRetryIndex(ctx, s, job.ID, *job.NextRetryAt); err != nil {
		return err
	}
	if job.RetryPolicy == nil || att.OutcomeClass == nil {
		return nil
	}
	delay := scheduledRetryDelay(job.RetryPolicy, job.AttemptCount, job.ID, att.ID)
	return emitJobRetryScheduled(ctx, s, job, att, *job.NextRetryAt, delay)
}

func enqueueJobRetryIndex(ctx context.Context, s *reconciliationService, jobID string, nextRetryAt time.Time) error {
	enqueuer, ok := s.svc.deps.Entities.(jobRetryIndexEnqueuer)
	if !ok {
		return nil
	}
	if err := enqueuer.EnqueueJobRetry(ctx, jobID, nextRetryAt); err != nil {
		return fmt.Errorf("nodeapi: enqueue retry index for job %q: %w", jobID, err)
	}
	return nil
}

func emitJobRetryScheduled(ctx context.Context, s *reconciliationService, job domain.Job, att Attempt, nextRetryAt time.Time, delay time.Duration) error {
	if s.svc.deps.Outbox == nil {
		return nil
	}
	now := s.svc.deps.Clock.Now().UTC()
	eventID := domain.DeterministicEntityID(domain.KindEvent, "nodeapi-job-retry-scheduled-v1", att.ID)
	ev := domain.Event{
		ID:            eventID,
		SchemaVersion: domain.SchemaV1,
		Revision:      1,
		CreatedAt:     now,
		UpdatedAt:     now,
		Type:          "job.retry_scheduled",
		Provenance:    domain.EventProvenanceInternal,
		Shard:         s.svc.shardFor(job.ID),
		FromSystemID:  &att.SystemID,
		Data: map[string]any{
			"job_id":        job.ID,
			"attempt_id":    att.ID,
			"attempt_count": job.AttemptCount,
			"max_attempts":  job.RetryPolicy.EffectiveMaxAttempts(),
			"outcome_class": string(*att.OutcomeClass),
			"delay_ms":      delay.Milliseconds(),
			"next_retry_at": nextRetryAt.Format(time.RFC3339Nano),
		},
	}
	if err := s.svc.deps.Outbox.Append(ctx, ev); err != nil {
		return fmt.Errorf("nodeapi: append retry_scheduled event for attempt %q: %w", att.ID, err)
	}
	return nil
}

func (s *reconciliationService) wakeBufferedSchedulesForJob(ctx context.Context, jobID string) {
	waker, ok := s.svc.deps.Entities.(scheduleBufferedWaitWaker)
	if !ok {
		return
	}
	if _, err := waker.WakeSchedulesForJob(ctx, jobID); err != nil && s.svc.cfg.Logger != nil {
		s.svc.cfg.Logger.WarnContext(ctx, "nodeapi: wake buffered schedules deferred", "job_id", jobID, "error", err)
	}
}

func nodeJobAdmissionClass(state domain.JobState) string {
	switch state {
	case domain.JobQueued, domain.JobRetryWait:
		return "queued"
	case domain.JobDispatching, domain.JobRunning, domain.JobReconciling:
		return "active"
	default:
		return "none"
	}
}
