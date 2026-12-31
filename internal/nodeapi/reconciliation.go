package nodeapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func terminalAttemptState(state domain.AttemptState) bool {
	return state == domain.AttemptSucceeded || state == domain.AttemptFailed || state == domain.AttemptCancelled
}

func sameInt64Ptr(a, b *int64) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func sameOutcomeClass(a, b *domain.OutcomeClass) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func sameStringPtr(a, b *string) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func sameBoolPtr(a, b *bool) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func sameJSONMap(a, b map[string]any) bool {
	araw, aerr := json.Marshal(a)
	braw, berr := json.Marshal(b)
	return aerr == nil && berr == nil && bytes.Equal(araw, braw)
}

func sameCompletionEvent(a, b domain.Event) bool {
	return a.ID == b.ID &&
		a.SchemaVersion == b.SchemaVersion &&
		a.Type == b.Type &&
		a.Shard == b.Shard &&
		sameStringPtr(a.FromSystemID, b.FromSystemID) &&
		sameStringPtr(a.ToSystemID, b.ToSystemID) &&
		sameJSONMap(a.Data, b.Data)
}

func (s *reconciliationService) reconcileTerminalAttempt(ctx context.Context, att Attempt) error {
	if !terminalAttemptState(att.State) || att.OutcomeClass == nil || att.MeasuredUsage == nil {
		return fmt.Errorf("nodeapi: terminal attempt %q lacks outcome classification or measured usage", att.ID)
	}
	if err := s.svc.reconcileCanonicalAttempt(ctx, att); err != nil {
		return err
	}
	if err := s.svc.reconcileCanonicalJob(ctx, att); err != nil {
		return err
	}
	if err := s.svc.emitAttemptCompleted(ctx, att); err != nil {
		return err
	}
	s.svc.wakePoolCapacity(ctx, att.PoolID)
	return nil
}

func (s *reconciliationService) reconcileCanonicalAttempt(ctx context.Context, att Attempt) error {
	raw, revision, err := s.svc.deps.Entities.Load(ctx, domain.KindAttempt, att.ID)
	if errors.Is(err, redisstore.ErrNotFound) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("nodeapi: load canonical attempt %q: %w", att.ID, err)
	}
	var canonical domain.Attempt
	if err := json.Unmarshal(raw, &canonical); err != nil {
		return fmt.Errorf("nodeapi: decode canonical attempt %q: %w", att.ID, err)
	}
	if err := validateLifecycleAttemptIdentity(canonical, att); err != nil {
		return err
	}
	if terminalAttemptState(canonical.State) {
		if !sameTerminalAttemptEvidence(canonical, att) {
			return fmt.Errorf("nodeapi: canonical attempt %q already has conflicting terminal evidence", att.ID)
		}
		return nil
	}
	copyTerminalAttemptEvidence(&canonical, att)
	canonical.UpdatedAt = s.svc.deps.Clock.Now().UTC()
	if err := canonical.Validate(); err != nil {
		return fmt.Errorf("nodeapi: canonical attempt %q reconciliation is invalid: %w", att.ID, err)
	}
	updated, err := json.Marshal(canonical)
	if err != nil {
		return err
	}
	if _, err := s.svc.deps.Entities.Save(ctx, domain.KindAttempt, updated, revision); err != nil {
		return fmt.Errorf("nodeapi: save canonical attempt %q: %w", att.ID, err)
	}
	return nil
}

func sameTerminalAttemptEvidence(canonical domain.Attempt, att Attempt) bool {
	sameCache := (canonical.CacheTelemetry == nil && att.CacheTelemetry == nil) ||
		(canonical.CacheTelemetry != nil && att.CacheTelemetry != nil && *canonical.CacheTelemetry == *att.CacheTelemetry)
	return canonical.State == att.State &&
		sameOutcomeClass(canonical.OutcomeClass, att.OutcomeClass) &&
		sameInt64Ptr(canonical.MeasuredUsage, att.MeasuredUsage) &&
		sameInt64Ptr(canonical.MeasuredDurationMS, att.MeasuredDurationMS) &&
		sameBoolPtr(canonical.LogComplete, att.LogComplete) &&
		sameStringPtr(canonical.ExecutorDigest, att.ExecutorDigest) &&
		sameCache
}

func copyTerminalAttemptEvidence(canonical *domain.Attempt, att Attempt) {
	canonical.State = att.State
	class := *att.OutcomeClass
	canonical.OutcomeClass = &class
	measured := *att.MeasuredUsage
	canonical.MeasuredUsage = &measured
	if att.MeasuredDurationMS != nil {
		duration := *att.MeasuredDurationMS
		canonical.MeasuredDurationMS = &duration
	}
	if att.LogComplete != nil {
		logComplete := *att.LogComplete
		canonical.LogComplete = &logComplete
	}
	if att.ExecutorDigest != nil {
		digest := *att.ExecutorDigest
		canonical.ExecutorDigest = &digest
	}
	if att.CacheTelemetry != nil {
		ct := *att.CacheTelemetry
		canonical.CacheTelemetry = &ct
	}
}

func terminalJobEvent(state domain.AttemptState) (domain.JobEvent, error) {
	switch state {
	case domain.AttemptSucceeded:
		return domain.JobSucceed, nil
	case domain.AttemptFailed:
		return domain.JobFail, nil
	case domain.AttemptCancelled:
		return domain.JobCancel, nil
	default:
		return "", fmt.Errorf("nodeapi: attempt state %q is not terminal", state)
	}
}

func advanceJobTerminalLifecycle(job *domain.Job, att Attempt) error {
	event, err := terminalJobEvent(att.State)
	if err != nil {
		return err
	}
	if att.State == domain.AttemptCancelled && att.claimedAtMs == 0 {
		// Accept-lease expiry cancels an offered attempt before runner acceptance.
		// Cancellation is legal directly from every nonterminal Job state.
		return job.Apply(event)
	}
	if att.claimedAtMs == 0 {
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
	return job.Apply(event)
}

func reconcileTerminalCanonicalJob(job domain.Job, att Attempt) (bool, error) {
	switch job.State {
	case domain.JobSucceeded, domain.JobFailed, domain.JobCancelled:
	default:
		return false, nil
	}
	if job.State == domain.JobCancelled && (att.State == domain.AttemptSucceeded || att.State == domain.AttemptFailed) {
		// A running attempt may finish naturally before post-commit
		// cancellation reaches the pool slot. Preserve canonical
		// JobCancelled while allowing attempt.completed telemetry and
		// budget settlement to converge.
		return true, nil
	}
	if job.State != domain.JobState(att.State) {
		return true, fmt.Errorf("nodeapi: canonical job %q already has conflicting terminal state %q", job.ID, job.State)
	}
	return true, nil
}

func (s *reconciliationService) reconcileCanonicalJob(ctx context.Context, att Attempt) error {
	raw, revision, err := s.svc.deps.Entities.Load(ctx, domain.KindJob, att.JobID)
	if errors.Is(err, redisstore.ErrNotFound) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("nodeapi: load canonical job %q: %w", att.JobID, err)
	}
	var job domain.Job
	if err := json.Unmarshal(raw, &job); err != nil {
		return fmt.Errorf("nodeapi: decode canonical job %q: %w", att.JobID, err)
	}
	if done, err := reconcileTerminalCanonicalJob(job, att); done || err != nil {
		if err == nil {
			s.svc.wakeBufferedSchedulesForJob(ctx, job.ID)
		}
		return err
	}
	if att.State == domain.AttemptCancelled {
		if handled, err := s.svc.maybeRequeuePreemptedVictim(ctx, job, revision, att); handled || err != nil {
			return err
		}
	}
	return s.persistTerminalCanonicalJob(ctx, job, revision, att)
}

func (s *reconciliationService) persistTerminalCanonicalJob(ctx context.Context, job domain.Job, revision int64, att Attempt) error {
	expected := domain.JobState(att.State)
	oldAdmissionClass := nodeJobAdmissionClass(job.State)
	if err := advanceJobTerminalLifecycle(&job, att); err != nil {
		return fmt.Errorf("nodeapi: replay canonical job %q terminal lifecycle to %q: %w", job.ID, expected, err)
	}
	if job.State != expected {
		return fmt.Errorf("nodeapi: canonical job %q terminal lifecycle reached %q, want %q", job.ID, job.State, expected)
	}
	job.Revision = revision + 1
	job.UpdatedAt = s.svc.deps.Clock.Now().UTC()
	if err := job.Validate(); err != nil {
		return fmt.Errorf("nodeapi: canonical job %q reconciliation is invalid: %w", job.ID, err)
	}
	updated, err := json.Marshal(job)
	if err != nil {
		return err
	}
	saver, ok := s.svc.deps.Entities.(jobAdmissionSaver)
	if !ok {
		return fmt.Errorf("nodeapi: entity store does not support atomic job admission reconciliation")
	}
	if _, err := saver.SaveJobAdmission(ctx, updated, revision, job.TenantID, oldAdmissionClass, nodeJobAdmissionClass(expected)); err != nil {
		return fmt.Errorf("nodeapi: save canonical job %q: %w", job.ID, err)
	}
	s.svc.wakeBufferedSchedulesForJob(ctx, job.ID)
	return nil
}

type jobAdmissionSaver interface {
	SaveJobAdmission(ctx context.Context, payload json.RawMessage, ifMatch int64, tenantID, oldClass, newClass string) (int64, error)
}

type scheduleBufferedWaitWaker interface {
	WakeSchedulesForJob(ctx context.Context, jobID string) (int, error)
}

type poolCapacityWaker interface {
	SignalPoolCapacityWake(ctx context.Context, poolID string) error
}

type poolPreemptionStore interface {
	LoadAttemptPreemption(ctx context.Context, poolID, attemptID string) (redisstore.PreemptionRecord, bool, error)
	CompleteAttemptPreemption(ctx context.Context, poolID, attemptID, jobID string, nextGen, preemptCount int64) error
	EnqueuePoolBacklog(ctx context.Context, poolID, jobID, tenantID string, priority int64, frontOfTier bool) (bool, error)
}

func (s *reconciliationService) wakePoolCapacity(ctx context.Context, poolID string) {
	if poolID == "" {
		return
	}
	if s.svc.deps.OnPoolCapacityWake != nil {
		s.svc.deps.OnPoolCapacityWake(ctx, poolID)
		return
	}
	if waker, ok := s.svc.deps.Entities.(poolCapacityWaker); ok {
		_ = waker.SignalPoolCapacityWake(ctx, poolID)
	}
}

func (s *reconciliationService) attemptHasActivePreemption(ctx context.Context, poolID, attemptID string) (bool, error) {
	ps, ok := s.svc.deps.Entities.(poolPreemptionStore)
	if !ok {
		return false, nil
	}
	_, found, err := ps.LoadAttemptPreemption(ctx, poolID, attemptID)
	return found, err
}

func requeuePreemptedJob(job *domain.Job) error {
	switch job.State {
	case domain.JobQueued:
		return nil
	case domain.JobDispatching, domain.JobReconciling:
		return job.Apply(domain.JobRequeue)
	case domain.JobRunning:
		if err := job.Apply(domain.JobLoseLease); err != nil {
			return err
		}
		return job.Apply(domain.JobRequeue)
	default:
		return fmt.Errorf("nodeapi: cannot requeue preempted job %q from state %q", job.ID, job.State)
	}
}

func (s *reconciliationService) maybeRequeuePreemptedVictim(ctx context.Context, job domain.Job, revision int64, att Attempt) (bool, error) {
	ps, ok := s.svc.deps.Entities.(poolPreemptionStore)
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
	rec, found, err := ps.LoadAttemptPreemption(ctx, poolID, att.ID)
	if err != nil {
		return false, fmt.Errorf("nodeapi: load preemption record for attempt %q: %w", att.ID, err)
	}
	if !found {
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
			return true, fmt.Errorf("nodeapi: preempted job %q requeue is invalid: %w", job.ID, err)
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
			return true, fmt.Errorf("nodeapi: save requeued victim job %q: %w", job.ID, err)
		}
	}
	if _, err := ps.EnqueuePoolBacklog(ctx, poolID, job.ID, job.TenantID, job.Priority, true); err != nil {
		return true, fmt.Errorf("nodeapi: re-enqueue preempted victim %q: %w", job.ID, err)
	}
	if err := ps.CompleteAttemptPreemption(ctx, poolID, att.ID, job.ID, rec.NextGeneration, rec.PreemptCount); err != nil {
		return true, fmt.Errorf("nodeapi: complete attempt preemption %q: %w", att.ID, err)
	}
	s.svc.emitPreemptionRequeued(ctx, job, att, poolID, rec)
	return true, nil
}

func (s *reconciliationService) emitPreemptionRequeued(ctx context.Context, job domain.Job, att Attempt, poolID string, rec redisstore.PreemptionRecord) {
	if s.svc.deps.Outbox == nil {
		return
	}
	now := s.svc.deps.Clock.Now().UTC()
	eventID := domain.DeterministicEntityID(domain.KindEvent, "nodeapi-preemption-requeued-v1", att.ID, fmt.Sprintf("%d", rec.NextGeneration))
	ev := domain.Event{
		ID:            eventID,
		SchemaVersion: domain.SchemaV1,
		Revision:      1,
		CreatedAt:     now,
		UpdatedAt:     now,
		Type:          "job.preemption.requeued",
		Provenance:    domain.EventProvenanceInternal,
		Shard:         s.svc.shardFor(job.ID),
		FromSystemID:  &att.SystemID,
		Data: map[string]any{
			"pool_id":          poolID,
			"job_id":           job.ID,
			"attempt_id":       att.ID,
			"preemptor_job_id": rec.PreemptorJobID,
			"next_generation":  rec.NextGeneration,
			"preempt_count":    rec.PreemptCount,
			"front_of_tier":    true,
		},
	}
	_ = s.svc.deps.Outbox.Append(ctx, ev)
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
	case domain.JobQueued:
		return "queued"
	case domain.JobDispatching, domain.JobRunning, domain.JobReconciling:
		return "active"
	default:
		return "none"
	}
}

func (s *reconciliationService) shardFor(key string) int64 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return int64(h.Sum32() % uint32(s.svc.cfg.EventShardCount)) //nolint:gosec // bounded integer conversion
}

func (s *reconciliationService) emitAttemptCompleted(ctx context.Context, att Attempt) error {
	now := s.svc.deps.Clock.Now().UTC()
	id := domain.DeterministicEntityID(domain.KindEvent, "node-attempt-completed-v1", att.ID)
	data := map[string]any{
		"attempt_id":     att.ID,
		"job_id":         att.JobID,
		"system_id":      att.SystemID,
		"state":          string(att.State),
		"outcome_class":  string(*att.OutcomeClass),
		"measured_usage": *att.MeasuredUsage,
	}
	if att.MeasuredDurationMS != nil {
		data["measured_duration_ms"] = *att.MeasuredDurationMS
	}
	if att.LogComplete != nil {
		data["log_complete"] = *att.LogComplete
	}
	if att.ExecutorDigest != nil {
		data["executor_digest"] = *att.ExecutorDigest
	}
	if att.CacheTelemetry != nil {
		ct := att.CacheTelemetry
		data["cache_telemetry"] = map[string]any{
			"hits": ct.Hits, "misses": ct.Misses, "remote_hits": ct.RemoteHits, "remote_misses": ct.RemoteMisses,
			"remote_download_bytes": ct.RemoteDownloadBytes, "remote_upload_bytes": ct.RemoteUploadBytes, "remote_latency_ms": ct.RemoteLatencyMS,
		}
	}
	event := domain.Event{
		ID:            id,
		SchemaVersion: domain.SchemaV1,
		Revision:      1,
		CreatedAt:     now,
		UpdatedAt:     now,
		Type:          "attempt.completed",
		Provenance:    domain.EventProvenanceInternal,
		Shard:         s.svc.shardFor(att.ID),
		FromSystemID:  &att.SystemID,
		ToSystemID:    nil,
		Data:          data,
	}
	if err := event.Validate(); err != nil {
		return fmt.Errorf("nodeapi: completion event for attempt %q is invalid: %w", att.ID, err)
	}
	raw, err := json.Marshal(event)
	if err != nil {
		return err
	}
	if err := s.svc.deps.Entities.Create(ctx, domain.KindEvent, raw); err != nil {
		if !errors.Is(err, redisstore.ErrAlreadyExists) {
			return fmt.Errorf("nodeapi: persist completion event for attempt %q: %w", att.ID, err)
		}
		existingRaw, _, loadErr := s.svc.deps.Entities.Load(ctx, domain.KindEvent, event.ID)
		if loadErr != nil {
			return fmt.Errorf("nodeapi: load existing completion event for attempt %q: %w", att.ID, loadErr)
		}
		var existing domain.Event
		if err := json.Unmarshal(existingRaw, &existing); err != nil {
			return fmt.Errorf("nodeapi: decode existing completion event for attempt %q: %w", att.ID, err)
		}
		if !sameCompletionEvent(existing, event) {
			return fmt.Errorf("nodeapi: existing completion event for attempt %q has conflicting evidence", att.ID)
		}
		if existing.Provenance == "" {
			existing.Provenance = domain.EventProvenanceInternal
		}
		event = existing
	}
	if err := s.svc.deps.Outbox.Append(ctx, event); err != nil {
		return fmt.Errorf("nodeapi: append completion event for attempt %q: %w", att.ID, err)
	}
	return nil
}
