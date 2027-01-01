package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func activeAttemptLifecycleRank(state domain.AttemptState) (int, bool) {
	switch state {
	case domain.AttemptOffered:
		return 0, true
	case domain.AttemptClaimed:
		return 1, true
	case domain.AttemptRunning:
		return 2, true
	case domain.AttemptReconciling:
		return 3, true
	default:
		return -1, false
	}
}

func activeJobLifecycleRank(state domain.JobState) (int, bool) {
	switch state {
	case domain.JobQueued:
		return 0, true
	case domain.JobDispatching:
		return 1, true
	case domain.JobRunning:
		return 2, true
	case domain.JobReconciling:
		return 3, true
	default:
		return -1, false
	}
}

func terminalPoolAttemptState(state string) bool {
	return state == string(domain.AttemptSucceeded) || state == string(domain.AttemptFailed) || state == string(domain.AttemptCancelled)
}

func (s *attemptLifecycleService) propagateCanonicalJobCancellation(ctx context.Context, att Attempt) error {
	raw, _, err := s.svc.deps.Entities.Load(ctx, domain.KindJob, att.JobID)
	if errors.Is(err, redisstore.ErrNotFound) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("nodeapi: load canonical job %q for cancellation propagation: %w", att.JobID, err)
	}
	var job domain.Job
	if err := json.Unmarshal(raw, &job); err != nil {
		return fmt.Errorf("nodeapi: decode canonical job %q for cancellation propagation: %w", att.JobID, err)
	}
	if job.State != domain.JobCancelled {
		return nil
	}
	if att.State != domain.AttemptOffered {
		// Claimed/running cancellation is propagated to a responsive runner
		// through the same-slot cancellation marker exposed by lease mutation
		// responses. Keep this obligation open until terminal runtime evidence
		// arrives; a lost runner must not be rewritten into fabricated evidence.
		_, err := s.svc.deps.Store.ActivateAttemptCancellation(ctx, att.PoolID, att.ID, att.JobID, s.svc.cfg.WritePin)
		if err != nil {
			return fmt.Errorf("nodeapi: activate cancellation for pool attempt %q: %w", att.ID, err)
		}
		return nil
	}
	state, err := s.svc.deps.Store.CancelOfferedAttempt(ctx, att.PoolID, att.SystemID, att.ID, att.JobID, s.svc.cfg.WritePin)
	if err != nil {
		return fmt.Errorf("nodeapi: cancel offered pool attempt %q: %w", att.ID, err)
	}
	if terminalPoolAttemptState(state) {
		return nil
	}
	return fmt.Errorf("nodeapi: cancellation lost the claim race for attempt %q now in state %q", att.ID, state)
}

func (s *attemptLifecycleService) reconcileLifecycleAttempt(ctx context.Context, att Attempt) error {
	if _, ok := activeAttemptLifecycleRank(att.State); !ok {
		return fmt.Errorf("nodeapi: attempt %q has unsupported lifecycle state %q", att.ID, att.State)
	}
	if err := s.svc.propagateCanonicalJobCancellation(ctx, att); err != nil {
		return err
	}
	projected, err := s.svc.reconcileCanonicalAttemptLifecycle(ctx, att)
	if err != nil || !projected {
		return err
	}
	if att.State == domain.AttemptReconciling && att.drainReaped {
		return s.svc.requeueDrainReapedJob(ctx, att)
	}
	return s.svc.reconcileCanonicalJobLifecycle(ctx, att)
}

func validateLifecycleAttemptIdentity(canonical domain.Attempt, att Attempt) error {
	if canonical.ID != att.ID || canonical.JobID != att.JobID || canonical.SystemID != att.SystemID ||
		canonical.HandoffMode != att.HandoffMode || canonical.IsolationClass != att.IsolationClass ||
		canonical.EstimatedUnits != att.EstimatedUnits {
		return fmt.Errorf("nodeapi: canonical attempt %q identity conflicts with pool runtime evidence", att.ID)
	}
	return nil
}

func replayCanonicalAttemptClaim(canonical *domain.Attempt, att Attempt) (bool, error) {
	if canonical.State != domain.AttemptOffered {
		return false, nil
	}
	if att.claimedAtMs == 0 {
		return false, fmt.Errorf("nodeapi: pool attempt %q lacks exact claim timestamp evidence", att.ID)
	}
	if err := canonical.Apply(domain.AttemptClaim, att.claimedAtMs); err != nil {
		return false, fmt.Errorf("nodeapi: replay canonical attempt %q claim: %w", att.ID, err)
	}
	return true, nil
}

func replayCanonicalAttemptStart(canonical *domain.Attempt, att Attempt) (bool, error) {
	if canonical.State != domain.AttemptClaimed {
		return false, nil
	}
	if att.renewedAtMs == 0 {
		return false, fmt.Errorf("nodeapi: pool attempt %q lacks exact start timestamp evidence", att.ID)
	}
	if err := canonical.Apply(domain.AttemptStart, att.renewedAtMs); err != nil {
		return false, fmt.Errorf("nodeapi: replay canonical attempt %q start: %w", att.ID, err)
	}
	return true, nil
}

func replayCanonicalAttemptLeaseLoss(canonical *domain.Attempt, att Attempt) (bool, error) {
	if canonical.State == domain.AttemptReconciling {
		return false, nil
	}
	if att.reconciledAtMs == 0 {
		return false, fmt.Errorf("nodeapi: pool attempt %q lacks exact reconciliation timestamp evidence", att.ID)
	}
	if err := canonical.Apply(domain.AttemptExpire, att.reconciledAtMs); err != nil {
		return false, fmt.Errorf("nodeapi: replay canonical attempt %q lease expiry: %w", att.ID, err)
	}
	return true, nil
}

func replayCanonicalAttemptLifecycleTransitions(canonical *domain.Attempt, att Attempt, toRank int) (bool, error) {
	changed := false
	if toRank >= 1 {
		applied, err := replayCanonicalAttemptClaim(canonical, att)
		if err != nil {
			return false, err
		}
		changed = changed || applied
	}
	runningObserved := att.State == domain.AttemptRunning || (att.State == domain.AttemptReconciling && att.renewedAtMs != 0)
	if runningObserved {
		applied, err := replayCanonicalAttemptStart(canonical, att)
		if err != nil {
			return false, err
		}
		changed = changed || applied
	}
	if att.State == domain.AttemptReconciling {
		applied, err := replayCanonicalAttemptLeaseLoss(canonical, att)
		if err != nil {
			return false, err
		}
		changed = changed || applied
	}

	return changed, nil
}

func canonicalAttemptLifecycleMutation(canonical *domain.Attempt, att Attempt) (bool, error) {
	if terminalAttemptState(canonical.State) {
		return false, fmt.Errorf("nodeapi: canonical attempt %q already has terminal state %q", canonical.ID, canonical.State)
	}
	fromRank, ok := activeAttemptLifecycleRank(canonical.State)
	if !ok {
		return false, fmt.Errorf("nodeapi: canonical attempt %q has unsupported lifecycle state %q", canonical.ID, canonical.State)
	}
	toRank, _ := activeAttemptLifecycleRank(att.State)
	if fromRank > toRank {
		return false, nil
	}

	changed, err := replayCanonicalAttemptLifecycleTransitions(canonical, att, toRank)
	if err != nil {
		return false, err
	}
	if canonical.FenceToken != att.FenceToken {
		canonical.FenceToken = att.FenceToken
		changed = true
	}
	if att.LeaseExpiresAtMs > 0 && canonical.LeaseExpiresAtMs != att.LeaseExpiresAtMs {
		canonical.LeaseExpiresAtMs = att.LeaseExpiresAtMs
		changed = true
	}
	return changed, nil
}

func (s *attemptLifecycleService) reconcileCanonicalAttemptLifecycle(ctx context.Context, att Attempt) (bool, error) {
	raw, revision, err := s.svc.deps.Entities.Load(ctx, domain.KindAttempt, att.ID)
	if errors.Is(err, redisstore.ErrNotFound) {
		_, _, jobErr := s.svc.deps.Entities.Load(ctx, domain.KindJob, att.JobID)
		if errors.Is(jobErr, redisstore.ErrNotFound) {
			// Pool-only legacy attempts have no canonical projection to advance.
			return false, nil
		}
		if jobErr != nil {
			return false, fmt.Errorf("nodeapi: load canonical job %q for missing attempt %q: %w", att.JobID, att.ID, jobErr)
		}
		return false, fmt.Errorf("nodeapi: canonical attempt %q is not yet durable", att.ID)
	}
	if err != nil {
		return false, fmt.Errorf("nodeapi: load canonical attempt %q: %w", att.ID, err)
	}
	var canonical domain.Attempt
	if err := json.Unmarshal(raw, &canonical); err != nil {
		return false, fmt.Errorf("nodeapi: decode canonical attempt %q: %w", att.ID, err)
	}
	if err := validateLifecycleAttemptIdentity(canonical, att); err != nil {
		return false, err
	}
	if terminalAttemptState(canonical.State) {
		return false, fmt.Errorf("nodeapi: canonical attempt %q already has terminal state %q", canonical.ID, canonical.State)
	}
	changed, err := canonicalAttemptLifecycleMutation(&canonical, att)
	if err != nil {
		return false, err
	}
	if !changed {
		return true, nil
	}
	canonical.Revision = revision + 1
	canonical.UpdatedAt = s.svc.deps.Clock.Now().UTC()
	if err := canonical.Validate(); err != nil {
		return false, fmt.Errorf("nodeapi: canonical attempt %q lifecycle reconciliation is invalid: %w", att.ID, err)
	}
	updated, err := json.Marshal(canonical)
	if err != nil {
		return false, err
	}
	if _, err := s.svc.deps.Entities.Save(ctx, domain.KindAttempt, updated, revision); err != nil {
		return false, fmt.Errorf("nodeapi: save canonical attempt %q lifecycle: %w", att.ID, err)
	}
	return true, nil
}

func lifecycleJobTarget(state domain.AttemptState) domain.JobState {
	switch state {
	case domain.AttemptOffered:
		return domain.JobDispatching
	case domain.AttemptClaimed, domain.AttemptRunning:
		return domain.JobRunning
	case domain.AttemptReconciling:
		return domain.JobReconciling
	default:
		return ""
	}
}

func advanceJobLifecycle(job *domain.Job, target domain.JobState) error {
	if target == domain.JobDispatching && job.State == domain.JobQueued {
		if err := job.Apply(domain.JobDispatch); err != nil {
			return err
		}
	}
	if target == domain.JobRunning || target == domain.JobReconciling {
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
	}
	if target == domain.JobReconciling && job.State == domain.JobRunning {
		if err := job.Apply(domain.JobLoseLease); err != nil {
			return err
		}
	}
	if job.State != target {
		return &domain.TransitionError{Machine: "job", From: string(job.State), Event: "lifecycle_project:" + string(target)}
	}
	return nil
}

func (s *attemptLifecycleService) reconcileCanonicalJobLifecycle(ctx context.Context, att Attempt) error {
	target := lifecycleJobTarget(att.State)
	if target == "" {
		return fmt.Errorf("nodeapi: attempt %q has unsupported lifecycle state %q", att.ID, att.State)
	}
	raw, revision, err := s.svc.deps.Entities.Load(ctx, domain.KindJob, att.JobID)
	if errors.Is(err, redisstore.ErrNotFound) {
		return fmt.Errorf("nodeapi: canonical job %q is not yet durable", att.JobID)
	}
	if err != nil {
		return fmt.Errorf("nodeapi: load canonical job %q: %w", att.JobID, err)
	}
	var job domain.Job
	if err := json.Unmarshal(raw, &job); err != nil {
		return fmt.Errorf("nodeapi: decode canonical job %q: %w", att.JobID, err)
	}
	if job.State == domain.JobSucceeded || job.State == domain.JobFailed || job.State == domain.JobCancelled {
		// A terminal canonical outcome is newer than a stale active-lifecycle
		// obligation. Cancellation propagation to the pool projection remains a
		// separate explicit boundary; never rewind terminal state here.
		s.svc.wakeBufferedSchedulesForJob(ctx, job.ID)
		return nil
	}
	fromRank, ok := activeJobLifecycleRank(job.State)
	if !ok {
		return fmt.Errorf("nodeapi: canonical job %q has unsupported lifecycle state %q", job.ID, job.State)
	}
	toRank, _ := activeJobLifecycleRank(target)
	if fromRank >= toRank {
		return nil
	}
	oldAdmissionClass := nodeJobAdmissionClass(job.State)
	if err := advanceJobLifecycle(&job, target); err != nil {
		return fmt.Errorf("nodeapi: replay canonical job %q lifecycle to %q: %w", job.ID, target, err)
	}
	job.Revision = revision + 1
	job.UpdatedAt = s.svc.deps.Clock.Now().UTC()
	if err := job.Validate(); err != nil {
		return fmt.Errorf("nodeapi: canonical job %q lifecycle reconciliation is invalid: %w", job.ID, err)
	}
	updated, err := json.Marshal(job)
	if err != nil {
		return err
	}
	saver, ok := s.svc.deps.Entities.(jobAdmissionSaver)
	if !ok {
		return fmt.Errorf("nodeapi: entity store does not support atomic job admission reconciliation")
	}
	if _, err := saver.SaveJobAdmission(ctx, updated, revision, job.TenantID, oldAdmissionClass, nodeJobAdmissionClass(target)); err != nil {
		return fmt.Errorf("nodeapi: save canonical job %q lifecycle: %w", job.ID, err)
	}
	return nil
}
