package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// CreateJob creates and queues a Job using the 2-phase Idempotency-Key saga
// ({tenant:<tid>} -> {pool:<pid>}:job:<jid>:meta -> {tenant:<tid>}), enforcing
// PlatformPolicy dispatch_mode, dedupe_policy, TenantQuota, and Budget bounds.
func (s *Service) CreateJob(ctx context.Context, opts MutateOptions, job domain.Job) (domain.Job, int64, error) {
	var zero domain.Job
	candidateID, err := prepareCreateID(s, domain.KindJob, &job.Envelope)
	if err != nil {
		return zero, 0, err
	}
	res, err := runIdempotent(ctx, s, opts, "create:job", "", job, candidateID, job.PoolID,
		func(ctx context.Context, assignedID string, recovering bool) (idemOutcome[domain.Job], error) {
			return s.executeCreateJob(ctx, opts, job, assignedID, recovering)
		})
	if err != nil {
		return zero, 0, err
	}
	return res.Value, res.Revision, nil
}

func (s *Service) executeCreateJob(ctx context.Context, opts MutateOptions, job domain.Job, assignedID string, recovering bool) (idemOutcome[domain.Job], error) {
	var out idemOutcome[domain.Job]
	now := s.nowUTC()
	job.ID = assignedID
	job.SchemaVersion = domain.SchemaV1
	job.Revision = 1
	job.CreatedAt = now
	job.UpdatedAt = now
	if err := prepareJobCreateState(&job); err != nil {
		return out, beforeSideEffects(err)
	}
	raw, err := json.Marshal(job)
	if err != nil {
		return out, err
	}
	if err := s.validateJobAdmission(ctx, raw, job); err != nil {
		return out, err
	}
	policy, err := s.admissionPolicy(ctx)
	if err != nil {
		return out, err
	}
	if opts.ExpectedDispatchMode != nil && *opts.ExpectedDispatchMode != policy.DispatchMode {
		err := conflict(ErrCodeStateConflict, fmt.Sprintf("active dispatch mode %q does not match expected mode %q", policy.DispatchMode, *opts.ExpectedDispatchMode), nil)
		if !recovering {
			err = beforeSideEffects(err)
		}
		return out, err
	}
	eventID := sagaEventID(opts, "create:job", "")
	if recovered, ok, err := s.recoverCreatedJobOutcome(ctx, eventID, job.PoolID, assignedID, recovering, policy); err != nil {
		return out, err
	} else if ok {
		return recovered, nil
	}
	return s.completeCreateJobAdmission(ctx, opts, job, raw, now, eventID, policy)
}

func (s *Service) completeCreateJobAdmission(ctx context.Context, opts MutateOptions, job domain.Job, raw json.RawMessage, now time.Time, eventID string, policy domain.PlatformPolicy) (idemOutcome[domain.Job], error) {
	var out idemOutcome[domain.Job]
	maxQueued, maxActive, err := s.jobAdmissionLimits(ctx, job)
	if err != nil {
		return out, err
	}
	const maxConcurrencyAdmissionAttempts = 3
	for attempt := 0; attempt < maxConcurrencyAdmissionAttempts; attempt++ {
		existing, drop, dedupeSuperseded, impactDecision, err := s.applyJobDedupe(ctx, opts, job, now, policy.DedupePolicy)
		if err != nil {
			return out, err
		}
		if drop {
			return idemOutcome[domain.Job]{Value: existing, Revision: existing.Revision, Status: 201}, nil
		}
		superseded, err := s.prepareWorkflowConcurrencySuperseded(ctx, job, dedupeSuperseded)
		if err != nil {
			if retryableWorkflowConcurrencyAdmission(err) && attempt+1 < maxConcurrencyAdmissionAttempts {
				continue
			}
			return out, err
		}
		markWorkflowConcurrencySuperseded(impactDecision, superseded)
		if opts.DryRun {
			if err := s.checkJobAdmissionDryRun(ctx, job, superseded, maxQueued, maxActive); err != nil {
				return out, err
			}
			return idemOutcome[domain.Job]{Value: job, Revision: 1, Status: 201}, nil
		}
		if err := s.persistAdmittedJob(ctx, raw, job, superseded, maxQueued, maxActive); err != nil {
			if retryableWorkflowConcurrencyAdmission(err) && attempt+1 < maxConcurrencyAdmissionAttempts {
				continue
			}
			return out, err
		}
		if err := s.finalizeAcceptedJob(ctx, eventID, job, policy, impactDecision); err != nil {
			return out, err
		}
		return idemOutcome[domain.Job]{Value: job, Revision: 1, Status: 201}, nil
	}
	return out, workflowConcurrencyStateConflict("workflow concurrency admission did not converge")
}

func prepareJobCreateState(job *domain.Job) error {
	if job.State != "" && job.State != domain.JobQueued {
		return unprocessable(ErrCodeUnprocessable, "job state on create must be queued or omitted", nil)
	}
	job.State = domain.JobQueued
	return nil
}

func (s *Service) validateJobAdmission(ctx context.Context, raw json.RawMessage, job domain.Job) error {
	if err := s.validateRawAndDomain(ctx, domain.KindJob, raw, job.Validate); err != nil {
		return err
	}
	if jobConcurrencyEvidence(job.Impact) != nil && (job.Impact == nil || job.Impact.RepositoryID <= 0) {
		return unprocessable(ErrCodeUnprocessable, "workflow concurrency admission requires a positive exact repository id", nil)
	}
	return validateCDFreshness(job)
}

func validateJobConcurrencyImmutable(prev, next domain.Job) error {
	prevConcurrency := jobConcurrencyEvidence(prev.Impact)
	nextConcurrency := jobConcurrencyEvidence(next.Impact)
	if prevConcurrency == nil && nextConcurrency == nil {
		return nil
	}
	if !sameJobConcurrencyIdentity(prev.Impact, prevConcurrency, next.Impact, nextConcurrency) {
		return unprocessable(ErrCodeUnprocessable, "workflow concurrency identity is immutable", nil)
	}
	return nil
}

func jobConcurrencyEvidence(impact *domain.JobImpact) *domain.ImpactWorkflowConcurrency {
	if impact == nil || impact.SourceEvent == nil {
		return nil
	}
	return impact.SourceEvent.Concurrency
}

func sameJobConcurrencyIdentity(prevImpact *domain.JobImpact, prevConcurrency *domain.ImpactWorkflowConcurrency, nextImpact *domain.JobImpact, nextConcurrency *domain.ImpactWorkflowConcurrency) bool {
	if prevConcurrency == nil || nextConcurrency == nil || prevImpact == nil || nextImpact == nil {
		return false
	}
	return prevImpact.RepositoryID == nextImpact.RepositoryID &&
		prevConcurrency.Group == nextConcurrency.Group &&
		prevConcurrency.CancelInProgress == nextConcurrency.CancelInProgress
}

func validateCDFreshness(job domain.Job) error {
	if job.HandoffMode != domain.HandoffCD {
		return nil
	}
	if job.Impact == nil {
		return unprocessable(ErrCodeUnprocessable, "cd jobs require impact freshness evidence", nil)
	}
	if job.Impact.CurrentHeadSHA == "" {
		return unprocessable(ErrCodeUnprocessable, "cd jobs require current_head_sha freshness evidence", nil)
	}
	if job.Impact.HeadSHA != job.Impact.CurrentHeadSHA {
		return unprocessable(ErrCodeUnprocessable, "stale commit does not match current deployment head", nil)
	}
	return nil
}

func (s *Service) finalizeAcceptedJob(ctx context.Context, eventID string, job domain.Job, policy domain.PlatformPolicy, impactDecision *impactDedupeDecision) error {
	if err := s.persistImpactAdmissionTrace(ctx, job, impactDecision); err != nil {
		return err
	}
	if err := s.emitEventWithID(ctx, eventID, "job.queued", job.ID, nil, nil, map[string]any{
		"job_id":        job.ID,
		"pool_id":       job.PoolID,
		"dispatch_mode": string(policy.DispatchMode),
	}); err != nil {
		return err
	}
	if workflowConcurrencyNonterminal(job.State) {
		allowed, err := s.workflowConcurrencyDispatchAllowed(ctx, job)
		if err != nil || !allowed {
			return err
		}
		return s.dispatchAcceptedJob(ctx, job, policy, impactDecision)
	}
	return nil
}

func (s *Service) enqueuePendingCancellationPropagation(ctx context.Context, job domain.Job) error {
	switch job.State {
	case domain.JobQueued, domain.JobDispatching, domain.JobRunning, domain.JobReconciling:
	default:
		return nil
	}
	if s.deps.Attempts == nil {
		return fmt.Errorf("control: cancellation propagation requires an attempt store")
	}
	if _, err := s.deps.Attempts.RequestAttemptCancellation(ctx, job.PoolID, dispatchAttemptID(job.ID), job.ID, s.deps.AttemptPin); err != nil {
		return translateError(err)
	}
	return nil
}

func (s *Service) activateCommittedCancellation(ctx context.Context, job domain.Job) {
	if job.State != domain.JobCancelled || s.deps.Attempts == nil {
		return
	}
	// Pending pool evidence plus the canonical terminal mutation are already
	// durable, so lifecycle recovery can perform this promotion after a crash or
	// transient pool failure. Activation here is a latency optimization, not the
	// correctness-bearing write, and must not turn a committed cancellation into
	// a false client-visible failure.
	_, _ = s.deps.Attempts.ActivateAttemptCancellation(ctx, job.PoolID, dispatchAttemptID(job.ID), job.ID, s.deps.AttemptPin)
}

func (s *Service) persistAdmittedJob(ctx context.Context, raw json.RawMessage, job domain.Job, superseded []domain.Job, maxQueued, maxActive int64) error {
	mutations, err := jobSupersedeMutations(superseded, s.nowUTC())
	if err != nil {
		return err
	}
	// Pool and control entities cannot share one atomic slot. Enqueue the
	// pending-cancellation obligation before the canonical mutation: a crash or
	// admission failure can leave a harmless obligation for an uncancelled job,
	// but a successful cancellation can never lose its propagation evidence.
	for _, existing := range superseded {
		if err := s.enqueuePendingCancellationPropagation(ctx, existing); err != nil {
			return err
		}
	}
	if err := s.deps.Aux.CreateJobAdmission(ctx, raw, job.TenantID, jobAdmissionClass(job.State), maxQueued, maxActive, mutations); err != nil {
		return translateError(err)
	}
	for _, existing := range superseded {
		committed := existing
		committed.State = domain.JobCancelled
		s.activateCommittedCancellation(ctx, committed)
	}
	if err := s.deps.Aux.MarkPoolJobMeta(ctx, job.PoolID, job.ID); err != nil {
		return translateError(err)
	}
	// Best-effort post-commit notification: the new job and superseded
	// cancellations are already durable, so a failed superseded-job event must
	// not skip the pool job marker or return an error for a committed job.
	s.emitSupersededJobEvents(ctx, superseded)
	return nil
}

func (s *Service) recoverCreatedJobOutcome(ctx context.Context, eventID, poolID, jobID string, recovering bool, policy domain.PlatformPolicy) (idemOutcome[domain.Job], bool, error) {
	recovered, ok, err := s.recoverCreatedJob(ctx, poolID, jobID, recovering)
	if err != nil || !ok {
		return idemOutcome[domain.Job]{}, false, err
	}
	impactDecision := newImpactDedupeDecision(recovered, s.nowUTC(), policy.DedupePolicy)
	if impactDecision != nil && impactDecision.reason == "no_queued_match" {
		impactDecision.reason = "recovered_without_dedupe_context"
	}
	if err := s.finalizeAcceptedJob(ctx, eventID, recovered, policy, impactDecision); err != nil {
		return idemOutcome[domain.Job]{}, false, err
	}
	return idemOutcome[domain.Job]{Value: recovered, Revision: recovered.Revision, Status: 201}, true, nil
}

// Defaults can queue jobs, but only a configured policy supplies a dispatch TTL.
func (s *Service) admissionPolicy(ctx context.Context) (domain.PlatformPolicy, error) {
	pol, _, err := s.loadActivePolicy(ctx)
	if ce, ok := AsControlError(err); ok && ce.Code == ErrCodeNotFound {
		return domain.PlatformPolicy{DispatchMode: s.cfg.DefaultDispatchMode, DedupePolicy: s.cfg.DefaultDedupePolicy}, nil
	}
	return pol, err
}

func (s *Service) recoverCreatedJob(ctx context.Context, poolID, jobID string, recovering bool) (domain.Job, bool, error) {
	if !recovering {
		return domain.Job{}, false, nil
	}
	return s.recoverPoolJob(ctx, poolID, jobID)
}

func (s *Service) recoverPoolJob(ctx context.Context, poolID, jobID string) (domain.Job, bool, error) {
	has, err := s.deps.Aux.HasPoolJobMeta(ctx, poolID, jobID)
	if err != nil {
		return domain.Job{}, false, translateError(err)
	}
	recovered, _, err := getEntity[domain.Job](ctx, s, domain.KindJob, jobID)
	if err != nil {
		if errors.Is(err, redisstore.ErrNotFound) {
			return domain.Job{}, false, nil
		}
		if ce, ok := AsControlError(err); ok && ce.Code == ErrCodeNotFound {
			return domain.Job{}, false, nil
		}
		return domain.Job{}, false, err
	}
	if !has {
		if err := s.deps.Aux.MarkPoolJobMeta(ctx, poolID, jobID); err != nil {
			return domain.Job{}, false, translateError(err)
		}
	}
	return recovered, true, nil
}

func jobAdmissionClass(state domain.JobState) string {
	switch state {
	case domain.JobQueued:
		return "queued"
	case domain.JobDispatching, domain.JobRunning, domain.JobReconciling:
		return "active"
	default:
		return "none"
	}
}

func (s *Service) jobAdmissionLimits(ctx context.Context, job domain.Job) (maxQueued, maxActive int64, err error) {
	if job.BudgetID != nil {
		bud, _, err := getEntity[domain.Budget](ctx, s, domain.KindBudget, *job.BudgetID)
		if err != nil {
			return 0, 0, err
		}
		if bud.Spent+bud.Reserved+job.EstimatedUnits > bud.Limit {
			return 0, 0, tooManyRequests(ErrCodeBudgetExceeded, fmt.Sprintf("budget %q exhausted", bud.ID), redisstore.ErrBudgetExceeded)
		}
	}
	quota, found, err := s.findTenantQuota(ctx, job.TenantID)
	if err != nil || !found {
		return 0, 0, err
	}
	return quota.MaxQueuedJobs, quota.MaxConcurrentJobs, nil
}

func (s *Service) checkJobAdmissionDryRun(ctx context.Context, job domain.Job, superseded []domain.Job, maxQueued, maxActive int64) error {
	if err := validatePullRequestAdmissionDryRunBarrier(ctx, s, job); err != nil {
		return err
	}
	queued, running, err := s.countTenantJobs(ctx, job.TenantID)
	if err != nil {
		return err
	}
	var supersededQueued, supersededActive int64
	for _, existing := range superseded {
		switch jobAdmissionClass(existing.State) {
		case "queued":
			supersededQueued++
		case "active":
			supersededActive++
		}
	}
	effectiveQueued := queued - supersededQueued
	if effectiveQueued < 0 {
		effectiveQueued = 0
	}
	effectiveActive := running - supersededActive
	if effectiveActive < 0 {
		effectiveActive = 0
	}
	if maxQueued > 0 && effectiveQueued >= maxQueued {
		return tooManyRequests(ErrCodeQuotaExceeded, fmt.Sprintf("tenant %q max_queued_jobs (%d) exceeded", job.TenantID, maxQueued), nil)
	}
	if maxActive > 0 && effectiveActive >= maxActive {
		return tooManyRequests(ErrCodeQuotaExceeded, fmt.Sprintf("tenant %q max_concurrent_jobs (%d) exceeded", job.TenantID, maxActive), nil)
	}
	return nil
}

func (s *Service) findTenantQuota(ctx context.Context, tenantID string) (domain.TenantQuota, bool, error) {
	cursor := ""
	for {
		page, err := listEntities[domain.TenantQuota](ctx, s, domain.KindTenantQuota, cursor, s.cfg.MaxPageLimit)
		if err != nil {
			return domain.TenantQuota{}, false, err
		}
		for _, q := range page.Items {
			if q.TenantID == tenantID {
				return q, true, nil
			}
		}
		if page.NextCursor == "" {
			return domain.TenantQuota{}, false, nil
		}
		cursor = page.NextCursor
	}
}

func (s *Service) countTenantJobs(ctx context.Context, tenantID string) (queued, running int64, err error) {
	queued, running, err = s.deps.Aux.LoadTenantJobCounts(ctx, tenantID)
	if err != nil {
		return 0, 0, translateError(err)
	}
	return queued, running, nil
}
