package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// ListJobs lists Job records with optional indexed filters and cursor pagination.
func (s *Service) ListJobs(ctx context.Context, filter JobListFilter, cursor string, limit int) (ListPage[domain.Job], error) {
	return listJobs(ctx, s, filter, cursor, limit)
}

// GetJob loads a Job by ID.
func (s *Service) GetJob(ctx context.Context, id string) (domain.Job, int64, error) {
	return getEntity[domain.Job](ctx, s, domain.KindJob, id)
}

// PutJob updates a Job with If-Match CAS and moves tenant admission counters atomically.
func (s *Service) PutJob(ctx context.Context, id string, opts MutateOptions, j domain.Job) (domain.Job, int64, error) {
	var zero domain.Job
	if err := domain.ValidateEntityID(domain.KindJob, id); err != nil {
		return zero, 0, badRequest(err.Error(), err)
	}
	pre, mutationID, err := preparePutEntity(s, domain.KindJob, id, opts, j, func(v *domain.Job) *domain.Envelope { return &v.Envelope })
	if err != nil {
		return zero, 0, err
	}
	prevRaw, curRev, lifecycle, err := s.deps.Entities.LoadWithLifecycle(ctx, domain.KindJob, id)
	if err != nil {
		if errors.Is(err, redisstore.ErrNotFound) {
			if recovered, rev, handled, recErr := maybeRecoverPutMutation[domain.Job](ctx, s, domain.KindJob, id, mutationID, opts.DryRun, nil); handled {
				return recovered, rev, recErr
			}
		}
		return zero, 0, translateError(err)
	}
	if recovered, rev, handled, recErr := maybeRecoverPutMutation[domain.Job](ctx, s, domain.KindJob, id, mutationID, opts.DryRun, nil); handled {
		return recovered, rev, recErr
	}
	if curRev != pre.revision {
		return zero, 0, preconditionFailed(fmt.Sprintf("revision mismatch: expected %d, got %d", curRev, pre.revision), nil)
	}
	var prev domain.Job
	if err := json.Unmarshal(prevRaw, &prev); err != nil {
		return zero, 0, fmt.Errorf("control: decode existing job %q: %w", id, err)
	}
	if err := validateJobConcurrencyImmutable(prev, j); err != nil {
		return zero, 0, err
	}
	j.ID = id
	j.SchemaVersion = domain.SchemaV1
	j.Revision = curRev + 1
	j.CreatedAt = prev.CreatedAt
	j.UpdatedAt = s.nowUTC()
	raw, err := json.Marshal(j)
	if err != nil {
		return zero, 0, err
	}
	if err := s.validateJobAdmission(ctx, raw, j); err != nil {
		return zero, 0, err
	}
	if opts.DryRun {
		return j, curRev + 1, nil
	}
	return executeJobPutMutation(ctx, s, id, pre.revision, curRev, prevRaw, raw, mutationID, lifecycle, prev, j)
}

// DeleteJob deletes a Job with If-Match CAS and releases its tenant admission counter atomically.
func (s *Service) DeleteJob(ctx context.Context, id string, opts MutateOptions) error {
	if err := domain.ValidateEntityID(domain.KindJob, id); err != nil {
		return badRequest(err.Error(), err)
	}
	pre, err := parsePrecondition(opts.Precondition, false)
	if err != nil {
		return err
	}
	mutationID, err := mutationEventID(opts, "delete", domain.KindJob, id, pre.revision, struct{}{})
	if err != nil {
		return err
	}
	prevRaw, curRev, lifecycle, err := s.deps.Entities.LoadWithLifecycle(ctx, domain.KindJob, id)
	if err != nil {
		if errors.Is(err, redisstore.ErrNotFound) && !opts.DryRun {
			if ok, recErr := recoverDeleteMutation(ctx, s, domain.KindJob, id, mutationID, nil); ok || recErr != nil {
				return recErr
			}
			// See deleteEntity: once no journal is retained, keep the documented
			// 404 rather than an undocumented 409 for an absent job.
		}
		return translateError(err)
	}
	if !opts.DryRun {
		if ok, recErr := recoverDeleteMutation(ctx, s, domain.KindJob, id, mutationID, nil); ok || recErr != nil {
			return recErr
		}
	}
	if curRev != pre.revision {
		return preconditionFailed(fmt.Sprintf("revision mismatch: expected %d, got %d", curRev, pre.revision), nil)
	}
	if opts.DryRun {
		return nil
	}
	var prev domain.Job
	if err := json.Unmarshal(prevRaw, &prev); err != nil {
		return fmt.Errorf("control: decode existing job %q: %w", id, err)
	}
	return executeJobDeleteMutation(ctx, s, id, pre.revision, curRev, prevRaw, mutationID, lifecycle, prev)
}

func jobCancellableActive(state domain.JobState) bool {
	switch state {
	case domain.JobQueued, domain.JobDispatching, domain.JobRunning, domain.JobReconciling:
		return true
	default:
		return false
	}
}

func jobRetryableTerminal(state domain.JobState) bool {
	switch state {
	case domain.JobSucceeded, domain.JobFailed, domain.JobCancelled:
		return true
	default:
		return false
	}
}

func retryableJobCancellationError(err error) bool {
	switch controlErrorCode(err) {
	case ErrCodeNotFound, ErrCodeStateConflict, ErrCodePreconditionFailed:
		return true
	default:
		return false
	}
}

func preWriteControlError(err error) bool {
	switch controlErrorCode(err) {
	case ErrCodeBadRequest, ErrCodeUnprocessable, ErrCodePreconditionRequired, ErrCodePreconditionFailed, ErrCodeNotFound, ErrCodeStateConflict:
		return true
	default:
		return false
	}
}

func (s *Service) jobCancellationMaxAttempts(ctx context.Context) (int, error) {
	pol, _, err := s.loadActivePolicy(ctx)
	if err != nil {
		if ce, ok := AsControlError(err); ok && ce.Code == ErrCodeNotFound {
			return s.cfg.JobCancellationMaxAttempts, nil
		}
		return 0, err
	}
	for _, limit := range pol.Limits {
		if limit.Name == "job_cancellation_max_attempts" && limit.Unit == "attempts" && limit.Value > 0 {
			return int(limit.Value), nil
		}
	}
	return s.cfg.JobCancellationMaxAttempts, nil
}

func (s *Service) cancelJobWithCAS(ctx context.Context, initial domain.Job, dryRun bool) (domain.Job, int64, bool, error) {
	var zero domain.Job
	maxAttempts, err := s.jobCancellationMaxAttempts(ctx)
	if err != nil {
		return zero, 0, false, beforeSideEffects(err)
	}
	current := initial
	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if !jobCancellableActive(current.State) {
			return current, current.Revision, false, nil
		}
		next := current
		next.State = domain.JobCancelled
		ifMatch := domain.ETag(current.Revision)
		updated, newRev, err := s.PutJob(ctx, current.ID, MutateOptions{
			Precondition: Precondition{IfMatch: &ifMatch},
			DryRun:       dryRun,
		}, next)
		if err == nil {
			return updated, newRev, true, nil
		}
		if !retryableJobCancellationError(err) {
			if preWriteControlError(err) {
				return zero, 0, false, beforeSideEffects(err)
			}
			return zero, 0, false, err
		}
		lastErr = err
		reread, _, err := s.GetJob(ctx, current.ID)
		if err != nil {
			return zero, 0, false, beforeSideEffects(err)
		}
		current = reread
	}
	if !jobCancellableActive(current.State) {
		return current, current.Revision, false, nil
	}
	return zero, 0, false, beforeSideEffects(conflict(ErrCodeStateConflict, fmt.Sprintf("control job %q cancellation exhausted revision retry budget", current.ID), lastErr))
}

// CancelJob idempotently transitions an active Job to cancelled via
// revision-bound PutJob CAS, fencing active attempt leases and releasing
// tenant admission counters while preserving the job record and audit trail.
func (s *Service) CancelJob(ctx context.Context, opts MutateOptions, id string) (domain.Job, int64, error) {
	var zero domain.Job
	if err := domain.ValidateEntityID(domain.KindJob, id); err != nil {
		return zero, 0, badRequest(err.Error(), err)
	}
	res, err := runIdempotent(ctx, s, opts, "cancel:job", id, struct{}{}, id, "",
		func(ctx context.Context, _ string, _ bool) (idemOutcome[domain.Job], error) {
			var out idemOutcome[domain.Job]
			current, curRev, err := s.GetJob(ctx, id)
			if err != nil {
				return out, beforeSideEffects(err)
			}
			if current.State == domain.JobCancelled {
				return idemOutcome[domain.Job]{Value: current, Revision: curRev, Status: 200}, nil
			}
			if !jobCancellableActive(current.State) {
				return out, beforeSideEffects(conflict(ErrCodeStateConflict, fmt.Sprintf("job %q is in terminal state %q and cannot be cancelled", id, current.State), nil))
			}
			updated, newRev, transitioned, err := s.cancelJobWithCAS(ctx, current, opts.DryRun)
			if err != nil {
				return out, err
			}
			if !transitioned {
				if updated.State == domain.JobCancelled {
					return idemOutcome[domain.Job]{Value: updated, Revision: newRev, Status: 200}, nil
				}
				return out, beforeSideEffects(conflict(ErrCodeStateConflict, fmt.Sprintf("job %q is in terminal state %q and cannot be cancelled", id, updated.State), nil))
			}
			return idemOutcome[domain.Job]{Value: updated, Revision: newRev, Status: 200}, nil
		})
	if err != nil {
		return zero, 0, err
	}
	return res.Value, res.Revision, nil
}

// RetryJob clones the immutable specification of a terminal Job into a new
// queued Job linked via retry_of_job_id, applying any validated overrides, and
// routes it through CreateJob admission so budgets, tenant quotas, dedupe
// policy, and CD freshness apply.
func (s *Service) RetryJob(ctx context.Context, opts MutateOptions, id string, overrides RetryJobOverrides) (domain.Job, int64, error) {
	var zero domain.Job
	if err := domain.ValidateEntityID(domain.KindJob, id); err != nil {
		return zero, 0, badRequest(err.Error(), err)
	}
	if err := validateRetryJobOverrides(overrides); err != nil {
		return zero, 0, err
	}
	candidateID, err := s.deps.IDs.NewEntityID(domain.KindJob)
	if err != nil {
		return zero, 0, err
	}
	reqPayload := struct {
		ExpectedDispatchMode *domain.DispatchMode `json:"expected_dispatch_mode,omitempty"`
		Overrides            RetryJobOverrides    `json:"overrides"`
	}{
		ExpectedDispatchMode: opts.ExpectedDispatchMode,
		Overrides:            overrides,
	}
	res, err := runIdempotent(ctx, s, opts, "retry:job", id, reqPayload, candidateID, "",
		func(ctx context.Context, assignedID string, recovering bool) (idemOutcome[domain.Job], error) {
			var out idemOutcome[domain.Job]
			if recovering {
				if existing, rev, getErr := s.GetJob(ctx, assignedID); getErr == nil {
					return idemOutcome[domain.Job]{Value: existing, Revision: rev, Status: 201}, nil
				}
			}
			source, _, err := s.GetJob(ctx, id)
			if err != nil {
				return out, beforeSideEffects(err)
			}
			if !jobRetryableTerminal(source.State) {
				return out, beforeSideEffects(conflict(ErrCodeStateConflict, fmt.Sprintf("job %q is in active state %q and cannot be retried", id, source.State), nil))
			}
			cloned, changedFields, err := applyRetryJobOverrides(source, opts.IdempotencyKey, overrides)
			if err != nil {
				return out, beforeSideEffects(err)
			}
			cloned.ID = assignedID
			createOpts := opts
			createOpts.TenantID = source.TenantID
			createOpts.retryOverrideFields = changedFields
			created, rev, err := s.CreateJob(ctx, createOpts, cloned)
			if err != nil {
				return out, err
			}
			return idemOutcome[domain.Job]{Value: created, Revision: rev, Status: 201}, nil
		})
	if err != nil {
		return zero, 0, err
	}
	return res.Value, res.Revision, nil
}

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
	if recovered, ok, err := s.recoverCreatedJobOutcomeWithOverrides(ctx, eventID, job.PoolID, assignedID, recovering, policy, opts.retryOverrideFields); err != nil {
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
		if err := s.finalizeAcceptedJob(ctx, eventID, job, policy, impactDecision, opts.retryOverrideFields); err != nil {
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

func (s *Service) finalizeAcceptedJob(ctx context.Context, eventID string, job domain.Job, policy domain.PlatformPolicy, impactDecision *impactDedupeDecision, retryOverrideFields []string) error {
	if err := s.persistImpactAdmissionTrace(ctx, job, impactDecision); err != nil {
		return err
	}
	eventData := map[string]any{
		"job_id":        job.ID,
		"pool_id":       job.PoolID,
		"dispatch_mode": string(policy.DispatchMode),
	}
	if job.RetryOfJobID != nil {
		eventData["retry_of_job_id"] = *job.RetryOfJobID
	}
	if len(retryOverrideFields) > 0 {
		fields := make([]string, len(retryOverrideFields))
		copy(fields, retryOverrideFields)
		eventData["override_fields"] = fields
	}
	if err := s.emitEventWithID(ctx, eventID, "job.queued", job.ID, nil, nil, eventData); err != nil {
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
	if err := s.emitSupersededJobEvents(ctx, superseded); err != nil {
		return err
	}
	if err := s.deps.Aux.MarkPoolJobMeta(ctx, job.PoolID, job.ID); err != nil {
		return translateError(err)
	}
	return nil
}

func (s *Service) recoverCreatedJobOutcome(ctx context.Context, eventID, poolID, jobID string, recovering bool, policy domain.PlatformPolicy) (idemOutcome[domain.Job], bool, error) {
	return s.recoverCreatedJobOutcomeWithOverrides(ctx, eventID, poolID, jobID, recovering, policy, nil)
}

func (s *Service) recoverCreatedJobOutcomeWithOverrides(ctx context.Context, eventID, poolID, jobID string, recovering bool, policy domain.PlatformPolicy, retryOverrideFields []string) (idemOutcome[domain.Job], bool, error) {
	recovered, ok, err := s.recoverCreatedJob(ctx, poolID, jobID, recovering)
	if err != nil || !ok {
		return idemOutcome[domain.Job]{}, false, err
	}
	impactDecision := newImpactDedupeDecision(recovered, s.nowUTC(), policy.DedupePolicy)
	if impactDecision != nil && impactDecision.reason == "no_queued_match" {
		impactDecision.reason = "recovered_without_dedupe_context"
	}
	if err := s.finalizeAcceptedJob(ctx, eventID, recovered, policy, impactDecision, retryOverrideFields); err != nil {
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

func (s *Service) applyJobDedupe(ctx context.Context, opts MutateOptions, job domain.Job, now time.Time, policy domain.DedupePolicy) (domain.Job, bool, []domain.Job, *impactDedupeDecision, error) {
	impactDecision := newImpactDedupeDecision(job, now, policy)
	existing, drop, superseded, err := s.scanJobDedupe(ctx, job, policy, impactDecision, !opts.DryRun)
	if err != nil {
		return existing, drop, superseded, impactDecision, err
	}
	if !drop {
		if impactDecision != nil {
			impactDecision.markSuperseded(superseded)
		}
		return existing, false, superseded, impactDecision, nil
	}
	if impactDecision == nil {
		return existing, true, nil, nil, nil
	}
	impactDecision.markDrop(existing.ID)
	if !opts.DryRun {
		if err := s.persistImpactAdmissionTrace(ctx, job, impactDecision); err != nil {
			return domain.Job{}, false, nil, impactDecision, err
		}
	}
	return existing, true, nil, impactDecision, nil
}

func jobDedupeCandidateMatches(job, existing domain.Job, impactDecision *impactDedupeDecision) bool {
	if existing.TenantID != job.TenantID || existing.State != domain.JobQueued || existing.ID == job.ID {
		return false
	}
	if impactDecision != nil {
		return impactDecision.matches(job, existing)
	}
	return existing.Impact == nil && existing.IdempotencyKey == job.IdempotencyKey
}

func jobDedupeEntryStale(job, existing domain.Job, impactSHA string, isImpact bool) bool {
	if existing.TenantID != job.TenantID || existing.State != domain.JobQueued {
		return true
	}
	if isImpact {
		if existing.Impact == nil {
			return true
		}
		return existing.ImpactIdentitySHA256() != impactSHA
	}
	return existing.Impact != nil || existing.IdempotencyKey != job.IdempotencyKey
}

type jobDedupeLookup struct {
	tenantID  string
	impactSHA string
	idemKey   string
	isImpact  bool
}

func jobDedupeLookupFor(job domain.Job, policy domain.DedupePolicy, impactDecision *impactDedupeDecision) (jobDedupeLookup, bool) {
	if policy == domain.DedupeNone {
		return jobDedupeLookup{}, false
	}
	if job.Impact != nil {
		if impactDecision == nil || !impactDecision.reusable() {
			return jobDedupeLookup{}, false
		}
		return jobDedupeLookup{
			tenantID:  job.TenantID,
			impactSHA: impactDecision.identitySHA256,
			isImpact:  true,
		}, true
	}
	return jobDedupeLookup{
		tenantID: job.TenantID,
		idemKey:  job.IdempotencyKey,
	}, true
}

func (s *Service) pruneStaleJobDedupe(ctx context.Context, lookup jobDedupeLookup, stale []string) {
	if len(stale) == 0 {
		return
	}
	// Best-effort cleanup: stale entries are skipped on subsequent reads, so a
	// transient prune failure must not reject a drop decision or valid admission.
	_ = s.deps.Aux.PruneJobDedupeIDs(ctx, lookup.tenantID, lookup.impactSHA, lookup.idemKey, lookup.isImpact, stale...)
}

func (s *Service) inspectJobDedupeCandidate(ctx context.Context, job domain.Job, lookup jobDedupeLookup, impactDecision *impactDedupeDecision, jobID string) (existing domain.Job, matched, isStale bool, err error) {
	if jobID == job.ID {
		return domain.Job{}, false, false, nil
	}
	existing, _, err = getEntity[domain.Job](ctx, s, domain.KindJob, jobID)
	if err != nil {
		if controlErrorCode(err) == ErrCodeNotFound {
			return domain.Job{}, false, true, nil
		}
		return domain.Job{}, false, false, err
	}
	if jobDedupeEntryStale(job, existing, lookup.impactSHA, lookup.isImpact) {
		return domain.Job{}, false, true, nil
	}
	if !jobDedupeCandidateMatches(job, existing, impactDecision) {
		return domain.Job{}, false, false, nil
	}
	return existing, true, false, nil
}

func (s *Service) finishJobDedupeScan(ctx context.Context, lookup jobDedupeLookup, allowPruning bool, dropped domain.Job, hasDrop bool, superseded []domain.Job, stale []string) (domain.Job, bool, []domain.Job) {
	if allowPruning {
		s.pruneStaleJobDedupe(ctx, lookup, stale)
	}
	if hasDrop {
		return dropped, true, nil
	}
	return domain.Job{}, false, superseded
}

func (s *Service) scanJobDedupe(ctx context.Context, job domain.Job, policy domain.DedupePolicy, impactDecision *impactDedupeDecision, allowPruning bool) (domain.Job, bool, []domain.Job, error) {
	lookup, ok := jobDedupeLookupFor(job, policy, impactDecision)
	if !ok {
		return domain.Job{}, false, nil, nil
	}
	var (
		dropped    domain.Job
		hasDrop    bool
		superseded []domain.Job
		stale      []string
	)
	cursor := ""
	for {
		ids, nextCursor, err := s.deps.Aux.ListJobDedupeIDs(ctx, lookup.tenantID, lookup.impactSHA, lookup.idemKey, lookup.isImpact, cursor, s.cfg.MaxPageLimit)
		if err != nil {
			return domain.Job{}, false, nil, translateError(err)
		}
		for _, jobID := range ids {
			existing, matched, isStale, err := s.inspectJobDedupeCandidate(ctx, job, lookup, impactDecision, jobID)
			if err != nil {
				return domain.Job{}, false, nil, err
			}
			if isStale {
				if allowPruning {
					stale = append(stale, jobID)
				}
				continue
			}
			if !matched {
				continue
			}
			if policy == domain.DedupeDropIfQueued {
				if !hasDrop {
					dropped = existing
					hasDrop = true
				}
				if !allowPruning {
					return dropped, true, nil, nil
				}
				continue
			}
			if policy == domain.DedupeSupersedeQueue {
				superseded = append(superseded, existing)
			}
		}
		if nextCursor == "" {
			matchedDrop, ok, supersededJobs := s.finishJobDedupeScan(ctx, lookup, allowPruning, dropped, hasDrop, superseded, stale)
			return matchedDrop, ok, supersededJobs, nil
		}
		cursor = nextCursor
	}
}

func jobSupersedeMutations(jobs []domain.Job, now time.Time) ([]redisstore.JobSupersedeMutation, error) {
	mutations := make([]redisstore.JobSupersedeMutation, 0, len(jobs))
	for _, existing := range jobs {
		mutation, err := jobSupersedeMutation(existing, now)
		if err != nil {
			return nil, err
		}
		mutations = append(mutations, mutation)
	}
	return mutations, nil
}

func jobSupersedeMutation(existing domain.Job, now time.Time) (redisstore.JobSupersedeMutation, error) {
	if err := existing.Apply(domain.JobCancel); err != nil {
		return redisstore.JobSupersedeMutation{}, translateError(err)
	}
	ifMatch := existing.Revision
	existing.Revision = ifMatch + 1
	existing.UpdatedAt = now
	raw, err := json.Marshal(existing)
	if err != nil {
		return redisstore.JobSupersedeMutation{}, err
	}
	return redisstore.JobSupersedeMutation{
		ID:       existing.ID,
		IfMatch:  ifMatch,
		TenantID: existing.TenantID,
		Payload:  string(raw),
	}, nil
}

func (s *Service) emitSupersededJobEvents(ctx context.Context, jobs []domain.Job) error {
	for _, existing := range jobs {
		if err := s.emitEvent(ctx, "job.superseded", existing.ID, nil, nil, map[string]any{"job_id": existing.ID}); err != nil {
			return err
		}
	}
	return nil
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

// ReceiveWebhook validates sourceId, enforces Idempotency-Key, and emits an inbound event.
func (s *Service) ReceiveWebhook(ctx context.Context, opts MutateOptions, sourceID string, payload map[string]any) (AcceptedResult, error) {
	var zero AcceptedResult
	if err := domain.ValidateEntityID(domain.KindSource, sourceID); err != nil {
		return zero, badRequest(err.Error(), err)
	}
	if payload == nil {
		return zero, badRequest("webhook payload must be a JSON object", nil)
	}
	candidateEventID, err := s.deps.IDs.NewEntityID(domain.KindEvent)
	if err != nil {
		return zero, err
	}
	res, err := runIdempotent(ctx, s, opts, "webhook:in", sourceID, payload, candidateEventID, "",
		func(ctx context.Context, eventID string, _ bool) (idemOutcome[AcceptedResult], error) {
			var out idemOutcome[AcceptedResult]
			src, _, err := getEntity[domain.Source](ctx, s, domain.KindSource, sourceID)
			if err != nil {
				return out, err
			}
			if prio, ok := payload["priority"].(float64); ok {
				if math.Trunc(prio) != prio || prio >= 9223372036854775808.0 || prio < -9223372036854775808.0 {
					return out, unprocessable(ErrCodeUnprocessable, fmt.Sprintf("priority %.0f is outside the signed integer range", prio), nil)
				}
				if int64(prio) > src.CronPriorityCap && src.CronPriorityCap > 0 {
					return out, unprocessable(ErrCodeUnprocessable, fmt.Sprintf("priority %.0f exceeds source cron_priority_cap %d", prio, src.CronPriorityCap), nil)
				}
			}
			if !opts.DryRun {
				now := s.nowUTC()
				ev := domain.Event{
					Envelope: domain.Envelope{
						ID:            eventID,
						SchemaVersion: domain.SchemaV1,
						Revision:      1,
						CreatedAt:     now,
						UpdatedAt:     now,
					},
					Type:  "webhook.received",
					Shard: s.shardFor(sourceID),
					Data:  map[string]any{"source_id": sourceID, "payload": payload},
				}
				if err := s.deps.Outbox.Append(ctx, ev); err != nil {
					return out, translateError(err)
				}
			}
			return idemOutcome[AcceptedResult]{Value: AcceptedResult{ID: eventID, State: "accepted"}, Status: 202}, nil
		})
	if err != nil {
		return zero, err
	}
	return res.Value, nil
}
