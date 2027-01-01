package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// CreateJob creates and queues a Job using the 2-phase Idempotency-Key saga
// ({tenant:<tid>} -> {pool:<pid>}:job:<jid>:meta -> {tenant:<tid>}), enforcing
// PlatformPolicy dispatch_mode, dedupe_policy, TenantQuota, and Budget bounds.
func (s *jobAdmissionService) CreateJob(ctx context.Context, opts MutateOptions, job domain.Job) (domain.Job, int64, error) {
	var zero domain.Job
	candidateID, err := prepareCreateID(s.svc, domain.KindJob, &job.Envelope)
	if err != nil {
		return zero, 0, err
	}
	res, err := runIdempotent(ctx, s.svc, opts, "create:job", "", job, candidateID, job.PoolID,
		func(ctx context.Context, assignedID string, recovering bool) (idemOutcome[domain.Job], error) {
			return s.svc.executeCreateJob(ctx, opts, job, assignedID, recovering)
		})
	if err != nil {
		return zero, 0, err
	}
	return res.Value, res.Revision, nil
}

func (s *jobAdmissionService) executeCreateJob(ctx context.Context, opts MutateOptions, job domain.Job, assignedID string, recovering bool) (idemOutcome[domain.Job], error) {
	var out idemOutcome[domain.Job]
	now := s.svc.nowUTC()
	job.ID = assignedID
	job.SchemaVersion = domain.SchemaV1
	job.Revision = 1
	job.CreatedAt = now
	job.UpdatedAt = now
	if err := prepareJobCreateState(&job); err != nil {
		return out, beforeSideEffects(err)
	}
	resolvedProfile, err := s.svc.resolveEffectiveJobRetryPolicy(ctx, &job)
	if err != nil {
		return out, beforeSideEffects(err)
	}
	ctx = withResolvedExecutionProfile(ctx, resolvedProfile)
	raw, err := json.Marshal(job)
	if err != nil {
		return out, err
	}
	if err := s.svc.validateJobAdmission(ctx, raw, job); err != nil {
		return out, err
	}
	if !recovering {
		if err := s.svc.validateJobDependencies(ctx, job); err != nil {
			return out, beforeSideEffects(err)
		}
	}
	policy, err := s.svc.admissionPolicy(ctx)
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
	if recovered, ok, err := s.svc.recoverCreatedJobOutcomeWithOverrides(ctx, eventID, job.PoolID, assignedID, recovering, policy, opts.retryOverrideFields); err != nil {
		return out, err
	} else if ok {
		return recovered, nil
	}
	return s.svc.completeCreateJobAdmission(ctx, opts, job, raw, now, eventID, policy)
}

func (s *jobAdmissionService) completeCreateJobAdmission(ctx context.Context, opts MutateOptions, job domain.Job, raw json.RawMessage, now time.Time, eventID string, policy domain.PlatformPolicy) (idemOutcome[domain.Job], error) {
	var out idemOutcome[domain.Job]
	maxQueued, maxActive, err := s.svc.jobAdmissionLimits(ctx, job)
	if err != nil {
		return out, err
	}
	const maxConcurrencyAdmissionAttempts = 3
	var (
		dedupeReady      bool
		dedupeSuperseded []domain.Job
		impactDecision   *impactDedupeDecision
	)
	for attempt := range maxConcurrencyAdmissionAttempts {
		if !dedupeReady {
			existing, drop, nextSuperseded, nextDecision, err := s.svc.applyJobDedupe(ctx, opts, job, now, policy.DedupePolicy)
			if err != nil {
				return out, err
			}
			if drop {
				return idemOutcome[domain.Job]{Value: existing, Revision: existing.Revision, Status: 201}, nil
			}
			dedupeSuperseded, impactDecision, dedupeReady = nextSuperseded, nextDecision, true
		}
		superseded, err := s.svc.prepareWorkflowConcurrencySuperseded(ctx, job, dedupeSuperseded)
		if err != nil {
			if retryConcurrencyAdmission(err, attempt, maxConcurrencyAdmissionAttempts) {
				continue
			}
			return out, err
		}
		markWorkflowConcurrencySuperseded(impactDecision, superseded)
		if opts.DryRun {
			if err := s.svc.checkJobAdmissionDryRun(ctx, job, superseded, maxQueued, maxActive); err != nil {
				return out, err
			}
			return idemOutcome[domain.Job]{Value: job, Revision: 1, Status: 201}, nil
		}
		if err := s.svc.persistAdmittedJob(ctx, raw, job, superseded, maxQueued, maxActive); err != nil {
			if retryConcurrencyAdmission(err, attempt, maxConcurrencyAdmissionAttempts) {
				dedupeReady = false
				continue
			}
			return out, err
		}
		if err := s.svc.finalizeAcceptedJob(ctx, eventID, job, policy, impactDecision, opts.retryOverrideFields); err != nil {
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
	if job.AttemptCount != 0 {
		return unprocessable(ErrCodeUnprocessable, "job attempt_count on create must be 0 or omitted", nil)
	}
	if job.NextRetryAt != nil {
		return unprocessable(ErrCodeUnprocessable, "job next_retry_at on create must be omitted", nil)
	}
	if len(job.Outputs) > 0 {
		return unprocessable(ErrCodeUnprocessable, "job outputs on create must be omitted", nil)
	}
	if job.ResolvedOutputs != nil {
		return unprocessable(ErrCodeUnprocessable, "job resolved_outputs on create must be omitted", nil)
	}
	job.State = domain.JobQueued
	return nil
}

func (s *jobAdmissionService) validateJobAdmission(ctx context.Context, raw json.RawMessage, job domain.Job) error {
	if err := s.svc.validateRawAndDomain(ctx, domain.KindJob, raw, job.Validate); err != nil {
		return err
	} else if err := validateJobProfileAdmission(ctx, s.svc, job); err != nil {
		return err
	} else if jobConcurrencyEvidence(job.Impact) != nil && (job.Impact == nil || job.Impact.RepositoryID <= 0) {
		return unprocessable(ErrCodeUnprocessable, "workflow concurrency admission requires a positive exact repository id", nil)
	}
	return validateCDFreshness(job)
}

func validateJobProfileAdmission(ctx context.Context, svc *Service, job domain.Job) error {
	var secretRefs []string
	if job.Impact != nil && job.Impact.SourceEvent != nil && job.Impact.SourceEvent.Capabilities != nil {
		caps := job.Impact.SourceEvent.Capabilities
		if caps.SecretsInherit {
			return unprocessable(ErrCodeUnprocessable, "secrets_inherit is forbidden for workload admission", nil)
		} else if len(caps.SecretReferences) > 0 && (!domain.IsTrustedTier(job.TrustTier) || job.Impact.SourceEvent.TargetUntrustedEphemeral) {
			return unprocessable(ErrCodeUnprocessable, "runtime secret_references require a trusted job trust_tier", nil)
		}
		secretRefs = caps.SecretReferences
	}
	if len(secretRefs) == 0 && len(job.ServiceRefs) == 0 {
		return nil
	}
	profile, err := loadAdmissionExecutionProfile(ctx, svc, job.ProfileID)
	if err != nil {
		return err
	}
	for _, ref := range secretRefs {
		if !slices.Contains(profile.AllowedSecretRefs, ref) {
			return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("secret reference %q is not allowed by execution profile %q", ref, job.ProfileID), nil)
		}
	}
	if err := domain.ValidateJobServiceRefs(job.ServiceRefs, profile.ServiceTemplates); err != nil {
		return unprocessable(ErrCodeUnprocessable, err.Error(), nil)
	}
	return nil
}

func loadAdmissionExecutionProfile(ctx context.Context, svc *Service, profileID string) (domain.ExecutionProfile, error) {
	if profile, ok := resolvedExecutionProfileFromContext(ctx, profileID); ok {
		return profile, nil
	}
	var profile domain.ExecutionProfile
	rawProfile, _, err := svc.deps.Entities.Load(ctx, domain.KindExecutionProfile, profileID)
	if errors.Is(err, redisstore.ErrNotFound) {
		return profile, unprocessable(ErrCodeUnprocessable, fmt.Sprintf("execution profile %q not found for job admission", profileID), nil)
	} else if err != nil {
		return profile, translateError(err)
	} else if err := json.Unmarshal(rawProfile, &profile); err != nil {
		return profile, fmt.Errorf("control: decode execution profile %q: %w", profileID, err)
	}
	return profile, nil
}

func validateJobConcurrencyImmutable(prev, next domain.Job) error {
	p, n := jobConcurrencyEvidence(prev.Impact), jobConcurrencyEvidence(next.Impact)
	if (p != nil || n != nil) && !sameJobConcurrencyIdentity(prev.Impact, p, next.Impact, n) {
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
	return prevConcurrency != nil && nextConcurrency != nil && prevImpact != nil && nextImpact != nil &&
		prevImpact.RepositoryID == nextImpact.RepositoryID && prevConcurrency.Group == nextConcurrency.Group && prevConcurrency.CancelInProgress == nextConcurrency.CancelInProgress
}

func validateCDFreshness(job domain.Job) error {
	if job.HandoffMode != domain.HandoffCD {
		return nil
	}
	if job.Impact == nil {
		return unprocessable(ErrCodeUnprocessable, "cd jobs require impact freshness evidence", nil)
	} else if job.Impact.CurrentHeadSHA == "" {
		return unprocessable(ErrCodeUnprocessable, "cd jobs require current_head_sha freshness evidence", nil)
	} else if job.Impact.HeadSHA != job.Impact.CurrentHeadSHA {
		return unprocessable(ErrCodeUnprocessable, "stale commit does not match current deployment head", nil)
	}
	return nil
}

func (s *jobAdmissionService) finalizeAcceptedJob(ctx context.Context, eventID string, job domain.Job, policy domain.PlatformPolicy, impactDecision *impactDedupeDecision, retryOverrideFields []string) error {
	if err := s.svc.persistImpactAdmissionTrace(ctx, job, impactDecision); err != nil {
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
	if err := s.svc.emitEventWithID(ctx, eventID, "job.queued", job.ID, nil, nil, eventData); err != nil {
		return err
	}
	if !workflowConcurrencyNonterminal(job.State) {
		return nil
	}
	return s.dispatchOrDeferAcceptedJob(ctx, job, policy, impactDecision)
}

func (s *jobAdmissionService) dispatchOrDeferAcceptedJob(ctx context.Context, job domain.Job, policy domain.PlatformPolicy, impactDecision *impactDedupeDecision) error {
	if depsSatisfied, err := s.svc.jobDependenciesSatisfied(ctx, job); err != nil || !depsSatisfied {
		return err
	}
	updated, cancelled, err := s.svc.resolveAndAttachJobOutputs(ctx, job, nil)
	if err != nil || cancelled {
		return err
	}
	job = updated
	if job.IsApprovalGate() {
		return s.activateAcceptedApprovalGate(ctx, job)
	}
	if allowed, err := s.svc.workflowConcurrencyDispatchAllowed(ctx, job); err != nil || !allowed {
		return err
	}
	if matrixAllowed, err := s.svc.matrixMaxParallelDispatchAllowed(ctx, job); err != nil || !matrixAllowed {
		return err
	}
	if err := dispatchOrHandleSaturation(ctx, s.svc, job, policy, impactDecision); err != nil {
		return err
	}
	if len(job.DependsOn) > 0 && s.svc.dispatchAllowedByPolicy(job, policy) {
		if _, err := s.svc.deps.Aux.PruneWaitingDependentJob(ctx, job.ID, jobDependencyUpstreamIDs(job.DependsOn), true); err != nil {
			return translateError(err)
		}
	}
	return nil
}

func dispatchOrHandleSaturation(ctx context.Context, svc *Service, job domain.Job, policy domain.PlatformPolicy, impactDecision *impactDedupeDecision) error {
	err := svc.dispatchAcceptedJob(ctx, job, policy, impactDecision)
	if err == nil || !isTransientCapacitySaturation(err) {
		return err
	}
	return svc.handleSaturatedAdmission(ctx, job, policy, err)
}

func (s *jobAdmissionService) activateAcceptedApprovalGate(ctx context.Context, job domain.Job) error {
	if _, err := s.svc.activateApprovalGate(ctx, job); err != nil {
		return err
	}
	if len(job.DependsOn) == 0 {
		return nil
	}
	if _, err := s.svc.deps.Aux.PruneWaitingDependentJob(ctx, job.ID, jobDependencyUpstreamIDs(job.DependsOn), true); err != nil {
		return translateError(err)
	}
	return nil
}

func (s *jobAdmissionService) persistAdmittedJob(ctx context.Context, raw json.RawMessage, job domain.Job, superseded []domain.Job, maxQueued, maxActive int64) error {
	mutations, err := jobSupersedeMutations(superseded, s.svc.nowUTC())
	if err != nil {
		return err
	}
	if err := s.svc.deps.Aux.CreateJobAdmission(ctx, raw, job.TenantID, jobAdmissionClass(job.State), maxQueued, maxActive, mutations); err != nil {
		return translateError(err)
	}
	if err := s.svc.registerJobDependencies(ctx, job); err != nil {
		return err
	}
	s.svc.activateSupersededJobCancellations(ctx, superseded)
	if job.PoolID != "" {
		if err := s.svc.deps.Aux.MarkPoolJobMeta(ctx, job.PoolID, job.ID); err != nil {
			return translateError(err)
		}
	}
	return s.svc.emitSupersededJobEvents(ctx, superseded)
}

func (s *jobAdmissionService) recoverCreatedJobOutcomeWithOverrides(ctx context.Context, eventID, poolID, jobID string, recovering bool, policy domain.PlatformPolicy, retryOverrideFields []string) (idemOutcome[domain.Job], bool, error) {
	recovered, ok, err := s.svc.recoverCreatedJob(ctx, poolID, jobID, recovering)
	if err != nil || !ok {
		return idemOutcome[domain.Job]{}, false, err
	}
	if err := s.svc.registerJobDependencies(ctx, recovered); err != nil {
		return idemOutcome[domain.Job]{}, false, err
	}
	impactDecision := newImpactDedupeDecision(recovered, s.svc.nowUTC(), policy.DedupePolicy)
	if impactDecision != nil && impactDecision.reason == "no_queued_match" {
		impactDecision.reason = "recovered_without_dedupe_context"
	}
	if err := s.svc.finalizeAcceptedJob(ctx, eventID, recovered, policy, impactDecision, retryOverrideFields); err != nil {
		return idemOutcome[domain.Job]{}, false, err
	}
	return idemOutcome[domain.Job]{Value: recovered, Revision: recovered.Revision, Status: 201}, true, nil
}

// Defaults can queue jobs, but only a configured policy supplies a dispatch TTL.
func (s *jobAdmissionService) admissionPolicy(ctx context.Context) (domain.PlatformPolicy, error) {
	pol, _, err := s.svc.loadActivePolicy(ctx)
	if ce, ok := AsControlError(err); ok && ce.Code == ErrCodeNotFound {
		return domain.PlatformPolicy{DispatchMode: s.svc.cfg.DefaultDispatchMode, DedupePolicy: s.svc.cfg.DefaultDedupePolicy}, nil
	}
	return pol, err
}

func (s *jobAdmissionService) recoverCreatedJob(ctx context.Context, poolID, jobID string, recovering bool) (domain.Job, bool, error) {
	if !recovering {
		return domain.Job{}, false, nil
	}
	return s.svc.recoverPoolJob(ctx, poolID, jobID)
}

func (s *jobAdmissionService) recoverPoolJob(ctx context.Context, poolID, jobID string) (domain.Job, bool, error) {
	var has bool
	if poolID != "" {
		var err error
		has, err = s.svc.deps.Aux.HasPoolJobMeta(ctx, poolID, jobID)
		if err != nil {
			return domain.Job{}, false, translateError(err)
		}
	}
	recovered, _, err := getEntity[domain.Job](ctx, s.svc, domain.KindJob, jobID)
	if err != nil {
		if errors.Is(err, redisstore.ErrNotFound) {
			return domain.Job{}, false, nil
		}
		if ce, ok := AsControlError(err); ok && ce.Code == ErrCodeNotFound {
			return domain.Job{}, false, nil
		}
		return domain.Job{}, false, err
	}
	if poolID != "" && !has {
		if err := s.svc.deps.Aux.MarkPoolJobMeta(ctx, poolID, jobID); err != nil {
			return domain.Job{}, false, translateError(err)
		}
	}
	return recovered, true, nil
}

func jobAdmissionClass(state domain.JobState) string {
	switch state {
	case domain.JobQueued, domain.JobRetryWait:
		return "queued"
	case domain.JobDispatching, domain.JobRunning, domain.JobReconciling:
		return "active"
	default:
		return "none"
	}
}

func (s *jobAdmissionService) jobAdmissionLimits(ctx context.Context, job domain.Job) (maxQueued, maxActive int64, err error) {
	if job.BudgetID != nil {
		bud, _, err := getEntity[domain.Budget](ctx, s.svc, domain.KindBudget, *job.BudgetID)
		if err != nil {
			return 0, 0, err
		}
		if bud.Spent+bud.Reserved+job.EstimatedUnits > bud.Limit {
			return 0, 0, tooManyRequests(ErrCodeBudgetExceeded, fmt.Sprintf("budget %q exhausted", bud.ID), redisstore.ErrBudgetExceeded)
		}
	}
	quota, found, err := s.svc.findTenantQuota(ctx, job.TenantID)
	if err != nil || !found {
		return 0, 0, err
	}
	return quota.MaxQueuedJobs, quota.MaxConcurrentJobs, nil
}

func (s *jobAdmissionService) checkJobAdmissionDryRun(ctx context.Context, job domain.Job, superseded []domain.Job, maxQueued, maxActive int64) error {
	if err := validatePullRequestAdmissionDryRunBarrier(ctx, s.svc, job); err != nil {
		return err
	}
	queued, running, err := s.svc.countTenantJobs(ctx, job.TenantID)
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
	effectiveQueued := max(queued-supersededQueued, 0)
	effectiveActive := max(running-supersededActive, 0)
	if maxQueued > 0 && effectiveQueued >= maxQueued {
		return tooManyRequests(ErrCodeQuotaExceeded, fmt.Sprintf("tenant %q max_queued_jobs (%d) exceeded", job.TenantID, maxQueued), nil)
	}
	if maxActive > 0 && effectiveActive >= maxActive {
		return tooManyRequests(ErrCodeQuotaExceeded, fmt.Sprintf("tenant %q max_concurrent_jobs (%d) exceeded", job.TenantID, maxActive), nil)
	}
	return nil
}

func (s *jobAdmissionService) countTenantJobs(ctx context.Context, tenantID string) (queued, running int64, err error) {
	queued, running, err = s.svc.deps.Aux.LoadTenantJobCounts(ctx, tenantID)
	if err != nil {
		return 0, 0, translateError(err)
	}
	return queued, running, nil
}
