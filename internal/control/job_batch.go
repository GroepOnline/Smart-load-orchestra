package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// MaxJobBatchSize is the maximum number of jobs admitted in a single atomic batch.
const MaxJobBatchSize = 64

// JobBatchDependency declares an upstream dependency for a batch job item,
// referencing either another item in the same batch (BatchKey) or an already
// admitted job (JobID).
type JobBatchDependency struct {
	BatchKey       string                 `json:"batch_key,omitempty"`
	JobID          string                 `json:"job_id,omitempty"`
	AllowFailure   bool                   `json:"allow_failure,omitempty"`
	ArtifactInputs []domain.ArtifactInput `json:"artifact_inputs,omitempty"`
	OutputInputs   []domain.OutputInput   `json:"output_inputs,omitempty"`
}

// JobBatchItem describes a single job node in a CreateJobBatch request.
type JobBatchItem struct {
	Key             string               `json:"key"`
	Kind            domain.JobKind       `json:"kind,omitempty"`
	Job             domain.Job           `json:"job"`
	DependsOn       []JobBatchDependency `json:"depends_on,omitempty"`
	Matrix          *JobBatchMatrix      `json:"matrix,omitempty"`
	matrixSourceKey string
}

// JobBatchRequest submits a DAG of jobs for atomic single-tenant admission.
type JobBatchRequest struct {
	Items []JobBatchItem `json:"items"`
}

// JobBatchItemResult maps a symbolic batch key to its admitted Job.
type JobBatchItemResult struct {
	Key string     `json:"key"`
	Job domain.Job `json:"job"`
}

// JobBatchResult is returned by CreateJobBatch in topological order.
type JobBatchResult struct {
	Items []JobBatchItemResult `json:"items"`
}

type preparedBatchItem struct {
	key            string
	job            domain.Job
	raw            json.RawMessage
	upstreamJobIDs []string
}

// CreateJobBatch validates a DAG of jobs (acyclicity, single tenant, external
// upstreams, schemas, budgets, and tenant quotas) and admits all nodes
// atomically in one {tenant:ctl-job} slot transaction under a single
// idempotency key.
func (s *Service) CreateJobBatch(ctx context.Context, opts MutateOptions, req JobBatchRequest) (JobBatchResult, error) {
	var zero JobBatchResult
	ordered, tenantID, err := validateAndSortJobBatch(req, opts.TenantID)
	if err != nil {
		return zero, err
	}
	candidateID, err := s.deps.IDs.NewEntityID(domain.KindJob)
	if err != nil {
		return zero, fmt.Errorf("control: generate batch anchor id: %w", err)
	}
	res, err := runIdempotent(ctx, s, opts, "create:job-batch", "", req, candidateID, "",
		func(ctx context.Context, assignedID string, recovering bool) (idemOutcome[JobBatchResult], error) {
			return s.executeCreateJobBatch(ctx, opts, ordered, tenantID, assignedID, recovering)
		})
	if err != nil {
		return zero, err
	}
	return res.Value, nil
}

func (s *Service) executeCreateJobBatch(ctx context.Context, opts MutateOptions, ordered []JobBatchItem, tenantID, assignedID string, recovering bool) (idemOutcome[JobBatchResult], error) {
	var out idemOutcome[JobBatchResult]
	policy, err := s.batchAdmissionPolicy(ctx, opts, recovering)
	if err != nil {
		return out, err
	}
	prepared, err := s.prepareJobBatchItems(ctx, opts, ordered, assignedID)
	if err != nil {
		return out, beforeSideEffects(err)
	}
	if recovered, ok, err := s.recoverJobBatchOutcome(ctx, opts, assignedID, prepared, recovering, policy); err != nil {
		return out, err
	} else if ok {
		return recovered, nil
	}
	if err := s.validateExternalBatchUpstreams(ctx, tenantID, prepared); err != nil {
		return out, beforeSideEffects(err)
	}
	maxQueued, maxActive, err := s.jobBatchAdmissionLimits(ctx, tenantID, prepared)
	if err != nil {
		return out, beforeSideEffects(err)
	}
	if opts.DryRun {
		if err := s.checkJobBatchDryRun(ctx, tenantID, prepared, maxQueued, maxActive); err != nil {
			return out, beforeSideEffects(err)
		}
		return idemOutcome[JobBatchResult]{Value: buildJobBatchResult(prepared), Revision: 1, Status: 201}, nil
	}
	if err := s.commitJobBatchAdmission(ctx, tenantID, maxQueued, maxActive, prepared, recovering); err != nil {
		return out, err
	}
	if err := s.finalizeJobBatch(ctx, opts, assignedID, prepared, policy); err != nil {
		return out, err
	}
	return idemOutcome[JobBatchResult]{Value: buildJobBatchResult(prepared), Revision: 1, Status: 201}, nil
}

func (s *Service) batchAdmissionPolicy(ctx context.Context, opts MutateOptions, recovering bool) (domain.PlatformPolicy, error) {
	policy, err := s.admissionPolicy(ctx)
	if err != nil {
		if !recovering {
			err = beforeSideEffects(err)
		}
		return domain.PlatformPolicy{}, err
	}
	if opts.ExpectedDispatchMode != nil && *opts.ExpectedDispatchMode != policy.DispatchMode {
		err := conflict(ErrCodeStateConflict, fmt.Sprintf("active dispatch mode %q does not match expected mode %q", policy.DispatchMode, *opts.ExpectedDispatchMode), nil)
		if !recovering {
			err = beforeSideEffects(err)
		}
		return domain.PlatformPolicy{}, err
	}
	return policy, nil
}

func (s *Service) commitJobBatchAdmission(ctx context.Context, tenantID string, maxQueued, maxActive int64, prepared []preparedBatchItem, recovering bool) error {
	entries := make([]redisstore.JobBatchAdmissionEntry, len(prepared))
	for i, item := range prepared {
		entries[i] = redisstore.JobBatchAdmissionEntry{
			Payload:        item.raw,
			UpstreamJobIDs: item.upstreamJobIDs,
		}
	}
	if err := s.deps.Aux.CreateJobBatchAdmission(ctx, tenantID, maxQueued, maxActive, entries); err != nil {
		translated := translateError(err)
		if !recovering && (errors.Is(err, redisstore.ErrTenantQuotaExceeded) || errors.Is(err, redisstore.ErrBadInput)) {
			return beforeSideEffects(translated)
		}
		return translated
	}
	return nil
}

func (s *Service) prepareJobBatchItems(ctx context.Context, opts MutateOptions, ordered []JobBatchItem, assignedID string) ([]preparedBatchItem, error) {
	now := s.nowUTC()
	idByKey := make(map[string]string, len(ordered))
	for _, item := range ordered {
		id := item.Job.ID
		if id == "" {
			id = deterministicEntityID(domain.KindJob, "job-batch-v1", assignedID, item.Key)
		} else if err := domain.ValidateEntityID(domain.KindJob, id); err != nil {
			return nil, badRequest(err.Error(), err)
		}
		idByKey[item.Key] = id
	}
	prepared := make([]preparedBatchItem, 0, len(ordered))
	for _, item := range ordered {
		job := item.Job
		if job.Kind == "" && item.Kind != "" {
			job.Kind = item.Kind
		}
		job.ID = idByKey[item.Key]
		if item.matrixSourceKey != "" {
			gid := matrixGroupID(assignedID, item.matrixSourceKey)
			job.MatrixGroupID = &gid
		}
		job.SchemaVersion = domain.SchemaV1
		job.Revision = 1
		job.CreatedAt = now
		job.UpdatedAt = now
		if err := prepareJobCreateState(&job); err != nil {
			return nil, err
		}
		if _, err := s.resolveEffectiveJobRetryPolicy(ctx, &job); err != nil {
			return nil, err
		}
		if strings.TrimSpace(job.IdempotencyKey) == "" {
			job.IdempotencyKey = batchItemIdempotencyKey(opts.IdempotencyKey, assignedID, item.Key)
		}
		deps := resolveBatchItemDependencies(item, idByKey)
		job.DependsOn = deps
		raw, err := json.Marshal(job)
		if err != nil {
			return nil, err
		}
		if err := s.validateJobAdmission(ctx, raw, job); err != nil {
			return nil, err
		}
		prepared = append(prepared, preparedBatchItem{
			key:            item.Key,
			job:            job,
			raw:            raw,
			upstreamJobIDs: jobDependencyUpstreamIDs(deps),
		})
	}
	return prepared, nil
}

func batchItemIdempotencyKey(reqKey, assignedID, itemKey string) string {
	base := strings.TrimSpace(reqKey)
	if base == "" {
		base = assignedID
	}
	combined := fmt.Sprintf("batch:%s:%s", base, itemKey)
	if len(combined) > 128 {
		return deterministicEntityID(domain.KindJob, "batch-idem", base, itemKey)
	}
	return combined
}

func resolveBatchItemDependencies(item JobBatchItem, idByKey map[string]string) []domain.JobDependency {
	total := len(item.Job.DependsOn) + len(item.DependsOn)
	if total == 0 {
		return nil
	}
	deps := make([]domain.JobDependency, 0, total)
	if len(item.Job.DependsOn) > 0 {
		deps = append(deps, cloneJobDependencies(item.Job.DependsOn)...)
	}
	for _, dep := range item.DependsOn {
		resolvedID := dep.JobID
		if dep.BatchKey != "" {
			resolvedID = idByKey[dep.BatchKey]
		}
		deps = append(deps, domain.JobDependency{
			JobID:          resolvedID,
			AllowFailure:   dep.AllowFailure,
			ArtifactInputs: slices.Clone(dep.ArtifactInputs),
			OutputInputs:   slices.Clone(dep.OutputInputs),
		})
	}
	return deps
}

func (s *Service) jobBatchAdmissionLimits(ctx context.Context, tenantID string, prepared []preparedBatchItem) (maxQueued, maxActive int64, err error) {
	budgetUnits := make(map[string]int64)
	for _, item := range prepared {
		if item.job.BudgetID != nil {
			budgetUnits[*item.job.BudgetID] += item.job.EstimatedUnits
		}
	}
	for budgetID, units := range budgetUnits {
		bud, _, err := getEntity[domain.Budget](ctx, s, domain.KindBudget, budgetID)
		if err != nil {
			return 0, 0, err
		}
		if bud.Spent+bud.Reserved+units > bud.Limit {
			return 0, 0, tooManyRequests(ErrCodeBudgetExceeded, fmt.Sprintf("budget %q exhausted", bud.ID), redisstore.ErrBudgetExceeded)
		}
	}
	quota, found, err := s.findTenantQuota(ctx, tenantID)
	if err != nil || !found {
		return 0, 0, err
	}
	return quota.MaxQueuedJobs, quota.MaxConcurrentJobs, nil
}

func (s *Service) checkJobBatchDryRun(ctx context.Context, tenantID string, prepared []preparedBatchItem, maxQueued, maxActive int64) error {
	queued, running, err := s.countTenantJobs(ctx, tenantID)
	if err != nil {
		return err
	}
	if maxQueued > 0 && queued+int64(len(prepared)) > maxQueued {
		return tooManyRequests(ErrCodeQuotaExceeded, fmt.Sprintf("tenant %q max_queued_jobs (%d) exceeded", tenantID, maxQueued), nil)
	}
	if maxActive > 0 && running >= maxActive {
		return tooManyRequests(ErrCodeQuotaExceeded, fmt.Sprintf("tenant %q max_concurrent_jobs (%d) exceeded", tenantID, maxActive), nil)
	}
	return nil
}

func (s *Service) recoverJobBatchOutcome(ctx context.Context, opts MutateOptions, assignedID string, prepared []preparedBatchItem, recovering bool, policy domain.PlatformPolicy) (idemOutcome[JobBatchResult], bool, error) {
	if !recovering {
		return idemOutcome[JobBatchResult]{}, false, nil
	}
	ids := make([]string, len(prepared))
	for i, item := range prepared {
		ids[i] = item.job.ID
	}
	loaded, err := s.deps.Aux.LoadJobsBatch(ctx, ids)
	if err != nil {
		return idemOutcome[JobBatchResult]{}, false, translateError(err)
	}
	if len(loaded) != len(ids) {
		return idemOutcome[JobBatchResult]{}, false, nil
	}
	recovered := make([]preparedBatchItem, len(prepared))
	for i, entry := range loaded {
		if !entry.Found {
			return idemOutcome[JobBatchResult]{}, false, nil
		}
		var job domain.Job
		if err := json.Unmarshal(entry.Payload, &job); err != nil {
			return idemOutcome[JobBatchResult]{}, false, fmt.Errorf("control: decode recovered batch job %q: %w", ids[i], err)
		}
		recovered[i] = preparedBatchItem{
			key:            prepared[i].key,
			job:            job,
			raw:            entry.Payload,
			upstreamJobIDs: jobDependencyUpstreamIDs(job.DependsOn),
		}
	}
	if err := s.finalizeJobBatch(ctx, opts, assignedID, recovered, policy); err != nil {
		return idemOutcome[JobBatchResult]{}, false, err
	}
	return idemOutcome[JobBatchResult]{Value: buildJobBatchResult(recovered), Revision: 1, Status: 201}, true, nil
}

func (s *Service) finalizeJobBatch(ctx context.Context, opts MutateOptions, assignedID string, prepared []preparedBatchItem, policy domain.PlatformPolicy) error {
	now := s.nowUTC()
	for _, item := range prepared {
		if item.job.PoolID != "" {
			if err := s.deps.Aux.MarkPoolJobMeta(ctx, item.job.PoolID, item.job.ID); err != nil {
				return translateError(err)
			}
		}
		eventID := deterministicEventID("control-saga-event-v1", idempotencyTenant(opts), "create:job-batch", assignedID, item.key, opts.IdempotencyKey)
		impactDecision := newImpactDedupeDecision(item.job, now, policy.DedupePolicy)
		if err := s.finalizeAcceptedJob(ctx, eventID, item.job, policy, impactDecision, opts.retryOverrideFields); err != nil {
			return err
		}
	}
	return nil
}

func buildJobBatchResult(prepared []preparedBatchItem) JobBatchResult {
	items := make([]JobBatchItemResult, len(prepared))
	for i, item := range prepared {
		items[i] = JobBatchItemResult{Key: item.key, Job: item.job}
	}
	return JobBatchResult{Items: items}
}
