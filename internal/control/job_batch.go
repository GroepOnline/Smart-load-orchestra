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
}

// JobBatchItem describes a single job node in a CreateJobBatch request.
type JobBatchItem struct {
	Key       string               `json:"key"`
	Job       domain.Job           `json:"job"`
	DependsOn []JobBatchDependency `json:"depends_on,omitempty"`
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

func validateAndSortJobBatch(req JobBatchRequest, expectedTenant string) ([]JobBatchItem, string, error) {
	if len(req.Items) == 0 {
		return nil, "", unprocessable(ErrCodeUnprocessable, "job batch must contain at least one item", nil)
	}
	if len(req.Items) > MaxJobBatchSize {
		return nil, "", unprocessable(ErrCodeUnprocessable, fmt.Sprintf("job batch exceeds maximum of %d items", MaxJobBatchSize), nil)
	}
	indexByKey := make(map[string]int, len(req.Items))
	var tenantID string
	for i, item := range req.Items {
		if err := validateBatchItemKey(item.Key); err != nil {
			return nil, "", err
		}
		if _, dup := indexByKey[item.Key]; dup {
			return nil, "", unprocessable(ErrCodeUnprocessable, fmt.Sprintf("duplicate batch item key %q", item.Key), nil)
		}
		indexByKey[item.Key] = i
		if item.Job.TenantID == "" {
			return nil, "", unprocessable(ErrCodeUnprocessable, fmt.Sprintf("batch item %q requires tenant_id", item.Key), nil)
		}
		if tenantID == "" {
			tenantID = item.Job.TenantID
		} else if item.Job.TenantID != tenantID {
			return nil, "", unprocessable(ErrCodeUnprocessable, fmt.Sprintf("batch item %q belongs to tenant %q, expected %q", item.Key, item.Job.TenantID, tenantID), nil)
		}
		if expectedTenant != "" && item.Job.TenantID != expectedTenant {
			return nil, "", unprocessable(ErrCodeUnprocessable, fmt.Sprintf("batch item %q tenant %q does not match request tenant %q", item.Key, item.Job.TenantID, expectedTenant), nil)
		}
	}
	ordered, err := topoSortJobBatchItems(req.Items, indexByKey)
	if err != nil {
		return nil, "", err
	}
	return ordered, tenantID, nil
}

func validateBatchItemKey(key string) error {
	if key == "" || len(key) > 128 {
		return unprocessable(ErrCodeUnprocessable, "batch item key must be 1..128 characters", nil)
	}
	for _, r := range key {
		if r < 0x21 || r == 0x7f {
			return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("batch item key %q contains whitespace or control characters", key), nil)
		}
	}
	return nil
}

func topoSortJobBatchItems(items []JobBatchItem, indexByKey map[string]int) ([]JobBatchItem, error) {
	inDegree := make([]int, len(items))
	dependents := make([][]int, len(items))
	for i, item := range items {
		seenBatchKeys := make(map[string]struct{}, len(item.DependsOn))
		seenJobIDs := make(map[string]struct{}, len(item.DependsOn)+len(item.Job.DependsOn))
		for _, dep := range item.Job.DependsOn {
			seenJobIDs[dep.JobID] = struct{}{}
		}
		for _, dep := range item.DependsOn {
			if err := validateBatchDependencyEdge(item.Key, dep, indexByKey, seenBatchKeys, seenJobIDs); err != nil {
				return nil, err
			}
			if dep.BatchKey != "" {
				upIdx := indexByKey[dep.BatchKey]
				dependents[upIdx] = append(dependents[upIdx], i)
				inDegree[i]++
			}
		}
		if len(item.DependsOn)+len(item.Job.DependsOn) > domain.MaxJobDependencies {
			return nil, unprocessable(ErrCodeUnprocessable, fmt.Sprintf("batch item %q depends_on exceeds maximum of %d entries", item.Key, domain.MaxJobDependencies), nil)
		}
	}
	queue := make([]int, 0, len(items))
	for i, deg := range inDegree {
		if deg == 0 {
			queue = append(queue, i)
		}
	}
	ordered := make([]JobBatchItem, 0, len(items))
	for head := 0; head < len(queue); head++ {
		cur := queue[head]
		ordered = append(ordered, items[cur])
		for _, next := range dependents[cur] {
			inDegree[next]--
			if inDegree[next] == 0 {
				queue = append(queue, next)
			}
		}
	}
	if len(ordered) != len(items) {
		return nil, unprocessable(ErrCodeUnprocessable, "job batch contains a dependency cycle", nil)
	}
	return ordered, nil
}

func validateBatchDependencyEdge(itemKey string, dep JobBatchDependency, indexByKey map[string]int, seenBatchKeys, seenJobIDs map[string]struct{}) error {
	hasKey := dep.BatchKey != ""
	hasID := dep.JobID != ""
	if hasKey == hasID {
		return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("batch item %q dependency must specify exactly one of batch_key or job_id", itemKey), nil)
	}
	if hasKey {
		if dep.BatchKey == itemKey {
			return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("batch item %q cannot depend on itself", itemKey), nil)
		}
		if _, exists := indexByKey[dep.BatchKey]; !exists {
			return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("batch item %q references unknown batch_key %q", itemKey, dep.BatchKey), nil)
		}
		if _, dup := seenBatchKeys[dep.BatchKey]; dup {
			return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("batch item %q has duplicate batch_key dependency %q", itemKey, dep.BatchKey), nil)
		}
		seenBatchKeys[dep.BatchKey] = struct{}{}
		return nil
	}
	if err := domain.ValidateEntityID(domain.KindJob, dep.JobID); err != nil {
		return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("batch item %q dependency job_id: %s", itemKey, err.Error()), err)
	}
	if _, dup := seenJobIDs[dep.JobID]; dup {
		return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("batch item %q has duplicate job_id dependency %q", itemKey, dep.JobID), nil)
	}
	seenJobIDs[dep.JobID] = struct{}{}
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
		job.ID = idByKey[item.Key]
		job.SchemaVersion = domain.SchemaV1
		job.Revision = 1
		job.CreatedAt = now
		job.UpdatedAt = now
		if err := prepareJobCreateState(&job); err != nil {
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
		})
	}
	return deps
}

func (s *Service) validateExternalBatchUpstreams(ctx context.Context, tenantID string, prepared []preparedBatchItem) error {
	internalIDs := make(map[string]struct{}, len(prepared))
	for _, item := range prepared {
		internalIDs[item.job.ID] = struct{}{}
	}
	var external []string
	seen := make(map[string]struct{})
	for _, item := range prepared {
		for _, upID := range item.upstreamJobIDs {
			if _, isInternal := internalIDs[upID]; isInternal {
				continue
			}
			if _, dup := seen[upID]; dup {
				continue
			}
			seen[upID] = struct{}{}
			external = append(external, upID)
		}
	}
	if len(external) == 0 {
		return nil
	}
	loaded, err := s.deps.Aux.LoadJobsBatch(ctx, external)
	if err != nil {
		return translateError(err)
	}
	if len(loaded) != len(external) {
		return fmt.Errorf("control: unexpected batch upstream load count %d for %d ids", len(loaded), len(external))
	}
	for i, entry := range loaded {
		upID := external[i]
		if !entry.Found {
			return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("unknown upstream dependency job %q", upID), nil)
		}
		var upstream domain.Job
		if err := json.Unmarshal(entry.Payload, &upstream); err != nil {
			return fmt.Errorf("control: decode upstream job %q: %w", upID, err)
		}
		if upstream.TenantID != tenantID {
			return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("upstream dependency job %q belongs to a different tenant", upID), nil)
		}
	}
	return nil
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
		if err := s.deps.Aux.MarkPoolJobMeta(ctx, item.job.PoolID, item.job.ID); err != nil {
			return translateError(err)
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
