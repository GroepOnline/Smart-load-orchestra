package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// MaxJobBatchSize bounds the number of jobs submitted in one atomic DAG batch
// or cloned in one subgraph retry request.
const MaxJobBatchSize = 64

// JobBatchDependency declares one upstream edge inside a CreateJobBatch node.
// Exactly one of NodeKey (symbolic intra-batch node) or JobID (pre-existing
// job in the same tenant) must be set.
type JobBatchDependency struct {
	NodeKey        string                 `json:"node_key,omitempty"`
	JobID          string                 `json:"job_id,omitempty"`
	AllowFailure   bool                   `json:"allow_failure,omitempty"`
	ArtifactInputs []domain.ArtifactInput `json:"artifact_inputs,omitempty"`
}

// JobBatchNode is one symbolically keyed job inside a CreateJobBatchRequest.
type JobBatchNode struct {
	Key       string               `json:"key"`
	Job       domain.Job           `json:"job"`
	DependsOn []JobBatchDependency `json:"depends_on,omitempty"`
}

// CreateJobBatchRequest submits a multi-stage DAG of jobs atomically under one
// Idempotency-Key.
type CreateJobBatchRequest struct {
	Nodes []JobBatchNode `json:"nodes"`
}

// JobBatchResultNode pairs a submitted symbolic node key with its admitted Job.
type JobBatchResultNode struct {
	Key string     `json:"key"`
	Job domain.Job `json:"job"`
}

// CreateJobBatchResponse returns the admitted jobs in topological order.
type CreateJobBatchResponse struct {
	Nodes []JobBatchResultNode `json:"nodes"`
}

type preparedBatchNode struct {
	key        string
	job        domain.Job
	raw        json.RawMessage
	overrideOf []string
}

// CreateJobBatch validates a symbolic DAG of jobs up front (acyclicity, tenant
// isolation, budgets, and tenant queued quota), resolves symbolic keys to
// assigned job_ IDs, and commits all jobs atomically under one Idempotency-Key.
func (s *Service) CreateJobBatch(ctx context.Context, opts MutateOptions, req CreateJobBatchRequest) (CreateJobBatchResponse, error) {
	var zero CreateJobBatchResponse
	if opts.ExpectedDispatchMode != nil && !opts.ExpectedDispatchMode.Valid() {
		return zero, badRequest(fmt.Sprintf("invalid expected_dispatch_mode %q", *opts.ExpectedDispatchMode), nil)
	}
	orderedIdx, tenantID, err := validateJobBatchGraph(opts, req.Nodes)
	if err != nil {
		return zero, err
	}
	candidateID, err := s.deps.IDs.NewEntityID(domain.KindJob)
	if err != nil {
		return zero, err
	}
	opts.TenantID = tenantID
	res, err := runIdempotent(ctx, s, opts, "create:job_batch", tenantID, req, "batch:"+candidateID, "",
		func(ctx context.Context, assignedBatchID string, recovering bool) (idemOutcome[CreateJobBatchResponse], error) {
			return s.executeCreateJobBatch(ctx, opts, req, orderedIdx, tenantID, assignedBatchID, recovering)
		})
	if err != nil {
		return zero, err
	}
	return res.Value, nil
}

func (s *Service) executeCreateJobBatch(ctx context.Context, opts MutateOptions, req CreateJobBatchRequest, orderedIdx []int, tenantID, assignedBatchID string, recovering bool) (idemOutcome[CreateJobBatchResponse], error) {
	var out idemOutcome[CreateJobBatchResponse]
	keyToID := make(map[string]string, len(orderedIdx))
	for _, idx := range orderedIdx {
		key := req.Nodes[idx].Key
		keyToID[key] = deterministicEntityID(domain.KindJob, "job-batch-v1", assignedBatchID, key)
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
	if recovering {
		if recovered, ok, err := s.recoverJobBatch(ctx, opts, req, orderedIdx, keyToID, policy); err != nil {
			return out, err
		} else if ok {
			return idemOutcome[CreateJobBatchResponse]{Value: recovered, Status: 201}, nil
		}
	}
	prepared, externalUpstreamIDs, err := s.prepareJobBatchNodes(ctx, opts, req, orderedIdx, keyToID)
	if err != nil {
		return out, beforeSideEffects(err)
	}
	if err := s.validateExternalBatchDependencies(ctx, tenantID, externalUpstreamIDs); err != nil {
		return out, beforeSideEffects(err)
	}
	maxQueued, err := s.checkJobBatchLimits(ctx, tenantID, prepared)
	if err != nil {
		return out, beforeSideEffects(err)
	}
	if opts.DryRun {
		return idemOutcome[CreateJobBatchResponse]{Value: buildJobBatchResponse(prepared), Status: 201}, nil
	}
	if err := s.commitPreparedJobBatch(ctx, opts, "create:job_batch", tenantID, maxQueued, prepared, policy); err != nil {
		return out, err
	}
	return idemOutcome[CreateJobBatchResponse]{Value: buildJobBatchResponse(prepared), Status: 201}, nil
}

func validateJobBatchGraph(opts MutateOptions, nodes []JobBatchNode) ([]int, string, error) {
	if len(nodes) == 0 {
		return nil, "", badRequest("job batch must contain at least one node", nil)
	}
	if len(nodes) > MaxJobBatchSize {
		return nil, "", unprocessable(ErrCodeUnprocessable, fmt.Sprintf("job batch exceeds maximum of %d nodes", MaxJobBatchSize), nil)
	}
	keyIndex := make(map[string]int, len(nodes))
	tenantID := opts.TenantID
	for i, node := range nodes {
		if err := validateBatchNodeKey(node.Key); err != nil {
			return nil, "", unprocessable(ErrCodeUnprocessable, fmt.Sprintf("nodes[%d].key: %s", i, err.Error()), nil)
		}
		if _, dup := keyIndex[node.Key]; dup {
			return nil, "", unprocessable(ErrCodeUnprocessable, fmt.Sprintf("duplicate batch node key %q", node.Key), nil)
		}
		keyIndex[node.Key] = i
		if node.Job.TenantID == "" {
			return nil, "", unprocessable(ErrCodeUnprocessable, fmt.Sprintf("nodes[%d].job.tenant_id is required", i), nil)
		}
		if tenantID == "" {
			tenantID = node.Job.TenantID
		} else if node.Job.TenantID != tenantID {
			return nil, "", unprocessable(ErrCodeUnprocessable, fmt.Sprintf("nodes[%d].job.tenant_id %q does not match batch tenant %q", i, node.Job.TenantID, tenantID), nil)
		}
	}
	ordered, err := topoSortBatchNodes(nodes, keyIndex)
	if err != nil {
		return nil, "", err
	}
	return ordered, tenantID, nil
}

func validateBatchNodeKey(key string) error {
	if key == "" || len(key) > 128 || strings.TrimSpace(key) != key {
		return errors.New("must be a non-empty trimmed key of at most 128 bytes")
	}
	return nil
}

func topoSortBatchNodes(nodes []JobBatchNode, keyIndex map[string]int) ([]int, error) {
	inDegree := make([]int, len(nodes))
	dependents := make([][]int, len(nodes))
	for i, node := range nodes {
		seenLocal := make(map[string]struct{}, len(node.DependsOn))
		for j, dep := range node.DependsOn {
			hasKey := dep.NodeKey != ""
			hasID := dep.JobID != ""
			if hasKey == hasID {
				return nil, unprocessable(ErrCodeUnprocessable, fmt.Sprintf("nodes[%d].depends_on[%d] must set exactly one of node_key or job_id", i, j), nil)
			}
			if !hasKey {
				continue
			}
			upIdx, ok := keyIndex[dep.NodeKey]
			if !ok {
				return nil, unprocessable(ErrCodeUnprocessable, fmt.Sprintf("nodes[%d].depends_on[%d] references unknown node_key %q", i, j, dep.NodeKey), nil)
			}
			if upIdx == i {
				return nil, unprocessable(ErrCodeUnprocessable, fmt.Sprintf("batch node %q cannot depend on itself", node.Key), nil)
			}
			if _, dup := seenLocal[dep.NodeKey]; dup {
				return nil, unprocessable(ErrCodeUnprocessable, fmt.Sprintf("batch node %q has duplicate dependency on %q", node.Key, dep.NodeKey), nil)
			}
			seenLocal[dep.NodeKey] = struct{}{}
			inDegree[i]++
			dependents[upIdx] = append(dependents[upIdx], i)
		}
	}
	queue := make([]int, 0, len(nodes))
	for i, deg := range inDegree {
		if deg == 0 {
			queue = append(queue, i)
		}
	}
	ordered := make([]int, 0, len(nodes))
	for len(queue) > 0 {
		curr := queue[0]
		queue = queue[1:]
		ordered = append(ordered, curr)
		for _, next := range dependents[curr] {
			inDegree[next]--
			if inDegree[next] == 0 {
				queue = append(queue, next)
			}
		}
	}
	if len(ordered) != len(nodes) {
		return nil, unprocessable(ErrCodeUnprocessable, "job batch dependency graph contains a cycle", nil)
	}
	return ordered, nil
}

func (s *Service) prepareJobBatchNodes(ctx context.Context, opts MutateOptions, req CreateJobBatchRequest, orderedIdx []int, keyToID map[string]string) ([]preparedBatchNode, []string, error) {
	now := s.nowUTC()
	prepared := make([]preparedBatchNode, 0, len(orderedIdx))
	externalSet := make(map[string]struct{})
	var externalIDs []string
	for _, idx := range orderedIdx {
		node := req.Nodes[idx]
		job := node.Job
		job.ID = keyToID[node.Key]
		job.SchemaVersion = domain.SchemaV1
		job.Revision = 1
		job.CreatedAt = now
		job.UpdatedAt = now
		if job.IdempotencyKey == "" {
			job.IdempotencyKey = opts.IdempotencyKey + ":" + node.Key
		}
		if err := prepareJobCreateState(&job); err != nil {
			return nil, nil, err
		}
		deps, extIDs, err := resolveBatchNodeDependencies(node, keyToID)
		if err != nil {
			return nil, nil, err
		}
		job.DependsOn = deps
		for _, extID := range extIDs {
			if _, ok := externalSet[extID]; !ok {
				externalSet[extID] = struct{}{}
				externalIDs = append(externalIDs, extID)
			}
		}
		raw, err := json.Marshal(job)
		if err != nil {
			return nil, nil, err
		}
		if err := s.validateJobAdmission(ctx, raw, job); err != nil {
			return nil, nil, err
		}
		prepared = append(prepared, preparedBatchNode{key: node.Key, job: job, raw: raw})
	}
	return prepared, externalIDs, nil
}

func resolveBatchNodeDependencies(node JobBatchNode, keyToID map[string]string) ([]domain.JobDependency, []string, error) {
	total := len(node.Job.DependsOn) + len(node.DependsOn)
	if total == 0 {
		return nil, nil, nil
	}
	if total > domain.MaxJobDependencies {
		return nil, nil, unprocessable(ErrCodeUnprocessable, fmt.Sprintf("batch node %q depends_on exceeds maximum of %d entries", node.Key, domain.MaxJobDependencies), nil)
	}
	out := make([]domain.JobDependency, 0, total)
	seen := make(map[string]struct{}, total)
	var external []string
	for _, dep := range node.Job.DependsOn {
		if _, dup := seen[dep.JobID]; dup {
			return nil, nil, unprocessable(ErrCodeUnprocessable, fmt.Sprintf("batch node %q has duplicate dependency %q", node.Key, dep.JobID), nil)
		}
		seen[dep.JobID] = struct{}{}
		out = append(out, cloneJobDependencies([]domain.JobDependency{dep})[0])
		external = append(external, dep.JobID)
	}
	for _, dep := range node.DependsOn {
		resolvedID := dep.JobID
		if dep.NodeKey != "" {
			resolvedID = keyToID[dep.NodeKey]
		} else {
			external = append(external, resolvedID)
		}
		if _, dup := seen[resolvedID]; dup {
			return nil, nil, unprocessable(ErrCodeUnprocessable, fmt.Sprintf("batch node %q has duplicate dependency %q", node.Key, resolvedID), nil)
		}
		seen[resolvedID] = struct{}{}
		entry := domain.JobDependency{
			JobID:        resolvedID,
			AllowFailure: dep.AllowFailure,
		}
		if len(dep.ArtifactInputs) > 0 {
			entry.ArtifactInputs = append([]domain.ArtifactInput(nil), dep.ArtifactInputs...)
		}
		out = append(out, entry)
	}
	return out, external, nil
}

func (s *Service) validateExternalBatchDependencies(ctx context.Context, tenantID string, externalIDs []string) error {
	if len(externalIDs) == 0 {
		return nil
	}
	loaded, err := s.deps.Aux.LoadJobsBatch(ctx, externalIDs)
	if err != nil {
		return translateError(err)
	}
	if len(loaded) != len(externalIDs) {
		return fmt.Errorf("control: unexpected batch job load count %d for %d external dependency ids", len(loaded), len(externalIDs))
	}
	for i, entry := range loaded {
		if !entry.Found {
			return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("unknown upstream dependency job %q", externalIDs[i]), nil)
		}
		var upstream domain.Job
		if err := json.Unmarshal(entry.Payload, &upstream); err != nil {
			return fmt.Errorf("control: decode upstream job %q: %w", externalIDs[i], err)
		}
		if upstream.TenantID != tenantID {
			return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("upstream dependency job %q belongs to a different tenant", externalIDs[i]), nil)
		}
	}
	return nil
}

func (s *Service) checkJobBatchLimits(ctx context.Context, tenantID string, prepared []preparedBatchNode) (int64, error) {
	budgetUnits := make(map[string]int64)
	for _, node := range prepared {
		if node.job.BudgetID != nil {
			budgetUnits[*node.job.BudgetID] += node.job.EstimatedUnits
		}
	}
	for budgetID, units := range budgetUnits {
		bud, _, err := getEntity[domain.Budget](ctx, s, domain.KindBudget, budgetID)
		if err != nil {
			return 0, err
		}
		if bud.Spent+bud.Reserved+units > bud.Limit {
			return 0, tooManyRequests(ErrCodeBudgetExceeded, fmt.Sprintf("budget %q exhausted", bud.ID), redisstore.ErrBudgetExceeded)
		}
	}
	quota, found, err := s.findTenantQuota(ctx, tenantID)
	if err != nil {
		return 0, err
	}
	if !found {
		return 0, nil
	}
	if quota.MaxQueuedJobs > 0 {
		queued, _, err := s.countTenantJobs(ctx, tenantID)
		if err != nil {
			return 0, err
		}
		if queued+int64(len(prepared)) > quota.MaxQueuedJobs {
			return 0, tooManyRequests(ErrCodeQuotaExceeded, fmt.Sprintf("tenant %q max_queued_jobs (%d) exceeded", tenantID, quota.MaxQueuedJobs), redisstore.ErrTenantQuotaExceeded)
		}
	}
	return quota.MaxQueuedJobs, nil
}

func (s *Service) commitPreparedJobBatch(ctx context.Context, opts MutateOptions, op, tenantID string, maxQueued int64, prepared []preparedBatchNode, policy domain.PlatformPolicy) error {
	items := make([]redisstore.JobBatchAdmissionItem, len(prepared))
	for i, node := range prepared {
		items[i] = redisstore.JobBatchAdmissionItem{
			Payload:        node.raw,
			UpstreamJobIDs: jobDependencyUpstreamIDs(node.job.DependsOn),
		}
	}
	if err := s.deps.Aux.CreateJobBatchAdmission(ctx, tenantID, maxQueued, items); err != nil {
		return translateError(err)
	}
	for _, node := range prepared {
		if err := s.deps.Aux.MarkPoolJobMeta(ctx, node.job.PoolID, node.job.ID); err != nil {
			return translateError(err)
		}
		eventID := sagaEventID(opts, op, node.job.ID)
		if err := s.finalizeAcceptedJob(ctx, eventID, node.job, policy, nil, node.overrideOf); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) recoverJobBatch(ctx context.Context, opts MutateOptions, req CreateJobBatchRequest, orderedIdx []int, keyToID map[string]string, policy domain.PlatformPolicy) (CreateJobBatchResponse, bool, error) {
	ids := make([]string, len(orderedIdx))
	for i, idx := range orderedIdx {
		ids[i] = keyToID[req.Nodes[idx].Key]
	}
	loaded, err := s.deps.Aux.LoadJobsBatch(ctx, ids)
	if err != nil {
		return CreateJobBatchResponse{}, false, translateError(err)
	}
	if len(loaded) != len(ids) || !loaded[0].Found {
		return CreateJobBatchResponse{}, false, nil
	}
	out := make([]JobBatchResultNode, len(orderedIdx))
	for i, idx := range orderedIdx {
		if !loaded[i].Found {
			return CreateJobBatchResponse{}, false, nil
		}
		var job domain.Job
		if err := json.Unmarshal(loaded[i].Payload, &job); err != nil {
			return CreateJobBatchResponse{}, false, fmt.Errorf("control: decode recovered batch job %q: %w", ids[i], err)
		}
		if err := s.deps.Aux.MarkPoolJobMeta(ctx, job.PoolID, job.ID); err != nil {
			return CreateJobBatchResponse{}, false, translateError(err)
		}
		eventID := sagaEventID(opts, "create:job_batch", job.ID)
		if err := s.finalizeAcceptedJob(ctx, eventID, job, policy, nil, nil); err != nil {
			return CreateJobBatchResponse{}, false, err
		}
		out[i] = JobBatchResultNode{Key: req.Nodes[idx].Key, Job: job}
	}
	return CreateJobBatchResponse{Nodes: out}, true, nil
}

func buildJobBatchResponse(prepared []preparedBatchNode) CreateJobBatchResponse {
	out := make([]JobBatchResultNode, len(prepared))
	for i, node := range prepared {
		out[i] = JobBatchResultNode{Key: node.key, Job: node.job}
	}
	return CreateJobBatchResponse{Nodes: out}
}
