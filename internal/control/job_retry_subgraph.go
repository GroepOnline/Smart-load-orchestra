package control

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// RetryJobSubgraphNode pairs an original job ID from the failed/cancelled
// subgraph with its newly cloned queued job.
type RetryJobSubgraphNode struct {
	OriginalJobID string     `json:"original_job_id"`
	Job           domain.Job `json:"job"`
}

// RetryJobSubgraphResponse returns the cloned root job and its remapped
// cancelled downstream closure in topological order.
type RetryJobSubgraphResponse struct {
	RootJobID string                 `json:"root_job_id"`
	Nodes     []RetryJobSubgraphNode `json:"nodes"`
}

// RetryJobSubgraph walks {tenant:ctl-job}:dep:down:<upstream_id> from
// rootJobID to collect the terminal root job and its same-tenant cancelled
// downstream closure, clones them in topological order with remapped
// depends_on edges and retry_of_job_id links, and commits them atomically.
func (s *Service) RetryJobSubgraph(ctx context.Context, opts MutateOptions, rootJobID string, overrides ...RetryJobOverrides) (RetryJobSubgraphResponse, error) {
	var zero RetryJobSubgraphResponse
	if err := domain.ValidateEntityID(domain.KindJob, rootJobID); err != nil {
		return zero, badRequest(err.Error(), err)
	}
	if opts.ExpectedDispatchMode != nil && !opts.ExpectedDispatchMode.Valid() {
		return zero, badRequest(fmt.Sprintf("invalid expected_dispatch_mode %q", *opts.ExpectedDispatchMode), nil)
	}
	override, err := resolveAndValidateRetryJobOverrides(overrides)
	if err != nil {
		return zero, err
	}
	candidateID, err := s.deps.IDs.NewEntityID(domain.KindJob)
	if err != nil {
		return zero, err
	}
	reqPayload := retryJobRequestPayload(opts.ExpectedDispatchMode, override)
	res, err := runIdempotent(ctx, s, opts, "retry:job_subgraph", rootJobID, reqPayload, "subgraph:"+candidateID, "",
		func(ctx context.Context, assignedBatchID string, recovering bool) (idemOutcome[RetryJobSubgraphResponse], error) {
			return s.executeRetryJobSubgraph(ctx, opts, rootJobID, override, assignedBatchID, recovering)
		})
	if err != nil {
		return zero, err
	}
	return res.Value, nil
}

func (s *Service) executeRetryJobSubgraph(ctx context.Context, opts MutateOptions, rootJobID string, override RetryJobOverrides, assignedBatchID string, recovering bool) (idemOutcome[RetryJobSubgraphResponse], error) {
	var out idemOutcome[RetryJobSubgraphResponse]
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
	root, _, err := s.GetJob(ctx, rootJobID)
	if err != nil {
		return out, beforeSideEffects(err)
	}
	if !jobRetryableTerminal(root.State) {
		return out, beforeSideEffects(conflict(ErrCodeStateConflict, fmt.Sprintf("job %q is in active state %q and cannot be retried", rootJobID, root.State), nil))
	}
	closure, err := s.collectCancelledDownstreamClosure(ctx, root)
	if err != nil {
		return out, beforeSideEffects(err)
	}
	ordered, err := topoSortSubgraphJobs(closure)
	if err != nil {
		return out, beforeSideEffects(err)
	}
	remap := make(map[string]string, len(ordered)+len(override.DependsOnRemap))
	for k, v := range override.DependsOnRemap {
		remap[k] = v
	}
	newIDs := make(map[string]string, len(ordered))
	for _, job := range ordered {
		newID := deterministicEntityID(domain.KindJob, "retry-subgraph-v1", assignedBatchID, job.ID)
		newIDs[job.ID] = newID
		remap[job.ID] = newID
	}
	if recovering {
		if recovered, ok, err := s.recoverRetrySubgraph(ctx, opts, rootJobID, ordered, newIDs, policy); err != nil {
			return out, err
		} else if ok {
			return idemOutcome[RetryJobSubgraphResponse]{Value: recovered, Status: 201}, nil
		}
	}
	prepared, err := s.prepareRetrySubgraphNodes(ctx, opts, rootJobID, ordered, newIDs, remap, override)
	if err != nil {
		return out, beforeSideEffects(err)
	}
	maxQueued, err := s.checkJobBatchLimits(ctx, root.TenantID, prepared)
	if err != nil {
		return out, beforeSideEffects(err)
	}
	if opts.DryRun {
		return idemOutcome[RetryJobSubgraphResponse]{Value: buildRetrySubgraphResponse(newIDs[rootJobID], prepared), Status: 201}, nil
	}
	opts.TenantID = root.TenantID
	if err := s.commitPreparedJobBatch(ctx, opts, "retry:job_subgraph", root.TenantID, maxQueued, prepared, policy); err != nil {
		return out, err
	}
	return idemOutcome[RetryJobSubgraphResponse]{Value: buildRetrySubgraphResponse(newIDs[rootJobID], prepared), Status: 201}, nil
}

func (s *Service) collectCancelledDownstreamClosure(ctx context.Context, root domain.Job) ([]domain.Job, error) {
	pageLimit := s.cfg.MaxPageLimit
	if pageLimit < 1 {
		pageLimit = MaxJobBatchSize
	}
	visited := map[string]struct{}{root.ID: {}}
	closure := []domain.Job{root}
	frontier := []string{root.ID}
	for len(frontier) > 0 {
		upstreamID := frontier[0]
		frontier = frontier[1:]
		childIDs, err := s.listAllDependentJobIDs(ctx, upstreamID, pageLimit)
		if err != nil {
			return nil, err
		}
		var unseen []string
		for _, childID := range childIDs {
			if _, ok := visited[childID]; !ok {
				visited[childID] = struct{}{}
				unseen = append(unseen, childID)
			}
		}
		if len(unseen) == 0 {
			continue
		}
		loaded, err := s.deps.Aux.LoadJobsBatch(ctx, unseen)
		if err != nil {
			return nil, translateError(err)
		}
		for i, entry := range loaded {
			if !entry.Found {
				continue
			}
			var child domain.Job
			if err := json.Unmarshal(entry.Payload, &child); err != nil {
				return nil, fmt.Errorf("control: decode downstream job %q: %w", unseen[i], err)
			}
			if child.TenantID != root.TenantID || child.State != domain.JobCancelled {
				continue
			}
			closure = append(closure, child)
			if len(closure) > MaxJobBatchSize {
				return nil, unprocessable(ErrCodeUnprocessable, fmt.Sprintf("retry subgraph exceeds maximum of %d jobs", MaxJobBatchSize), nil)
			}
			frontier = append(frontier, child.ID)
		}
	}
	return closure, nil
}

func (s *Service) listAllDependentJobIDs(ctx context.Context, upstreamID string, pageLimit int) ([]string, error) {
	var all []string
	cursor := ""
	for {
		ids, next, err := s.deps.Aux.ListDependentJobIDs(ctx, upstreamID, cursor, pageLimit)
		if err != nil {
			return nil, translateError(err)
		}
		all = append(all, ids...)
		if next == "" {
			return all, nil
		}
		cursor = next
	}
}

func topoSortSubgraphJobs(jobs []domain.Job) ([]domain.Job, error) {
	byID := make(map[string]int, len(jobs))
	for i, j := range jobs {
		byID[j.ID] = i
	}
	inDegree := make([]int, len(jobs))
	dependents := make([][]int, len(jobs))
	for i, j := range jobs {
		for _, dep := range j.DependsOn {
			if upIdx, ok := byID[dep.JobID]; ok {
				inDegree[i]++
				dependents[upIdx] = append(dependents[upIdx], i)
			}
		}
	}
	ready := make([]int, 0, len(jobs))
	for i, deg := range inDegree {
		if deg == 0 {
			ready = append(ready, i)
		}
	}
	slices.SortFunc(ready, func(a, b int) int { return cmp.Compare(jobs[a].ID, jobs[b].ID) })
	ordered := make([]domain.Job, 0, len(jobs))
	for len(ready) > 0 {
		curr := ready[0]
		ready = ready[1:]
		ordered = append(ordered, jobs[curr])
		for _, next := range dependents[curr] {
			inDegree[next]--
			if inDegree[next] == 0 {
				ready = append(ready, next)
			}
		}
		slices.SortFunc(ready, func(a, b int) int { return cmp.Compare(jobs[a].ID, jobs[b].ID) })
	}
	if len(ordered) != len(jobs) {
		return nil, unprocessable(ErrCodeUnprocessable, "subgraph dependency cycle detected", nil)
	}
	return ordered, nil
}

func (s *Service) prepareRetrySubgraphNodes(ctx context.Context, opts MutateOptions, rootJobID string, ordered []domain.Job, newIDs, remap map[string]string, rootOverride RetryJobOverrides) ([]preparedBatchNode, error) {
	now := s.nowUTC()
	prepared := make([]preparedBatchNode, 0, len(ordered))
	for _, src := range ordered {
		nodeOverride := RetryJobOverrides{DependsOnRemap: remap}
		if src.ID == rootJobID {
			nodeOverride = rootOverride
			nodeOverride.DependsOnRemap = remap
		}
		cloned, changedFields, err := applyRetryJobOverrides(src, opts.IdempotencyKey+":"+src.ID, nodeOverride)
		if err != nil {
			return nil, err
		}
		cloned.ID = newIDs[src.ID]
		cloned.SchemaVersion = domain.SchemaV1
		cloned.Revision = 1
		cloned.CreatedAt = now
		cloned.UpdatedAt = now
		raw, err := json.Marshal(cloned)
		if err != nil {
			return nil, err
		}
		if err := s.validateJobAdmission(ctx, raw, cloned); err != nil {
			return nil, err
		}
		prepared = append(prepared, preparedBatchNode{
			key:        src.ID,
			job:        cloned,
			raw:        raw,
			overrideOf: changedFields,
		})
	}
	return prepared, nil
}

func (s *Service) recoverRetrySubgraph(ctx context.Context, opts MutateOptions, rootJobID string, ordered []domain.Job, newIDs map[string]string, policy domain.PlatformPolicy) (RetryJobSubgraphResponse, bool, error) {
	ids := make([]string, len(ordered))
	for i, src := range ordered {
		ids[i] = newIDs[src.ID]
	}
	loaded, err := s.deps.Aux.LoadJobsBatch(ctx, ids)
	if err != nil {
		return RetryJobSubgraphResponse{}, false, translateError(err)
	}
	if len(loaded) != len(ids) || !loaded[0].Found {
		return RetryJobSubgraphResponse{}, false, nil
	}
	nodes := make([]RetryJobSubgraphNode, len(ordered))
	for i, src := range ordered {
		if !loaded[i].Found {
			return RetryJobSubgraphResponse{}, false, nil
		}
		var job domain.Job
		if err := json.Unmarshal(loaded[i].Payload, &job); err != nil {
			return RetryJobSubgraphResponse{}, false, fmt.Errorf("control: decode recovered subgraph job %q: %w", ids[i], err)
		}
		if err := s.deps.Aux.MarkPoolJobMeta(ctx, job.PoolID, job.ID); err != nil {
			return RetryJobSubgraphResponse{}, false, translateError(err)
		}
		eventID := sagaEventID(opts, "retry:job_subgraph", job.ID)
		if err := s.finalizeAcceptedJob(ctx, eventID, job, policy, nil, nil); err != nil {
			return RetryJobSubgraphResponse{}, false, err
		}
		nodes[i] = RetryJobSubgraphNode{OriginalJobID: src.ID, Job: job}
	}
	return RetryJobSubgraphResponse{RootJobID: newIDs[rootJobID], Nodes: nodes}, true, nil
}

func buildRetrySubgraphResponse(newRootID string, prepared []preparedBatchNode) RetryJobSubgraphResponse {
	nodes := make([]RetryJobSubgraphNode, len(prepared))
	for i, node := range prepared {
		nodes[i] = RetryJobSubgraphNode{OriginalJobID: node.key, Job: node.job}
	}
	return RetryJobSubgraphResponse{RootJobID: newRootID, Nodes: nodes}
}
