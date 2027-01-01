package control

import (
	"context"
	"fmt"
	"slices"

	"github.com/GroepOnline/Smart-load-orchestra/internal/control/dagwalk"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// RetrySubgraphItem maps an original job ID in a retried DAG subgraph to its
// newly admitted replacement Job.
type RetrySubgraphItem struct {
	SourceJobID string     `json:"source_job_id"`
	Job         domain.Job `json:"job"`
}

// RetrySubgraphResult is returned by RetryJobSubgraph in topological order
// (retried root first, followed by its rewired cancelled downstream closure).
type RetrySubgraphResult struct {
	RootSourceJobID string              `json:"root_source_job_id"`
	RootJobID       string              `json:"root_job_id"`
	Items           []RetrySubgraphItem `json:"items"`
}

// RetryJobSubgraph walks {tenant:ctl-job}:dep:lineage:<upstream_id> starting at
// rootJobID, clones the terminal root and its cancelled same-tenant downstream
// closure, rewires internal depends_on edges (preserving ArtifactInputs and
// AllowFailure), and admits the entire replacement subgraph atomically.
func (s *Service) RetryJobSubgraph(ctx context.Context, opts MutateOptions, rootJobID string, overrides ...RetryJobOverrides) (RetrySubgraphResult, error) {
	var zero RetrySubgraphResult
	if err := domain.ValidateEntityID(domain.KindJob, rootJobID); err != nil {
		return zero, badRequest(err.Error(), err)
	}
	override, err := resolveAndValidateRetryJobOverrides(overrides)
	if err != nil {
		return zero, err
	}
	candidateID, err := s.deps.IDs.NewEntityID(domain.KindJob)
	if err != nil {
		return zero, fmt.Errorf("control: generate retry-subgraph anchor id: %w", err)
	}
	payload := retryJobRequestPayload(opts.ExpectedDispatchMode, override)
	res, err := runIdempotent(ctx, s, opts, "retry-subgraph:job", rootJobID, payload, candidateID, "",
		func(ctx context.Context, assignedID string, recovering bool) (idemOutcome[RetrySubgraphResult], error) {
			return s.executeRetryJobSubgraph(ctx, opts, rootJobID, override, assignedID, recovering)
		})
	if err != nil {
		return zero, err
	}
	return res.Value, nil
}

func (s *Service) executeRetryJobSubgraph(ctx context.Context, opts MutateOptions, rootJobID string, override RetryJobOverrides, assignedID string, recovering bool) (idemOutcome[RetrySubgraphResult], error) {
	var out idemOutcome[RetrySubgraphResult]
	root, _, err := s.GetJob(ctx, rootJobID)
	if err != nil {
		return out, beforeSideEffects(err)
	}
	if !jobRetryableTerminal(root.State) {
		return out, beforeSideEffects(conflict(ErrCodeStateConflict, fmt.Sprintf("job %q is in non-terminal state %q and cannot be retried", rootJobID, root.State), nil))
	}
	if opts.TenantID != "" && root.TenantID != opts.TenantID {
		return out, beforeSideEffects(unprocessable(ErrCodeUnprocessable, fmt.Sprintf("job %q tenant %q does not match request tenant %q", rootJobID, root.TenantID, opts.TenantID), nil))
	}
	subgraph, err := s.collectCancelledDownstreamSubgraph(ctx, root)
	if err != nil {
		return out, beforeSideEffects(err)
	}
	batchReq, overrideFields, err := buildRetrySubgraphBatchRequest(root, subgraph, override)
	if err != nil {
		return out, beforeSideEffects(err)
	}
	ordered, tenantID, err := validateAndSortJobBatch(batchReq, opts.TenantID)
	if err != nil {
		return out, beforeSideEffects(err)
	}
	batchOpts := opts
	batchOpts.retryOverrideFields = overrideFields
	batchOut, err := s.executeCreateJobBatch(ctx, batchOpts, ordered, tenantID, assignedID, recovering)
	if err != nil {
		return out, err
	}
	result := RetrySubgraphResult{
		RootSourceJobID: rootJobID,
		Items:           make([]RetrySubgraphItem, len(batchOut.Value.Items)),
	}
	for i, item := range batchOut.Value.Items {
		result.Items[i] = RetrySubgraphItem{
			SourceJobID: item.Key,
			Job:         item.Job,
		}
		if item.Key == rootJobID {
			result.RootJobID = item.Job.ID
		}
	}
	return idemOutcome[RetrySubgraphResult]{Value: result, Revision: 1, Status: 201}, nil
}

const (
	retrySubgraphLineagePageSize      = MaxJobBatchSize
	maxRetrySubgraphLineagePages      = MaxJobBatchSize * 2
	maxRetrySubgraphScannedLineageIDs = MaxJobBatchSize * 8
)

type retrySubgraphCollector struct {
	svc        *Service
	root       domain.Job
	included   map[string]struct{}
	visited    map[string]struct{}
	collected  []domain.Job
	pages      int
	scannedIDs int
}

func (s *Service) collectCancelledDownstreamSubgraph(ctx context.Context, root domain.Job) ([]domain.Job, error) {
	c := &retrySubgraphCollector{
		svc:       s,
		root:      root,
		included:  map[string]struct{}{root.ID: {}},
		visited:   map[string]struct{}{root.ID: {}},
		collected: []domain.Job{root},
	}
	frontier := []string{root.ID}
	for len(frontier) > 0 {
		nextFrontier, err := c.scanFrontierLevel(ctx, frontier)
		if err != nil {
			return nil, err
		}
		frontier = nextFrontier
	}
	return c.collected, nil
}

func (c *retrySubgraphCollector) scanFrontierLevel(ctx context.Context, frontier []string) ([]string, error) {
	active := dagwalk.BuildRequests(frontier, retrySubgraphLineagePageSize, redisstore.JobDependencyIndexLineage)
	var nextFrontier []string
	hitPageCap, err := dagwalk.ScanFrontier(ctx, active, maxRetrySubgraphLineagePages, &c.pages, c.svc.deps.Aux.ListJobDependencyIndexBatch,
		func(reqs []redisstore.JobDependencyScanRequest, pages []redisstore.JobDependencyScanPage) ([]redisstore.JobDependencyScanRequest, bool, error) {
			nextActive, unseen, err := c.consumeLineageBatch(reqs, pages)
			if err != nil {
				return nil, false, err
			}
			if c.pages >= maxRetrySubgraphLineagePages && len(nextActive) > 0 {
				return nil, false, unprocessable(ErrCodeUnprocessable, fmt.Sprintf("retry subgraph lineage scan is incomplete: exceeds maximum of %d pages", maxRetrySubgraphLineagePages), nil)
			}
			added, err := c.processUnseenLineageIDs(ctx, unseen)
			if err != nil {
				return nil, false, err
			}
			nextFrontier = append(nextFrontier, added...)
			return nextActive, false, nil
		})
	if err != nil {
		return nil, translateError(err)
	}
	if hitPageCap {
		return nil, unprocessable(ErrCodeUnprocessable, fmt.Sprintf("retry subgraph lineage scan is incomplete: exceeds maximum of %d pages", maxRetrySubgraphLineagePages), nil)
	}
	return nextFrontier, nil
}

func (c *retrySubgraphCollector) consumeLineageBatch(reqs []redisstore.JobDependencyScanRequest, pages []redisstore.JobDependencyScanPage) ([]redisstore.JobDependencyScanRequest, []string, error) {
	var (
		nextActive []redisstore.JobDependencyScanRequest
		unseen     []string
	)
	for i, page := range pages {
		c.scannedIDs += len(page.Members)
		if c.scannedIDs > maxRetrySubgraphScannedLineageIDs || (c.scannedIDs == maxRetrySubgraphScannedLineageIDs && page.NextCursor != "") {
			return nil, nil, unprocessable(ErrCodeUnprocessable, fmt.Sprintf("retry subgraph lineage scan is incomplete: exceeds maximum of %d scanned jobs", maxRetrySubgraphScannedLineageIDs), nil)
		}
		unseen = append(unseen, c.collectUnseenPageIDs(page.Members)...)
		if page.NextCursor != "" {
			req := reqs[i]
			req.Cursor = page.NextCursor
			nextActive = append(nextActive, req)
		}
	}
	return nextActive, unseen, nil
}

func (c *retrySubgraphCollector) processUnseenLineageIDs(ctx context.Context, unseen []string) ([]string, error) {
	if len(unseen) == 0 {
		return nil, nil
	}
	slices.Sort(unseen)
	var added []string
	for start := 0; start < len(unseen); start += retrySubgraphLineagePageSize {
		chunk := unseen[start:min(start+retrySubgraphLineagePageSize, len(unseen))]
		pageCache := make(map[string]*domain.Job, len(chunk))
		if err := c.svc.loadJobsIntoCache(ctx, chunk, pageCache); err != nil {
			return nil, err
		}
		for _, childID := range chunk {
			child := pageCache[childID]
			if child == nil || child.TenantID != c.root.TenantID || child.State != domain.JobCancelled {
				continue
			}
			if _, dup := c.included[child.ID]; dup {
				continue
			}
			if len(c.collected) >= MaxJobBatchSize {
				return nil, unprocessable(ErrCodeUnprocessable, fmt.Sprintf("retry subgraph exceeds maximum of %d jobs", MaxJobBatchSize), nil)
			}
			c.included[child.ID] = struct{}{}
			c.collected = append(c.collected, *child)
			added = append(added, child.ID)
		}
	}
	return added, nil
}

func (c *retrySubgraphCollector) collectUnseenPageIDs(page []string) []string {
	var unseen []string
	for _, childID := range page {
		if _, seen := c.visited[childID]; seen {
			continue
		}
		c.visited[childID] = struct{}{}
		unseen = append(unseen, childID)
	}
	return unseen
}

func buildRetrySubgraphBatchRequest(root domain.Job, subgraph []domain.Job, override RetryJobOverrides) (JobBatchRequest, []string, error) {
	subgraphSet := make(map[string]struct{}, len(subgraph))
	for _, job := range subgraph {
		subgraphSet[job.ID] = struct{}{}
	}
	items := make([]JobBatchItem, 0, len(subgraph))
	var rootChanged []string
	for _, source := range subgraph {
		var (
			cloned domain.Job
			err    error
		)
		if source.ID == root.ID {
			cloned, rootChanged, err = applyRetryJobOverrides(source, "", override)
			if err != nil {
				return JobBatchRequest{}, nil, err
			}
		} else {
			cloned = cloneJobForRetry(source, "")
		}
		deps, err := buildRetrySubgraphItemDeps(source.ID == root.ID, cloned.DependsOn, subgraphSet, override.DependsOnRemap)
		if err != nil {
			return JobBatchRequest{}, nil, err
		}
		cloned.DependsOn = nil
		items = append(items, JobBatchItem{
			Key:       source.ID,
			Job:       cloned,
			DependsOn: deps,
		})
	}
	return JobBatchRequest{Items: items}, rootChanged, nil
}

func buildRetrySubgraphItemDeps(isRoot bool, deps []domain.JobDependency, subgraphSet map[string]struct{}, remap map[string]string) ([]JobBatchDependency, error) {
	if len(deps) == 0 {
		return nil, nil
	}
	out := make([]JobBatchDependency, 0, len(deps))
	seen := make(map[string]struct{}, len(deps))
	for _, dep := range deps {
		var inputs []domain.ArtifactInput
		if len(dep.ArtifactInputs) > 0 {
			inputs = append([]domain.ArtifactInput(nil), dep.ArtifactInputs...)
		}
		if !isRoot {
			if _, inSubgraph := subgraphSet[dep.JobID]; inSubgraph {
				if _, dup := seen["key:"+dep.JobID]; dup {
					return nil, unprocessable(ErrCodeUnprocessable, fmt.Sprintf("retry subgraph produces duplicate dependency %q", dep.JobID), nil)
				}
				seen["key:"+dep.JobID] = struct{}{}
				out = append(out, JobBatchDependency{
					BatchKey:       dep.JobID,
					AllowFailure:   dep.AllowFailure,
					ArtifactInputs: inputs,
				})
				continue
			}
		}
		targetID := dep.JobID
		if !isRoot && len(remap) > 0 {
			if replacement, ok := remap[targetID]; ok {
				targetID = replacement
			}
		}
		if _, dup := seen["job:"+targetID]; dup {
			return nil, unprocessable(ErrCodeUnprocessable, fmt.Sprintf("retry subgraph produces duplicate dependency %q", targetID), nil)
		}
		seen["job:"+targetID] = struct{}{}
		out = append(out, JobBatchDependency{
			JobID:          targetID,
			AllowFailure:   dep.AllowFailure,
			ArtifactInputs: inputs,
		})
	}
	return out, nil
}
