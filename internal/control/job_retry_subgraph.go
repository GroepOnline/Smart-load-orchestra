package control

import (
	"context"
	"fmt"
	"slices"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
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
	frontier   []string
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
		frontier:  []string{root.ID},
		collected: []domain.Job{root},
	}
	for head := 0; head < len(c.frontier); head++ {
		if err := c.scanNodeLineage(ctx, c.frontier[head]); err != nil {
			return nil, err
		}
	}
	return c.collected, nil
}

func (c *retrySubgraphCollector) scanNodeLineage(ctx context.Context, upstreamJobID string) error {
	cursor := ""
	for {
		if c.pages >= maxRetrySubgraphLineagePages {
			return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("retry subgraph lineage scan is incomplete: exceeds maximum of %d pages", maxRetrySubgraphLineagePages), nil)
		}
		c.pages++
		page, next, err := c.svc.deps.Aux.ListJobDependencyLineage(ctx, upstreamJobID, cursor, retrySubgraphLineagePageSize)
		if err != nil {
			return translateError(err)
		}
		c.scannedIDs += len(page)
		if c.scannedIDs > maxRetrySubgraphScannedLineageIDs || (c.scannedIDs == maxRetrySubgraphScannedLineageIDs && next != "") {
			return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("retry subgraph lineage scan is incomplete: exceeds maximum of %d scanned jobs", maxRetrySubgraphScannedLineageIDs), nil)
		}
		if c.pages == maxRetrySubgraphLineagePages && next != "" {
			return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("retry subgraph lineage scan is incomplete: exceeds maximum of %d pages", maxRetrySubgraphLineagePages), nil)
		}
		if err := c.processLineagePage(ctx, page); err != nil {
			return err
		}
		if next == "" {
			return nil
		}
		cursor = next
	}
}

func (c *retrySubgraphCollector) processLineagePage(ctx context.Context, page []string) error {
	unseen := c.collectUnseenPageIDs(page)
	if len(unseen) == 0 {
		return nil
	}
	slices.Sort(unseen)
	pageCache := make(map[string]*domain.Job, len(unseen))
	if err := c.svc.loadJobsIntoCache(ctx, unseen, pageCache); err != nil {
		return err
	}
	for _, childID := range unseen {
		child := pageCache[childID]
		if child == nil || child.TenantID != c.root.TenantID || child.State != domain.JobCancelled {
			continue
		}
		if _, dup := c.included[child.ID]; dup {
			continue
		}
		if len(c.collected) >= MaxJobBatchSize {
			return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("retry subgraph exceeds maximum of %d jobs", MaxJobBatchSize), nil)
		}
		c.included[child.ID] = struct{}{}
		c.collected = append(c.collected, *child)
		c.frontier = append(c.frontier, child.ID)
	}
	return nil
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
