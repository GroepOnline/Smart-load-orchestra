package control

import (
	"cmp"
	"context"
	"fmt"
	"slices"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

const (
	defaultJobGraphMaxDepth      = 4
	maxJobGraphDepth             = 16
	defaultJobGraphMaxNodes      = 100
	maxJobGraphNodes             = 200
	jobGraphLineagePageSize      = MaxJobBatchSize
	maxJobGraphLineagePages      = MaxJobBatchSize * 2
	maxJobGraphScannedLineageIDs = MaxJobBatchSize * 8
)

// JobGraphDirection controls traversal direction relative to the root job.
type JobGraphDirection string

const (
	JobGraphDirectionBoth       JobGraphDirection = "both"
	JobGraphDirectionUpstream   JobGraphDirection = "upstream"
	JobGraphDirectionDownstream JobGraphDirection = "downstream"
)

// JobGraphEdgeStatus describes the satisfaction status of a dependency edge.
type JobGraphEdgeStatus string

const (
	JobGraphEdgeStatusSatisfied             JobGraphEdgeStatus = "satisfied"
	JobGraphEdgeStatusSatisfiedAllowFailure JobGraphEdgeStatus = "satisfied_allow_failure"
	JobGraphEdgeStatusWaiting               JobGraphEdgeStatus = "waiting"
	JobGraphEdgeStatusBlocking              JobGraphEdgeStatus = "blocking"
)

// JobGraphTruncationReason identifies why graph traversal stopped early.
type JobGraphTruncationReason string

const (
	JobGraphTruncationMaxDepth             JobGraphTruncationReason = "max_depth"
	JobGraphTruncationMaxNodes             JobGraphTruncationReason = "max_nodes"
	JobGraphTruncationMaxLineagePages      JobGraphTruncationReason = "max_lineage_pages"
	JobGraphTruncationMaxScannedLineageIDs JobGraphTruncationReason = "max_scanned_lineage_ids"
)

// JobGraphOptions configures bounded DAG traversal in GetJobGraph.
type JobGraphOptions struct {
	Direction       JobGraphDirection
	MaxDepth        int
	MaxNodes        int
	IncludeTerminal *bool
}

// JobGraphTriggerContextSummary is a concise summary of a job's trigger provenance.
type JobGraphTriggerContextSummary struct {
	Source     domain.TriggerContextSource `json:"source"`
	TriggerID  string                      `json:"trigger_id,omitempty"`
	ScheduleID string                      `json:"schedule_id,omitempty"`
	EventID    string                      `json:"event_id,omitempty"`
	EventType  string                      `json:"event_type,omitempty"`
	RawSource  string                      `json:"raw_source,omitempty"`
	Subject    string                      `json:"subject,omitempty"`
	Label      string                      `json:"label,omitempty"`
	HopDepth   int                         `json:"hop_depth,omitempty"`
}

// JobGraphNode is one vertex in the returned DAG graph.
type JobGraphNode struct {
	ID             string                         `json:"id"`
	TenantID       string                         `json:"tenant_id"`
	Kind           domain.JobKind                 `json:"kind"`
	State          domain.JobState                `json:"state"`
	Depth          int                            `json:"depth"`
	TriggerContext *JobGraphTriggerContextSummary `json:"trigger_context,omitempty"`
}

// JobGraphEdge is a directed dependency edge from upstream to downstream job.
type JobGraphEdge struct {
	FromJobID      string                 `json:"from_job_id"`
	ToJobID        string                 `json:"to_job_id"`
	AllowFailure   bool                   `json:"allow_failure"`
	ArtifactInputs []domain.ArtifactInput `json:"artifact_inputs,omitempty"`
	OutputInputs   []domain.OutputInput   `json:"output_inputs,omitempty"`
	Status         JobGraphEdgeStatus     `json:"status"`
}

// JobGraph is the bounded multi-hop DAG topology returned by GetJobGraph.
type JobGraph struct {
	RootJobID        string                   `json:"root_job_id"`
	Direction        JobGraphDirection        `json:"direction"`
	MaxDepth         int                      `json:"max_depth"`
	MaxNodes         int                      `json:"max_nodes"`
	IncludeTerminal  bool                     `json:"include_terminal"`
	Nodes            []JobGraphNode           `json:"nodes"`
	Edges            []JobGraphEdge           `json:"edges"`
	Truncated        bool                     `json:"truncated"`
	TruncationReason JobGraphTruncationReason `json:"truncation_reason,omitempty"`
}

type resolvedJobGraphOptions struct {
	direction       JobGraphDirection
	maxDepth        int
	maxNodes        int
	includeTerminal bool
}

func resolveJobGraphOptions(opts JobGraphOptions) (resolvedJobGraphOptions, error) {
	dir := opts.Direction
	if dir == "" {
		dir = JobGraphDirectionBoth
	}
	switch dir {
	case JobGraphDirectionBoth, JobGraphDirectionUpstream, JobGraphDirectionDownstream:
	default:
		return resolvedJobGraphOptions{}, badRequest(fmt.Sprintf("invalid direction %q (want both, upstream, or downstream)", dir), nil)
	}
	maxDepth := opts.MaxDepth
	if maxDepth == 0 {
		maxDepth = defaultJobGraphMaxDepth
	}
	if maxDepth < 1 || maxDepth > maxJobGraphDepth {
		return resolvedJobGraphOptions{}, badRequest(fmt.Sprintf("max_depth must be between 1 and %d", maxJobGraphDepth), nil)
	}
	maxNodes := opts.MaxNodes
	if maxNodes == 0 {
		maxNodes = defaultJobGraphMaxNodes
	}
	if maxNodes < 1 || maxNodes > maxJobGraphNodes {
		return resolvedJobGraphOptions{}, badRequest(fmt.Sprintf("max_nodes must be between 1 and %d", maxJobGraphNodes), nil)
	}
	includeTerminal := true
	if opts.IncludeTerminal != nil {
		includeTerminal = *opts.IncludeTerminal
	}
	return resolvedJobGraphOptions{
		direction:       dir,
		maxDepth:        maxDepth,
		maxNodes:        maxNodes,
		includeTerminal: includeTerminal,
	}, nil
}

// GetJobGraph performs a bounded multi-hop BFS traversal starting at jobID
// using Valkey reverse dependency indexes and LoadJobsBatch, enforcing strict
// same-tenant isolation and explicit truncation flags when caps are reached.
func (s *Service) GetJobGraph(ctx context.Context, jobID string, opts JobGraphOptions) (JobGraph, error) {
	var zero JobGraph
	if err := domain.ValidateEntityID(domain.KindJob, jobID); err != nil {
		return zero, badRequest(err.Error(), err)
	}
	resolved, err := resolveJobGraphOptions(opts)
	if err != nil {
		return zero, err
	}
	root, _, err := s.GetJob(ctx, jobID)
	if err != nil {
		return zero, err
	}
	rootCopy := root
	w := &jobGraphWalker{
		svc:      s,
		root:     root,
		opts:     resolved,
		cache:    map[string]*domain.Job{root.ID: &rootCopy},
		included: map[string]domain.Job{root.ID: root},
		depths:   map[string]int{root.ID: 0},
	}
	if resolved.direction == JobGraphDirectionBoth || resolved.direction == JobGraphDirectionUpstream {
		if err := w.walkUpstream(ctx); err != nil {
			return zero, err
		}
	}
	if resolved.direction == JobGraphDirectionBoth || resolved.direction == JobGraphDirectionDownstream {
		if err := w.walkDownstream(ctx); err != nil {
			return zero, err
		}
	}
	return w.buildResult(), nil
}

type jobGraphWalker struct {
	svc              *Service
	root             domain.Job
	opts             resolvedJobGraphOptions
	cache            map[string]*domain.Job
	included         map[string]domain.Job
	depths           map[string]int
	truncated        bool
	truncationReason JobGraphTruncationReason
	pages            int
	scannedIDs       int
}

func (w *jobGraphWalker) markTruncated(reason JobGraphTruncationReason) {
	w.truncated = true
	if w.truncationReason == "" {
		w.truncationReason = reason
	}
}

func (w *jobGraphWalker) eligibleNeighbor(job *domain.Job) bool {
	if job == nil || job.TenantID != w.root.TenantID {
		return false
	}
	return w.opts.includeTerminal || !isTerminalJobState(job.State)
}

func (w *jobGraphWalker) walkUpstream(ctx context.Context) error {
	frontier := []string{w.root.ID}
	depth := 0
	for len(frontier) > 0 {
		candidateSet := make(map[string]struct{})
		for _, id := range frontier {
			job := w.included[id]
			for _, dep := range job.DependsOn {
				if _, already := w.included[dep.JobID]; already {
					continue
				}
				candidateSet[dep.JobID] = struct{}{}
			}
		}
		if len(candidateSet) == 0 {
			return nil
		}
		candidates := sortedMapKeys(candidateSet)
		if err := w.svc.loadJobsIntoCache(ctx, candidates, w.cache); err != nil {
			return err
		}
		var eligible []domain.Job
		for _, id := range candidates {
			if job := w.cache[id]; w.eligibleNeighbor(job) {
				eligible = append(eligible, *job)
			}
		}
		if len(eligible) == 0 {
			return nil
		}
		if -depth >= w.opts.maxDepth {
			w.markTruncated(JobGraphTruncationMaxDepth)
			return nil
		}
		var nextFrontier []string
		for _, job := range eligible {
			if len(w.included) >= w.opts.maxNodes {
				w.markTruncated(JobGraphTruncationMaxNodes)
				return nil
			}
			w.included[job.ID] = job
			w.depths[job.ID] = depth - 1
			nextFrontier = append(nextFrontier, job.ID)
		}
		frontier = nextFrontier
		depth--
	}
	return nil
}

func (w *jobGraphWalker) walkDownstream(ctx context.Context) error {
	frontier := []string{w.root.ID}
	depth := 0
	for len(frontier) > 0 {
		eligibleMap := make(map[string]domain.Job)
		for _, upstreamID := range frontier {
			childIDs, err := w.scanDownstreamChildren(ctx, upstreamID)
			if err != nil {
				return err
			}
			if len(childIDs) == 0 {
				continue
			}
			if err := w.svc.loadJobsIntoCache(ctx, childIDs, w.cache); err != nil {
				return err
			}
			for _, childID := range childIDs {
				if _, already := w.included[childID]; already {
					continue
				}
				child := w.cache[childID]
				if !w.eligibleNeighbor(child) || !jobDependsOn(*child, upstreamID) {
					continue
				}
				eligibleMap[child.ID] = *child
			}
		}
		if len(eligibleMap) == 0 {
			return nil
		}
		if depth >= w.opts.maxDepth {
			w.markTruncated(JobGraphTruncationMaxDepth)
			return nil
		}
		nextIDs := sortedMapKeys(eligibleMap)
		var nextFrontier []string
		for _, id := range nextIDs {
			if len(w.included) >= w.opts.maxNodes {
				w.markTruncated(JobGraphTruncationMaxNodes)
				return nil
			}
			w.included[id] = eligibleMap[id]
			w.depths[id] = depth + 1
			nextFrontier = append(nextFrontier, id)
		}
		frontier = nextFrontier
		depth++
	}
	return nil
}

func (w *jobGraphWalker) scanDownstreamChildren(ctx context.Context, upstreamID string) ([]string, error) {
	seen := make(map[string]struct{})
	var out []string
	if err := w.scanIndexPages(ctx, upstreamID, w.svc.deps.Aux.ListJobDependencyLineage, seen, &out); err != nil {
		return nil, err
	}
	if err := w.scanIndexPages(ctx, upstreamID, w.svc.deps.Aux.ListDependentJobIDs, seen, &out); err != nil {
		return nil, err
	}
	slices.Sort(out)
	return out, nil
}

func (w *jobGraphWalker) scanIndexPages(ctx context.Context, upstreamID string, listFn func(context.Context, string, string, int) ([]string, string, error), seen map[string]struct{}, out *[]string) error {
	cursor := ""
	for {
		if w.pages >= maxJobGraphLineagePages {
			w.markTruncated(JobGraphTruncationMaxLineagePages)
			return nil
		}
		w.pages++
		page, next, err := listFn(ctx, upstreamID, cursor, jobGraphLineagePageSize)
		if err != nil {
			return translateError(err)
		}
		for _, id := range page {
			if w.scannedIDs >= maxJobGraphScannedLineageIDs {
				w.markTruncated(JobGraphTruncationMaxScannedLineageIDs)
				return nil
			}
			w.scannedIDs++
			if _, already := w.included[id]; already {
				continue
			}
			if _, dup := seen[id]; dup {
				continue
			}
			seen[id] = struct{}{}
			*out = append(*out, id)
		}
		if next == "" {
			return nil
		}
		if w.scannedIDs >= maxJobGraphScannedLineageIDs {
			w.markTruncated(JobGraphTruncationMaxScannedLineageIDs)
			return nil
		}
		if w.pages >= maxJobGraphLineagePages {
			w.markTruncated(JobGraphTruncationMaxLineagePages)
			return nil
		}
		cursor = next
	}
}

func (w *jobGraphWalker) buildResult() JobGraph {
	nodes := make([]JobGraphNode, 0, len(w.included))
	for id, job := range w.included {
		nodes = append(nodes, jobGraphNodeFromJob(job, w.depths[id]))
	}
	slices.SortFunc(nodes, func(a, b JobGraphNode) int {
		if c := cmp.Compare(a.Depth, b.Depth); c != 0 {
			return c
		}
		return cmp.Compare(a.ID, b.ID)
	})

	edges := make([]JobGraphEdge, 0)
	for _, toJob := range w.included {
		for _, dep := range toJob.DependsOn {
			fromJob, ok := w.included[dep.JobID]
			if !ok {
				continue
			}
			var inputs []domain.ArtifactInput
			if len(dep.ArtifactInputs) > 0 {
				inputs = append([]domain.ArtifactInput(nil), dep.ArtifactInputs...)
			}
			var outputInputs []domain.OutputInput
			if len(dep.OutputInputs) > 0 {
				outputInputs = append([]domain.OutputInput(nil), dep.OutputInputs...)
			}
			edges = append(edges, JobGraphEdge{
				FromJobID:      fromJob.ID,
				ToJobID:        toJob.ID,
				AllowFailure:   dep.AllowFailure,
				ArtifactInputs: inputs,
				OutputInputs:   outputInputs,
				Status:         computeJobGraphEdgeStatus(fromJob.State, dep.AllowFailure),
			})
		}
	}
	slices.SortFunc(edges, func(a, b JobGraphEdge) int {
		if c := cmp.Compare(a.FromJobID, b.FromJobID); c != 0 {
			return c
		}
		return cmp.Compare(a.ToJobID, b.ToJobID)
	})

	return JobGraph{
		RootJobID:        w.root.ID,
		Direction:        w.opts.direction,
		MaxDepth:         w.opts.maxDepth,
		MaxNodes:         w.opts.maxNodes,
		IncludeTerminal:  w.opts.includeTerminal,
		Nodes:            nodes,
		Edges:            edges,
		Truncated:        w.truncated,
		TruncationReason: w.truncationReason,
	}
}

func jobGraphNodeFromJob(job domain.Job, depth int) JobGraphNode {
	kind := job.Kind
	if kind == "" {
		kind = domain.JobKindWorkload
	}
	return JobGraphNode{
		ID:             job.ID,
		TenantID:       job.TenantID,
		Kind:           kind,
		State:          job.State,
		Depth:          depth,
		TriggerContext: summarizeTriggerContext(job.TriggerContext),
	}
}

func summarizeTriggerContext(tc *domain.TriggerContext) *JobGraphTriggerContextSummary {
	if tc == nil {
		return nil
	}
	return &JobGraphTriggerContextSummary{
		Source:     tc.Source,
		TriggerID:  tc.TriggerID,
		ScheduleID: tc.ScheduleID,
		EventID:    tc.EventID,
		EventType:  tc.EventType,
		RawSource:  tc.RawSource,
		Subject:    tc.Subject,
		Label:      tc.Label,
		HopDepth:   tc.HopDepth,
	}
}

func computeJobGraphEdgeStatus(upstreamState domain.JobState, allowFailure bool) JobGraphEdgeStatus {
	switch upstreamState {
	case domain.JobSucceeded:
		return JobGraphEdgeStatusSatisfied
	case domain.JobFailed, domain.JobCancelled:
		if allowFailure {
			return JobGraphEdgeStatusSatisfiedAllowFailure
		}
		return JobGraphEdgeStatusBlocking
	default:
		return JobGraphEdgeStatusWaiting
	}
}

func isTerminalJobState(state domain.JobState) bool {
	return state == domain.JobSucceeded || state == domain.JobFailed || state == domain.JobCancelled
}

func jobDependsOn(job domain.Job, upstreamID string) bool {
	for _, dep := range job.DependsOn {
		if dep.JobID == upstreamID {
			return true
		}
	}
	return false
}

func sortedMapKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}
