package control

import (
	"context"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type jobBatchControlService interface {
	CreateJobBatch(ctx context.Context, opts controlsvc.MutateOptions, req controlsvc.JobBatchRequest) (controlsvc.JobBatchResult, error)
	RetryJobSubgraph(ctx context.Context, opts controlsvc.MutateOptions, rootJobID string, overrides ...controlsvc.RetryJobOverrides) (controlsvc.RetrySubgraphResult, error)
	GetJobGraph(ctx context.Context, jobID string, opts controlsvc.JobGraphOptions) (controlsvc.JobGraph, error)
}

var _ jobBatchControlService = (*controlsvc.Service)(nil)

// JobBatchTransport adapts atomic DAG batch admission and subgraph retry
// endpoints to the Plane 1 StrictServer boundary.
type JobBatchTransport struct {
	svc jobBatchControlService
}

// NewJobBatchTransport constructs a JobBatchTransport backed by svc.
func NewJobBatchTransport(svc jobBatchControlService) *JobBatchTransport {
	return &JobBatchTransport{svc: svc}
}

// CreateJobBatch handles POST /v1/control/jobs/batch.
func (a *JobBatchTransport) CreateJobBatch(ctx context.Context, request CreateJobBatchRequestObject) (CreateJobBatchResponseObject, error) {
	if request.Body == nil {
		return nil, transportBadRequest("job batch request body is required")
	}
	req, err := convertJSON[JobBatchRequest, controlsvc.JobBatchRequest](*request.Body)
	if err != nil {
		return nil, err
	}
	opts := mutationOptions(ctx, request.Params.IdempotencyKey, request.Params.DryRun)
	if request.Params.ExpectedDispatchMode != nil {
		expected := domain.DispatchMode(string(*request.Params.ExpectedDispatchMode))
		opts.ExpectedDispatchMode = &expected
	}
	result, err := a.svc.CreateJobBatch(ctx, opts, req)
	if err != nil {
		return nil, err
	}
	body, err := convertJSON[controlsvc.JobBatchResult, JobBatchResult](result)
	if err != nil {
		return nil, err
	}
	return CreateJobBatch201JSONResponse(body), nil
}

// RetryJobSubgraph handles POST /v1/control/jobs/{id}/retry-subgraph.
func (a *JobBatchTransport) RetryJobSubgraph(ctx context.Context, request RetryJobSubgraphRequestObject) (RetryJobSubgraphResponseObject, error) {
	opts := mutationOptions(ctx, request.Params.IdempotencyKey, request.Params.DryRun)
	if request.Params.ExpectedDispatchMode != nil {
		expected := domain.DispatchMode(string(*request.Params.ExpectedDispatchMode))
		opts.ExpectedDispatchMode = &expected
	}
	overrides := retryJobOverridesFromRequest(request.Body)
	result, err := a.svc.RetryJobSubgraph(ctx, opts, request.Id, overrides)
	if err != nil {
		return nil, err
	}
	body, err := convertJSON[controlsvc.RetrySubgraphResult, RetrySubgraphResult](result)
	if err != nil {
		return nil, err
	}
	return RetryJobSubgraph201JSONResponse(body), nil
}

// GetJobGraph handles GET /v1/control/jobs/{id}/graph.
func (a *JobBatchTransport) GetJobGraph(ctx context.Context, request GetJobGraphRequestObject) (GetJobGraphResponseObject, error) {
	var opts controlsvc.JobGraphOptions
	if request.Params.Direction != nil {
		opts.Direction = controlsvc.JobGraphDirection(string(*request.Params.Direction))
	}
	if request.Params.MaxDepth != nil {
		if *request.Params.MaxDepth < 1 {
			return nil, transportBadRequest("max_depth must be >= 1")
		}
		opts.MaxDepth = *request.Params.MaxDepth
	}
	if request.Params.MaxNodes != nil {
		if *request.Params.MaxNodes < 1 {
			return nil, transportBadRequest("max_nodes must be >= 1")
		}
		opts.MaxNodes = *request.Params.MaxNodes
	}
	if request.Params.IncludeTerminal != nil {
		includeTerminal := *request.Params.IncludeTerminal
		opts.IncludeTerminal = &includeTerminal
	}
	graph, err := a.svc.GetJobGraph(ctx, request.Id, opts)
	if err != nil {
		return nil, err
	}
	body, err := convertJSON[controlsvc.JobGraph, JobGraph](graph)
	if err != nil {
		return nil, err
	}
	return GetJobGraph200JSONResponse(body), nil
}
