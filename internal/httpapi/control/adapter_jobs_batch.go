package control

import (
	"context"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type batchJobControlService interface {
	CreateJobBatch(ctx context.Context, opts controlsvc.MutateOptions, req controlsvc.CreateJobBatchRequest) (controlsvc.CreateJobBatchResponse, error)
	RetryJobSubgraph(ctx context.Context, opts controlsvc.MutateOptions, rootJobID string, overrides ...controlsvc.RetryJobOverrides) (controlsvc.RetryJobSubgraphResponse, error)
}

var _ batchJobControlService = (*controlsvc.Service)(nil)

// BatchJobTransport adapts atomic DAG batch job admission and subgraph retry
// endpoints to the Plane 1 StrictServer boundary.
type BatchJobTransport struct {
	svc batchJobControlService
}

// NewBatchJobTransport constructs a BatchJobTransport backed by svc.
func NewBatchJobTransport(svc batchJobControlService) *BatchJobTransport {
	return &BatchJobTransport{svc: svc}
}

// CreateJobBatch handles POST /v1/control/jobs/batch.
func (a *BatchJobTransport) CreateJobBatch(ctx context.Context, request CreateJobBatchRequestObject) (CreateJobBatchResponseObject, error) {
	if request.Body == nil {
		return nil, transportBadRequest("create job batch body is required")
	}
	req, err := convertJSON[CreateJobBatchRequest, controlsvc.CreateJobBatchRequest](*request.Body)
	if err != nil {
		return nil, err
	}
	opts := mutationOptions(ctx, request.Params.IdempotencyKey, request.Params.DryRun)
	if request.Params.ExpectedDispatchMode != nil {
		expected := domain.DispatchMode(string(*request.Params.ExpectedDispatchMode))
		opts.ExpectedDispatchMode = &expected
	}
	resp, err := a.svc.CreateJobBatch(ctx, opts, req)
	if err != nil {
		return nil, err
	}
	body, err := convertJSON[controlsvc.CreateJobBatchResponse, CreateJobBatchResponse](resp)
	if err != nil {
		return nil, err
	}
	return CreateJobBatch201JSONResponse(body), nil
}

// RetryJobSubgraph handles POST /v1/control/jobs/{id}/retry-subgraph.
func (a *BatchJobTransport) RetryJobSubgraph(ctx context.Context, request RetryJobSubgraphRequestObject) (RetryJobSubgraphResponseObject, error) {
	opts := mutationOptions(ctx, request.Params.IdempotencyKey, request.Params.DryRun)
	if request.Params.ExpectedDispatchMode != nil {
		expected := domain.DispatchMode(string(*request.Params.ExpectedDispatchMode))
		opts.ExpectedDispatchMode = &expected
	}
	overrides := retryJobOverridesFromRequest(request.Body)
	resp, err := a.svc.RetryJobSubgraph(ctx, opts, request.Id, overrides)
	if err != nil {
		return nil, err
	}
	body, err := convertJSON[controlsvc.RetryJobSubgraphResponse, RetryJobSubgraphResponse](resp)
	if err != nil {
		return nil, err
	}
	return RetryJobSubgraph201JSONResponse(body), nil
}
