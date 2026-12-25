package control

import (
	"context"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type bulkJobService interface {
	BulkCancelJobs(ctx context.Context, opts controlsvc.MutateOptions, req controlsvc.BulkJobRequest) (controlsvc.BulkJobCancelReport, error)
	BulkRetryJobs(ctx context.Context, opts controlsvc.MutateOptions, req controlsvc.BulkJobRequest) (controlsvc.BulkJobRetryReport, error)
}

var _ bulkJobService = (*controlsvc.Service)(nil)

// BulkJobTransport adapts bulk job cancel and retry endpoints to the StrictServer boundary.
type BulkJobTransport struct {
	svc bulkJobService
}

// NewBulkJobTransport constructs a BulkJobTransport backed by svc.
func NewBulkJobTransport(svc bulkJobService) *BulkJobTransport {
	return &BulkJobTransport{svc: svc}
}

func controlBulkJobFilter(src *BulkJobFilter) *controlsvc.JobListFilter {
	if src == nil {
		return nil
	}
	filter := controlsvc.JobListFilter{}
	if src.State != nil {
		state := domain.JobState(string(*src.State))
		filter.State = &state
	}
	if src.TenantId != nil {
		tenantID := *src.TenantId
		filter.TenantID = &tenantID
	}
	if src.RepositoryId != nil {
		repoID := *src.RepositoryId
		filter.RepositoryID = &repoID
	}
	if src.PoolId != nil {
		poolID := *src.PoolId
		filter.PoolID = &poolID
	}
	return &filter
}

func controlBulkJobRequest(body *BulkJobMutationRequest) (controlsvc.BulkJobRequest, error) {
	if body == nil {
		return controlsvc.BulkJobRequest{}, transportBadRequest("bulk job mutation body is required")
	}
	var req controlsvc.BulkJobRequest
	if body.JobIds != nil {
		ids := make([]string, len(*body.JobIds))
		copy(ids, *body.JobIds)
		req.JobIDs = ids
	}
	req.Filter = controlBulkJobFilter(body.Filter)
	if body.Cursor != nil {
		req.Cursor = *body.Cursor
	}
	if body.Limit != nil {
		if *body.Limit < 1 {
			return controlsvc.BulkJobRequest{}, transportBadRequest("limit must be a positive integer")
		}
		req.Limit = *body.Limit
	}
	if body.Reason != nil {
		req.Reason = *body.Reason
	}
	return req, nil
}

// BulkCancelJobs handles POST /v1/control/jobs/bulk/cancel.
func (a *BulkJobTransport) BulkCancelJobs(ctx context.Context, request BulkCancelJobsRequestObject) (BulkCancelJobsResponseObject, error) {
	req, err := controlBulkJobRequest(request.Body)
	if err != nil {
		return nil, err
	}
	report, err := a.svc.BulkCancelJobs(ctx, mutationOptions(ctx, request.Params.IdempotencyKey, request.Params.DryRun), req)
	if err != nil {
		return nil, err
	}
	body, err := convertJSON[controlsvc.BulkJobCancelReport, BulkJobCancelReport](report)
	if err != nil {
		return nil, err
	}
	return BulkCancelJobs200JSONResponse(body), nil
}

// BulkRetryJobs handles POST /v1/control/jobs/bulk/retry.
func (a *BulkJobTransport) BulkRetryJobs(ctx context.Context, request BulkRetryJobsRequestObject) (BulkRetryJobsResponseObject, error) {
	req, err := controlBulkJobRequest(request.Body)
	if err != nil {
		return nil, err
	}
	opts := mutationOptions(ctx, request.Params.IdempotencyKey, request.Params.DryRun)
	if request.Params.ExpectedDispatchMode != nil {
		expected := domain.DispatchMode(string(*request.Params.ExpectedDispatchMode))
		opts.ExpectedDispatchMode = &expected
	}
	report, err := a.svc.BulkRetryJobs(ctx, opts, req)
	if err != nil {
		return nil, err
	}
	body, err := convertJSON[controlsvc.BulkJobRetryReport, BulkJobRetryReport](report)
	if err != nil {
		return nil, err
	}
	return BulkRetryJobs200JSONResponse(body), nil
}
