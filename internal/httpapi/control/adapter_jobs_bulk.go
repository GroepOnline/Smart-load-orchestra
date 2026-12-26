package control

import (
	"context"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type bulkJobControlService interface {
	BulkCancelJobs(ctx context.Context, opts controlsvc.MutateOptions, req controlsvc.BulkJobRequest) (controlsvc.BulkJobReport, error)
	BulkRetryJobs(ctx context.Context, opts controlsvc.MutateOptions, req controlsvc.BulkJobRequest) (controlsvc.BulkJobReport, error)
}

var _ bulkJobControlService = (*controlsvc.Service)(nil)

// BulkJobTransport adapts synchronous bulk job cancel and retry endpoints to
// the Plane 1 StrictServer boundary.
type BulkJobTransport struct {
	svc bulkJobControlService
}

// NewBulkJobTransport constructs a BulkJobTransport backed by svc.
func NewBulkJobTransport(svc bulkJobControlService) *BulkJobTransport {
	return &BulkJobTransport{svc: svc}
}

// BulkCancelJobs handles POST /v1/control/jobs/bulk/cancel.
func (a *BulkJobTransport) BulkCancelJobs(ctx context.Context, request BulkCancelJobsRequestObject) (BulkCancelJobsResponseObject, error) {
	if request.Body == nil {
		return nil, transportBadRequest("bulk cancel jobs body is required")
	}
	req := domainBulkJobRequestFromGenerated(*request.Body)
	opts := mutationOptions(ctx, request.Params.IdempotencyKey, request.Params.DryRun)
	report, err := a.svc.BulkCancelJobs(ctx, opts, req)
	if err != nil {
		return nil, err
	}
	body, err := convertJSON[controlsvc.BulkJobReport, BulkJobActionReport](report)
	if err != nil {
		return nil, err
	}
	return BulkCancelJobs200JSONResponse(body), nil
}

// BulkRetryJobs handles POST /v1/control/jobs/bulk/retry.
func (a *BulkJobTransport) BulkRetryJobs(ctx context.Context, request BulkRetryJobsRequestObject) (BulkRetryJobsResponseObject, error) {
	if request.Body == nil {
		return nil, transportBadRequest("bulk retry jobs body is required")
	}
	req := domainBulkJobRequestFromGenerated(*request.Body)
	opts := mutationOptions(ctx, request.Params.IdempotencyKey, request.Params.DryRun)
	if request.Params.ExpectedDispatchMode != nil {
		expected := domain.DispatchMode(string(*request.Params.ExpectedDispatchMode))
		opts.ExpectedDispatchMode = &expected
	}
	report, err := a.svc.BulkRetryJobs(ctx, opts, req)
	if err != nil {
		return nil, err
	}
	body, err := convertJSON[controlsvc.BulkJobReport, BulkJobActionReport](report)
	if err != nil {
		return nil, err
	}
	return BulkRetryJobs200JSONResponse(body), nil
}

func domainBulkJobRequestFromGenerated(in BulkJobActionRequest) controlsvc.BulkJobRequest {
	var out controlsvc.BulkJobRequest
	if in.JobIds != nil {
		ids := make([]string, len(*in.JobIds))
		copy(ids, *in.JobIds)
		out.JobIDs = ids
	}
	if in.Filter != nil {
		filter := controlsvc.JobListFilter{
			TenantID:     in.Filter.TenantId,
			RepositoryID: in.Filter.RepositoryId,
			PoolID:       in.Filter.PoolId,
		}
		if in.Filter.State != nil {
			state := domain.JobState(string(*in.Filter.State))
			filter.State = &state
		}
		out.Filter = &filter
	}
	if in.Cursor != nil {
		out.Cursor = *in.Cursor
	}
	if in.Limit != nil {
		out.Limit = *in.Limit
	}
	if in.Reason != nil {
		out.Reason = *in.Reason
	}
	return out
}
