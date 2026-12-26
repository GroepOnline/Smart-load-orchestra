package control

import (
	"context"
	"errors"
	"testing"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type bulkJobStubService struct {
	lastOpts controlsvc.MutateOptions
	lastReq  controlsvc.BulkJobRequest
	report   controlsvc.BulkJobReport
	err      error
}

func (s *bulkJobStubService) BulkCancelJobs(_ context.Context, opts controlsvc.MutateOptions, req controlsvc.BulkJobRequest) (controlsvc.BulkJobReport, error) {
	s.lastOpts = opts
	s.lastReq = req
	if s.err != nil {
		return controlsvc.BulkJobReport{}, s.err
	}
	return s.report, nil
}

func (s *bulkJobStubService) BulkRetryJobs(_ context.Context, opts controlsvc.MutateOptions, req controlsvc.BulkJobRequest) (controlsvc.BulkJobReport, error) {
	s.lastOpts = opts
	s.lastReq = req
	if s.err != nil {
		return controlsvc.BulkJobReport{}, s.err
	}
	return s.report, nil
}

func TestBulkJobTransportCancelAndRetry(t *testing.T) {
	stub := &bulkJobStubService{
		report: controlsvc.BulkJobReport{
			Action:          controlsvc.BulkJobActionCancel,
			DryRun:          true,
			Reason:          "pool outage",
			Requested:       1,
			Matched:         1,
			Succeeded:       1,
			AlreadyInactive: 0,
			Skipped:         0,
			Failed:          0,
			Truncated:       true,
			NextCursor:      "job_01ARZ3NDEKTSV4RRFFQ69G5FAV",
			Results: []controlsvc.BulkJobResult{{
				JobID:  "job_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				Status: controlsvc.BulkJobResultSucceeded,
				State:  domain.JobCancelled,
			}},
		},
	}
	transport := NewBulkJobTransport(stub)
	ctx := context.Background()

	// Nil body rejected for both endpoints.
	if _, err := transport.BulkCancelJobs(ctx, BulkCancelJobsRequestObject{}); err == nil {
		t.Fatal("BulkCancelJobs(nil body) succeeded; want error")
	}
	if _, err := transport.BulkRetryJobs(ctx, BulkRetryJobsRequestObject{}); err == nil {
		t.Fatal("BulkRetryJobs(nil body) succeeded; want error")
	}

	dryRun := true
	state := BulkJobFilterStateRunning
	poolID := "pool_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	tenantID := "tenant-a"
	repoID := int64(42)
	limit := 10
	cursor := "job_01ARZ3NDEKTSV4RRFFQ69G5FA0"
	reason := "pool outage"

	cancelRes, err := transport.BulkCancelJobs(ctx, BulkCancelJobsRequestObject{
		Params: BulkCancelJobsParams{
			IdempotencyKey: "cancel-bulk-key",
			DryRun:         &dryRun,
		},
		Body: &BulkCancelJobsJSONRequestBody{
			Filter: &BulkJobFilter{
				State:        &state,
				PoolId:       &poolID,
				TenantId:     &tenantID,
				RepositoryId: &repoID,
			},
			Cursor: &cursor,
			Limit:  &limit,
			Reason: &reason,
		},
	})
	if err != nil {
		t.Fatalf("BulkCancelJobs: %v", err)
	}
	gotCancel := requireResponse[BulkCancelJobs200JSONResponse](t, cancelRes)
	if gotCancel.Action != BulkJobActionCancel || !gotCancel.DryRun || !gotCancel.Truncated || gotCancel.Succeeded != 1 {
		t.Fatalf("unexpected cancel response: %+v", gotCancel)
	}
	if stub.lastOpts.IdempotencyKey != "cancel-bulk-key" || !stub.lastOpts.DryRun {
		t.Fatalf("unexpected cancel opts: %+v", stub.lastOpts)
	}
	if stub.lastReq.Filter == nil || stub.lastReq.Filter.State == nil || *stub.lastReq.Filter.State != domain.JobRunning || stub.lastReq.Limit != 10 || stub.lastReq.Cursor != cursor || stub.lastReq.Reason != reason {
		t.Fatalf("unexpected cancel req: %+v", stub.lastReq)
	}

	// Retry with explicit job_ids and expected_dispatch_mode.
	stub.report = controlsvc.BulkJobReport{
		Action:    controlsvc.BulkJobActionRetry,
		Requested: 1,
		Matched:   1,
		Succeeded: 1,
		Results: []controlsvc.BulkJobResult{{
			JobID:    "job_01ARZ3NDEKTSV4RRFFQ69G5FAV",
			Status:   controlsvc.BulkJobResultSucceeded,
			State:    domain.JobQueued,
			NewJobID: "job_01ARZ3NDEKTSV4RRFFQ69G5FB0",
		}},
	}
	mode := BulkRetryJobsExpectedDispatchModeLive
	ids := []string{"job_01ARZ3NDEKTSV4RRFFQ69G5FAV"}
	retryRes, err := transport.BulkRetryJobs(ctx, BulkRetryJobsRequestObject{
		Params: BulkRetryJobsParams{
			IdempotencyKey:       "retry-bulk-key",
			ExpectedDispatchMode: &mode,
		},
		Body: &BulkRetryJobsJSONRequestBody{
			JobIds: &ids,
		},
	})
	if err != nil {
		t.Fatalf("BulkRetryJobs: %v", err)
	}
	gotRetry := requireResponse[BulkRetryJobs200JSONResponse](t, retryRes)
	if gotRetry.Action != BulkJobActionRetry || gotRetry.Succeeded != 1 || len(gotRetry.Results) != 1 || gotRetry.Results[0].NewJobId == nil || *gotRetry.Results[0].NewJobId != "job_01ARZ3NDEKTSV4RRFFQ69G5FB0" {
		t.Fatalf("unexpected retry response: %+v", gotRetry)
	}
	if stub.lastOpts.ExpectedDispatchMode == nil || *stub.lastOpts.ExpectedDispatchMode != domain.DispatchLive {
		t.Fatalf("unexpected retry opts: %+v", stub.lastOpts)
	}
	if len(stub.lastReq.JobIDs) != 1 || stub.lastReq.JobIDs[0] != ids[0] {
		t.Fatalf("unexpected retry req: %+v", stub.lastReq)
	}

	// Error propagation.
	stub.err = errors.New("boom")
	if _, err := transport.BulkCancelJobs(ctx, BulkCancelJobsRequestObject{Body: &BulkCancelJobsJSONRequestBody{JobIds: &ids}}); err == nil {
		t.Fatal("expected BulkCancelJobs error propagation")
	}
	if _, err := transport.BulkRetryJobs(ctx, BulkRetryJobsRequestObject{Body: &BulkRetryJobsJSONRequestBody{JobIds: &ids}}); err == nil {
		t.Fatal("expected BulkRetryJobs error propagation")
	}
}
