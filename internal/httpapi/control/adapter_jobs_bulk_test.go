package control

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type bulkJobStubService struct {
	lastOpts     controlsvc.MutateOptions
	lastReq      controlsvc.BulkJobRequest
	cancelReport controlsvc.BulkJobCancelReport
	retryReport  controlsvc.BulkJobRetryReport
	err          error
}

func (s *bulkJobStubService) BulkCancelJobs(_ context.Context, opts controlsvc.MutateOptions, req controlsvc.BulkJobRequest) (controlsvc.BulkJobCancelReport, error) {
	s.lastOpts = opts
	s.lastReq = req
	return s.cancelReport, s.err
}

func (s *bulkJobStubService) BulkRetryJobs(_ context.Context, opts controlsvc.MutateOptions, req controlsvc.BulkJobRequest) (controlsvc.BulkJobRetryReport, error) {
	s.lastOpts = opts
	s.lastReq = req
	return s.retryReport, s.err
}

func TestBulkJobTransportCancelAndRetry(t *testing.T) {
	stub := &bulkJobStubService{
		cancelReport: controlsvc.BulkJobCancelReport{
			DryRun:          true,
			Reason:          "incident-1",
			Requested:       2,
			Matched:         2,
			Succeeded:       1,
			AlreadyInactive: 1,
			Truncated:       true,
			NextCursor:      "job_01ARZ3NDEKTSV4RRFFQ69G5FAV",
			Results: []controlsvc.BulkJobResult{
				{JobID: "job_01ARZ3NDEKTSV4RRFFQ69G5FAU", Status: controlsvc.BulkJobStatusSucceeded, State: "cancelled"},
				{JobID: "job_01ARZ3NDEKTSV4RRFFQ69G5FAV", Status: controlsvc.BulkJobStatusAlreadyInactive, State: "cancelled"},
			},
		},
		retryReport: controlsvc.BulkJobRetryReport{
			DryRun:    false,
			Requested: 1,
			Matched:   1,
			Succeeded: 1,
			Results: []controlsvc.BulkJobResult{
				{JobID: "job_01ARZ3NDEKTSV4RRFFQ69G5FAU", Status: controlsvc.BulkJobStatusSucceeded, State: "queued", RetryJobID: "job_01ARZ3NDEKTSV4RRFFQ69G5FAW"},
			},
		},
	}

	transport := &Transport{BulkJobTransport: NewBulkJobTransport(stub)}
	handler := NewStrictHTTPHandler(transport)

	t.Run("bulk cancel with filter and dry_run", func(t *testing.T) {
		body := `{"filter":{"pool_id":"pool-eu-1","state":"running","tenant_id":"t-1","repository_id":99},"limit":10,"cursor":"job_01","reason":"incident-1"}`
		req := httptest.NewRequest(http.MethodPost, "/v1/control/jobs/bulk/cancel?dry_run=true", bytes.NewBufferString(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", "idem-cancel-1")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d body = %s; want 200", rec.Code, rec.Body.String())
		}
		if !stub.lastOpts.DryRun || stub.lastOpts.IdempotencyKey != "idem-cancel-1" {
			t.Fatalf("opts = %+v", stub.lastOpts)
		}
		if stub.lastReq.Filter == nil || *stub.lastReq.Filter.PoolID != "pool-eu-1" || *stub.lastReq.Filter.State != domain.JobRunning ||
			*stub.lastReq.Filter.TenantID != "t-1" || *stub.lastReq.Filter.RepositoryID != 99 ||
			stub.lastReq.Limit != 10 || stub.lastReq.Cursor != "job_01" || stub.lastReq.Reason != "incident-1" {
			t.Fatalf("req = %+v", stub.lastReq)
		}
		var got BulkJobCancelReport
		if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if !got.DryRun || !got.Truncated || got.Succeeded != 1 || got.AlreadyInactive != 1 || len(got.Results) != 2 {
			t.Fatalf("got report = %+v", got)
		}
	})

	t.Run("bulk retry with job_ids and expected_dispatch_mode", func(t *testing.T) {
		body := `{"job_ids":["job_01ARZ3NDEKTSV4RRFFQ69G5FAU"]}`
		req := httptest.NewRequest(http.MethodPost, "/v1/control/jobs/bulk/retry?expected_dispatch_mode=live", bytes.NewBufferString(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", "idem-retry-1")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d body = %s; want 200", rec.Code, rec.Body.String())
		}
		if stub.lastOpts.DryRun || stub.lastOpts.ExpectedDispatchMode == nil || *stub.lastOpts.ExpectedDispatchMode != domain.DispatchLive {
			t.Fatalf("opts = %+v; want expected_dispatch_mode=live", stub.lastOpts)
		}
		if len(stub.lastReq.JobIDs) != 1 || stub.lastReq.JobIDs[0] != "job_01ARZ3NDEKTSV4RRFFQ69G5FAU" {
			t.Fatalf("req = %+v", stub.lastReq)
		}
		var got BulkJobRetryReport
		if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if got.Succeeded != 1 || len(got.Results) != 1 || got.Results[0].RetryJobId == nil || *got.Results[0].RetryJobId != "job_01ARZ3NDEKTSV4RRFFQ69G5FAW" {
			t.Fatalf("got report = %+v", got)
		}
	})

	t.Run("missing Idempotency-Key rejected with 400", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/v1/control/jobs/bulk/cancel", bytes.NewBufferString(`{"job_ids":["job_01"]}`))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d; want 400", rec.Code)
		}
	})

	t.Run("non-positive limit rejected with 400", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/v1/control/jobs/bulk/cancel", bytes.NewBufferString(`{"job_ids":["job_01"],"limit":0}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", "idem-bad-limit")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d body=%s; want 400", rec.Code, rec.Body.String())
		}
	})

	t.Run("nil body rejected directly", func(t *testing.T) {
		if _, err := transport.BulkJobTransport.BulkCancelJobs(context.Background(), BulkCancelJobsRequestObject{}); err == nil {
			t.Fatal("BulkCancelJobs(nil body) succeeded; want error")
		}
		if _, err := transport.BulkJobTransport.BulkRetryJobs(context.Background(), BulkRetryJobsRequestObject{}); err == nil {
			t.Fatal("BulkRetryJobs(nil body) succeeded; want error")
		}
	})

	t.Run("service error mapped via RFC9457", func(t *testing.T) {
		stub.err = &controlsvc.ControlError{
			Code:       controlsvc.ErrCodeIdempotencyMismatch,
			StatusHint: http.StatusConflict,
			Title:      "Conflict",
			Detail:     "idempotency mismatch",
		}
		req := httptest.NewRequest(http.MethodPost, "/v1/control/jobs/bulk/retry", bytes.NewBufferString(`{"job_ids":["job_01"]}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", "idem-conflict")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusConflict {
			t.Fatalf("status = %d body=%s; want 409", rec.Code, rec.Body.String())
		}
	})
}
