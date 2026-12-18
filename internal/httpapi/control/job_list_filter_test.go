package control

import (
	"context"
	"testing"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type filterJobStub struct {
	stubJobService
	listFn func(ctx context.Context, filter controlsvc.JobListFilter, cursor string, limit int) (controlsvc.ListPage[domain.Job], error)
}

func (s *filterJobStub) ListJobs(ctx context.Context, filter controlsvc.JobListFilter, cursor string, limit int) (controlsvc.ListPage[domain.Job], error) {
	if s.listFn != nil {
		return s.listFn(ctx, filter, cursor, limit)
	}
	return s.stubJobService.ListJobs(ctx, filter, cursor, limit)
}

func TestListJobFilterAndLimit(t *testing.T) {
	stateQueued := ListJobParamsState("queued")
	tenant := "t-alpha"
	repoID := int64(4242)
	pool := "pl_01J00000000000000000000001"
	limit := 25

	filter, gotLimit, err := listJobFilterAndLimit(ListJobParams{
		State:        &stateQueued,
		TenantId:     &tenant,
		RepositoryId: &repoID,
		PoolId:       &pool,
		Limit:        &limit,
	}, 50)
	if err != nil {
		t.Fatalf("listJobFilterAndLimit valid: %v", err)
	}
	if gotLimit != 25 {
		t.Fatalf("limit = %d, want 25", gotLimit)
	}
	if filter.State == nil || *filter.State != domain.JobQueued {
		t.Fatalf("filter.State = %v, want queued", filter.State)
	}
	if filter.TenantID == nil || *filter.TenantID != tenant {
		t.Fatalf("filter.TenantID = %v, want %q", filter.TenantID, tenant)
	}
	if filter.RepositoryID == nil || *filter.RepositoryID != 4242 {
		t.Fatalf("filter.RepositoryID = %v, want 4242", filter.RepositoryID)
	}
	if filter.PoolID == nil || *filter.PoolID != pool {
		t.Fatalf("filter.PoolID = %v, want %q", filter.PoolID, pool)
	}

	emptyFilter, defaultLim, err := listJobFilterAndLimit(ListJobParams{}, 50)
	if err != nil || !emptyFilter.IsEmpty() || defaultLim != 50 {
		t.Fatalf("empty params => filter=%+v limit=%d err=%v, want empty and 50", emptyFilter, defaultLim, err)
	}

	badLimit := 0
	if _, _, err := listJobFilterAndLimit(ListJobParams{Limit: &badLimit}, 50); err == nil {
		t.Fatal("limit=0 unexpectedly accepted")
	}
}

func TestJobTransportListJobForwardsFiltersAndMapsValidationErrors(t *testing.T) {
	var capturedFilter controlsvc.JobListFilter
	var capturedCursor string
	var capturedLimit int

	stub := &filterJobStub{
		listFn: func(_ context.Context, filter controlsvc.JobListFilter, cursor string, limit int) (controlsvc.ListPage[domain.Job], error) {
			capturedFilter = filter
			capturedCursor = cursor
			capturedLimit = limit
			if err := filter.Validate(); err != nil {
				return controlsvc.ListPage[domain.Job]{}, err
			}
			return controlsvc.ListPage[domain.Job]{Items: []domain.Job{}}, nil
		},
	}
	adapter := NewJobTransport(stub, 50)
	ctx := context.Background()

	stateRunning := ListJobParamsState("running")
	tenant := "t-1"
	repoID := int64(1001)
	pool := "pl_01J00000000000000000000001"
	cursor := "job_01"
	limit := 15
	res, err := adapter.ListJob(ctx, ListJobRequestObject{
		Params: ListJobParams{
			State:        &stateRunning,
			TenantId:     &tenant,
			RepositoryId: &repoID,
			PoolId:       &pool,
			Cursor:       &cursor,
			Limit:        &limit,
		},
	})
	if err != nil {
		t.Fatalf("ListJob valid: %v", err)
	}
	if _, ok := res.(ListJob200JSONResponse); !ok {
		t.Fatalf("ListJob valid response = %T, want 200", res)
	}
	if capturedCursor != cursor || capturedLimit != limit || capturedFilter.State == nil || *capturedFilter.State != domain.JobRunning {
		t.Fatalf("captured filter=%+v cursor=%q limit=%d", capturedFilter, capturedCursor, capturedLimit)
	}

	assertBadRequest := func(label string, params ListJobParams) {
		t.Helper()
		res, err := adapter.ListJob(ctx, ListJobRequestObject{Params: params})
		if err == nil {
			t.Fatalf("ListJob %s unexpectedly succeeded: %T", label, res)
		}
		ce, ok := controlsvc.AsControlError(err)
		if !ok || ce.StatusHint != 400 {
			t.Fatalf("ListJob %s err=%v, want 400 control error", label, err)
		}
	}

	badState := ListJobParamsState("bogus")
	assertBadRequest("bad state", ListJobParams{State: &badState})

	zeroRepo := int64(0)
	assertBadRequest("zero repo", ListJobParams{RepositoryId: &zeroRepo})

	emptyStr := "   "
	assertBadRequest("empty tenant", ListJobParams{TenantId: &emptyStr})
	assertBadRequest("empty pool", ListJobParams{PoolId: &emptyStr})

	badLimit := 0
	assertBadRequest("bad limit", ListJobParams{Limit: &badLimit})
}
