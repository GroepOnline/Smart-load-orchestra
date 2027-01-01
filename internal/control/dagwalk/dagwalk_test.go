package dagwalk

import (
	"context"
	"errors"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func TestHelpers(t *testing.T) {
	reqs := BuildRequests([]string{"u1", "u2"}, 16, redisstore.JobDependencyIndexLineage, redisstore.JobDependencyIndexDownstream)
	if len(reqs) != 4 || reqs[0].UpstreamJobID != "u1" || reqs[0].Kind != redisstore.JobDependencyIndexLineage || reqs[3].UpstreamJobID != "u2" || reqs[3].Kind != redisstore.JobDependencyIndexDownstream {
		t.Fatalf("BuildRequests = %+v", reqs)
	}
	keys := SortedMapKeys(map[string]int{"b": 1, "a": 2, "c": 3})
	if len(keys) != 3 || keys[0] != "a" || keys[1] != "b" || keys[2] != "c" {
		t.Fatalf("SortedMapKeys = %v", keys)
	}
	job := domain.Job{DependsOn: []domain.JobDependency{{JobID: "u2"}}}
	if !JobDependsOnAny(job, []string{"u1", "u2"}) || JobDependsOnAny(job, []string{"u3"}) {
		t.Fatalf("unexpected JobDependsOnAny result")
	}
}

func TestScanFrontierContinuationCapAndErrors(t *testing.T) {
	ctx := context.Background()
	initial := []redisstore.JobDependencyScanRequest{
		{Kind: redisstore.JobDependencyIndexLineage, UpstreamJobID: "job_1", Limit: 2},
		{Kind: redisstore.JobDependencyIndexLineage, UpstreamJobID: "job_2", Limit: 2},
	}

	// Continuation across 2 rounds completes cleanly.
	pagesUsed := 0
	calls := 0
	hitCap, err := ScanFrontier(ctx, initial, 10, &pagesUsed,
		func(_ context.Context, reqs []redisstore.JobDependencyScanRequest) ([]redisstore.JobDependencyScanPage, error) {
			calls++
			if calls == 1 {
				return []redisstore.JobDependencyScanPage{
					{Members: []string{"c1"}, NextCursor: "c1"},
					{Members: []string{"c2"}},
				}, nil
			}
			return []redisstore.JobDependencyScanPage{{Members: []string{"c3"}}}, nil
		},
		func(reqs []redisstore.JobDependencyScanRequest, pages []redisstore.JobDependencyScanPage) ([]redisstore.JobDependencyScanRequest, bool, error) {
			var next []redisstore.JobDependencyScanRequest
			for i, p := range pages {
				if p.NextCursor != "" {
					req := reqs[i]
					req.Cursor = p.NextCursor
					next = append(next, req)
				}
			}
			return next, false, nil
		},
	)
	if err != nil || hitCap || calls != 2 || pagesUsed != 3 {
		t.Fatalf("continuation = (hitCap=%t, err=%v, calls=%d, pages=%d), want (false, nil, 2, 3)", hitCap, err, calls, pagesUsed)
	}

	// Page cap reached mid-frontier reports hitCap=true.
	pagesUsed = 0
	hitCap, err = ScanFrontier(ctx, initial, 1, &pagesUsed,
		func(_ context.Context, _ []redisstore.JobDependencyScanRequest) ([]redisstore.JobDependencyScanPage, error) {
			return []redisstore.JobDependencyScanPage{{Members: []string{"c1"}}}, nil
		},
		func(_ []redisstore.JobDependencyScanRequest, _ []redisstore.JobDependencyScanPage) ([]redisstore.JobDependencyScanRequest, bool, error) {
			return nil, false, nil
		},
	)
	if err != nil || !hitCap || pagesUsed != 1 {
		t.Fatalf("page cap = (hitCap=%t, err=%v, pages=%d), want (true, nil, 1)", hitCap, err, pagesUsed)
	}

	// Already at page cap stops before issuing batch.
	hitCap, err = ScanFrontier(ctx, initial, 1, &pagesUsed,
		func(_ context.Context, _ []redisstore.JobDependencyScanRequest) ([]redisstore.JobDependencyScanPage, error) {
			t.Fatal("should not issue batch when already at page cap")
			return nil, nil
		},
		nil,
	)
	if err != nil || !hitCap {
		t.Fatalf("pre-capped = (hitCap=%t, err=%v), want (true, nil)", hitCap, err)
	}

	// Early stop from consume returns hitCap=false, err=nil.
	pagesUsed = 0
	hitCap, err = ScanFrontier(ctx, initial, 10, &pagesUsed,
		func(_ context.Context, _ []redisstore.JobDependencyScanRequest) ([]redisstore.JobDependencyScanPage, error) {
			return []redisstore.JobDependencyScanPage{{}, {}}, nil
		},
		func(_ []redisstore.JobDependencyScanRequest, _ []redisstore.JobDependencyScanPage) ([]redisstore.JobDependencyScanRequest, bool, error) {
			return nil, true, nil
		},
	)
	if err != nil || hitCap {
		t.Fatalf("early stop = (hitCap=%t, err=%v), want (false, nil)", hitCap, err)
	}

	// Mismatched page count, list error, and consume error propagate.
	pagesUsed = 0
	if _, err := ScanFrontier(ctx, initial, 10, &pagesUsed,
		func(_ context.Context, _ []redisstore.JobDependencyScanRequest) ([]redisstore.JobDependencyScanPage, error) {
			return []redisstore.JobDependencyScanPage{{}}, nil
		},
		nil,
	); err == nil {
		t.Fatal("expected mismatched page count error")
	}
	pagesUsed = 0
	errListFailed := errors.New("list failed")
	if _, err := ScanFrontier(ctx, initial, 10, &pagesUsed,
		func(_ context.Context, _ []redisstore.JobDependencyScanRequest) ([]redisstore.JobDependencyScanPage, error) {
			return nil, errListFailed
		},
		nil,
	); !errors.Is(err, errListFailed) {
		t.Fatalf("list err = %v, want %v", err, errListFailed)
	}
	pagesUsed = 0
	errConsumeFailed := errors.New("consume failed")
	if _, err := ScanFrontier(ctx, initial, 10, &pagesUsed,
		func(_ context.Context, _ []redisstore.JobDependencyScanRequest) ([]redisstore.JobDependencyScanPage, error) {
			return []redisstore.JobDependencyScanPage{{}, {}}, nil
		},
		func(_ []redisstore.JobDependencyScanRequest, _ []redisstore.JobDependencyScanPage) ([]redisstore.JobDependencyScanRequest, bool, error) {
			return nil, false, errConsumeFailed
		},
	); !errors.Is(err, errConsumeFailed) {
		t.Fatalf("consume err = %v, want %v", err, errConsumeFailed)
	}
}
