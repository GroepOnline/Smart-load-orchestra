package control

import (
	"context"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func boolPtr(v bool) *bool    { return &v }
func int64Ptr(v int64) *int64 { return &v }

func setMatrixTestJobState(t *testing.T, svc *Service, jobID string, state domain.JobState) domain.Job {
	t.Helper()
	ctx := context.Background()
	cur, _, err := svc.GetJob(ctx, jobID)
	if err != nil {
		t.Fatalf("GetJob(%s): %v", jobID, err)
	}
	cur.State = state
	ifMatch := domain.ETag(cur.Revision)
	updated, _, err := svc.PutJob(ctx, cur.ID, MutateOptions{Precondition: Precondition{IfMatch: &ifMatch}}, cur)
	if err != nil {
		t.Fatalf("PutJob(%s -> %s): %v", cur.ID, state, err)
	}
	return updated
}

func TestCreateJobBatchMatrixExpansionIncludeExcludeAndReplay(t *testing.T) {
	ctx := context.Background()
	h, poolID, sourceID, profileID := setupJobDepsHarness(t)

	mkJob := func() domain.Job {
		return makeDepJob(poolID, sourceID, profileID, "tenant-a", "", nil)
	}
	req := JobBatchRequest{
		Items: []JobBatchItem{
			{
				Key: "build",
				Job: mkJob(),
				Matrix: &JobBatchMatrix{
					Dimensions: map[string][]string{
						"os":   {"linux", "macos"},
						"arch": {"amd64", "arm64"},
					},
					Exclude: []map[string]string{
						{"os": "macos", "arch": "amd64"},
					},
					Include: []map[string]string{
						{"os": "linux", "arch": "arm64", "tier": "fast"},
						{"os": "windows", "arch": "amd64"},
					},
					FailFast:    boolPtr(true),
					MaxParallel: int64Ptr(2),
				},
			},
			{
				Key:       "publish",
				Job:       mkJob(),
				DependsOn: []JobBatchDependency{{BatchKey: "build"}},
			},
		},
	}

	res, err := h.svc.CreateJobBatch(ctx, MutateOptions{IdempotencyKey: "matrix-batch-1", TenantID: "tenant-a"}, req)
	if err != nil {
		t.Fatalf("CreateJobBatch(matrix): %v", err)
	}
	// 2x2=4 minus 1 exclude = 3, plus 1 merged include + 1 appended include = 4 cells + 1 publish = 5 items.
	if len(res.Items) != 5 {
		t.Fatalf("len(res.Items) = %d, want 5", len(res.Items))
	}
	publishItem := res.Items[4]
	if publishItem.Key != "publish" {
		t.Fatalf("last item key = %q, want publish", publishItem.Key)
	}
	if len(publishItem.Job.DependsOn) != 4 {
		t.Fatalf("publish depends_on count = %d, want 4", len(publishItem.Job.DependsOn))
	}
	groupID := res.Items[0].Job.MatrixGroupID
	if groupID == nil || *groupID == "" {
		t.Fatal("expected non-empty matrix_group_id on expanded matrix cells")
	}
	for i := range 4 {
		cell := res.Items[i].Job
		if cell.MatrixGroupID == nil || *cell.MatrixGroupID != *groupID {
			t.Fatalf("cell %d matrix_group_id = %v, want %q", i, cell.MatrixGroupID, *groupID)
		}
		if cell.FailFast == nil || !*cell.FailFast {
			t.Fatalf("cell %d fail_fast = %v, want true", i, cell.FailFast)
		}
		if cell.MaxParallel == nil || *cell.MaxParallel != 2 {
			t.Fatalf("cell %d max_parallel = %v, want 2", i, cell.MaxParallel)
		}
	}

	// Idempotent replay produces identical IDs, keys, and matrix_group_id.
	replay, err := h.svc.CreateJobBatch(ctx, MutateOptions{IdempotencyKey: "matrix-batch-1", TenantID: "tenant-a"}, req)
	if err != nil {
		t.Fatalf("CreateJobBatch replay: %v", err)
	}
	if len(replay.Items) != len(res.Items) {
		t.Fatalf("replay count = %d, want %d", len(replay.Items), len(res.Items))
	}
	for i := range res.Items {
		if replay.Items[i].Key != res.Items[i].Key || replay.Items[i].Job.ID != res.Items[i].Job.ID {
			t.Fatalf("replay[%d] = (%s, %s), want (%s, %s)", i, replay.Items[i].Key, replay.Items[i].Job.ID, res.Items[i].Key, res.Items[i].Job.ID)
		}
	}
}

func TestCreateJobBatchMatrixLimitsFailClosed(t *testing.T) {
	ctx := context.Background()
	h, poolID, sourceID, profileID := setupJobDepsHarness(t)

	mkJob := func() domain.Job {
		return makeDepJob(poolID, sourceID, profileID, "tenant-a", "", nil)
	}

	// Exceeding MaxJobBatchSize (64) fails closed with 422.
	tooLarge := JobBatchRequest{
		Items: []JobBatchItem{{
			Key: "big",
			Job: mkJob(),
			Matrix: &JobBatchMatrix{
				Dimensions: map[string][]string{
					"a": {"1", "2", "3", "4", "5", "6", "7", "8", "9"},
					"b": {"1", "2", "3", "4", "5", "6", "7", "8"},
				},
			},
		}},
	}
	if _, err := h.svc.CreateJobBatch(ctx, MutateOptions{IdempotencyKey: "matrix-big", TenantID: "tenant-a"}, tooLarge); controlErrorCode(err) != ErrCodeUnprocessable {
		t.Fatalf("oversized matrix err = %v, want 422", err)
	}

	// Exceeding MaxJobDependencies (32) fan-in fails closed with 422.
	fanIn := JobBatchRequest{
		Items: []JobBatchItem{
			{
				Key: "wide",
				Job: mkJob(),
				Matrix: &JobBatchMatrix{
					Dimensions: map[string][]string{
						"a": {"1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11"},
						"b": {"1", "2", "3"},
					},
				},
			},
			{
				Key:       "join",
				Job:       mkJob(),
				DependsOn: []JobBatchDependency{{BatchKey: "wide"}},
			},
		},
	}
	if _, err := h.svc.CreateJobBatch(ctx, MutateOptions{IdempotencyKey: "matrix-fanin", TenantID: "tenant-a"}, fanIn); controlErrorCode(err) != ErrCodeUnprocessable {
		t.Fatalf("fan-in > 32 err = %v, want 422", err)
	}
}

func TestMatrixMaxParallelCapAndPromotion(t *testing.T) {
	ctx := context.Background()
	h, poolID, sourceID, profileID := setupJobDepsHarness(t)

	mkJob := func() domain.Job {
		return makeDepJob(poolID, sourceID, profileID, "tenant-a", "", nil)
	}
	req := JobBatchRequest{
		Items: []JobBatchItem{
			{
				Key: "test",
				Job: mkJob(),
				Matrix: &JobBatchMatrix{
					Dimensions: map[string][]string{
						"shard": {"1", "2", "3"},
					},
					FailFast:    boolPtr(false),
					MaxParallel: int64Ptr(2),
				},
			},
			{
				Key:       "summary",
				Job:       mkJob(),
				DependsOn: []JobBatchDependency{{BatchKey: "test"}},
			},
		},
	}

	res, err := h.svc.CreateJobBatch(ctx, MutateOptions{IdempotencyKey: "matrix-mp-1", TenantID: "tenant-a"}, req)
	if err != nil {
		t.Fatalf("CreateJobBatch: %v", err)
	}

	// Only 2 cells should be dispatched initially; cell 2 and summary remain queued without dispatch traces.
	requireDispatchTraceExists(t, h, res.Items[0].Job.ID)
	requireDispatchTraceExists(t, h, res.Items[1].Job.ID)
	requireDispatchTraceMissing(t, h, res.Items[2].Job.ID)
	requireDispatchTraceMissing(t, h, res.Items[3].Job.ID)

	// Complete cell 0 -> reconcile promotes cell 2 while summary still waits.
	setMatrixTestJobState(t, h.svc, res.Items[0].Job.ID, domain.JobSucceeded)
	if _, err := h.svc.ReconcileJobDependencies(ctx, 16); err != nil {
		t.Fatalf("ReconcileJobDependencies(1): %v", err)
	}
	requireDispatchTraceExists(t, h, res.Items[2].Job.ID)
	requireDispatchTraceMissing(t, h, res.Items[3].Job.ID)

	// Complete cell 1 -> summary still waits for cell 2.
	setMatrixTestJobState(t, h.svc, res.Items[1].Job.ID, domain.JobSucceeded)
	if _, err := h.svc.ReconcileJobDependencies(ctx, 16); err != nil {
		t.Fatalf("ReconcileJobDependencies(2): %v", err)
	}
	requireDispatchTraceMissing(t, h, res.Items[3].Job.ID)

	// Complete cell 2 -> summary job dispatches after all 3 matrix cells succeed.
	setMatrixTestJobState(t, h.svc, res.Items[2].Job.ID, domain.JobSucceeded)
	if _, err := h.svc.ReconcileJobDependencies(ctx, 16); err != nil {
		t.Fatalf("ReconcileJobDependencies(3): %v", err)
	}
	requireDispatchTraceExists(t, h, res.Items[3].Job.ID)
}

func TestMatrixFailFastCancelsSiblingsAndDownstream(t *testing.T) {
	ctx := context.Background()
	h, poolID, sourceID, profileID := setupJobDepsHarness(t)

	mkJob := func() domain.Job {
		return makeDepJob(poolID, sourceID, profileID, "tenant-a", "", nil)
	}
	req := JobBatchRequest{
		Items: []JobBatchItem{
			{
				Key: "ci",
				Job: mkJob(),
				Matrix: &JobBatchMatrix{
					Dimensions: map[string][]string{
						"os": {"linux", "macos", "windows"},
					},
					FailFast:    boolPtr(true),
					MaxParallel: int64Ptr(2),
				},
			},
			{
				Key:       "release",
				Job:       mkJob(),
				DependsOn: []JobBatchDependency{{BatchKey: "ci"}},
			},
		},
	}

	res, err := h.svc.CreateJobBatch(ctx, MutateOptions{IdempotencyKey: "matrix-ff-1", TenantID: "tenant-a"}, req)
	if err != nil {
		t.Fatalf("CreateJobBatch: %v", err)
	}

	// Cell 0 fails -> fail_fast cancels dispatching cell 1, queued cell 2, and downstream release.
	setMatrixTestJobState(t, h.svc, res.Items[0].Job.ID, domain.JobFailed)
	if _, err := h.svc.ReconcileJobDependencies(ctx, 16); err != nil {
		t.Fatalf("ReconcileJobDependencies: %v", err)
	}

	for _, idx := range []int{1, 2, 3} {
		j, _, err := h.svc.GetJob(ctx, res.Items[idx].Job.ID)
		if err != nil {
			t.Fatalf("GetJob(%d): %v", idx, err)
		}
		if j.State != domain.JobCancelled {
			t.Fatalf("item %d (%s) state = %s, want cancelled", idx, res.Items[idx].Key, j.State)
		}
	}

	// Verify deterministic matrix_fail_fast_cancelled events were emitted.
	failFastEvents := 0
	for _, ev := range h.store.outbox {
		if ev.Type == "job.matrix_fail_fast_cancelled" {
			failFastEvents++
		}
	}
	if failFastEvents != 2 {
		t.Fatalf("job.matrix_fail_fast_cancelled events = %d, want 2", failFastEvents)
	}
}
