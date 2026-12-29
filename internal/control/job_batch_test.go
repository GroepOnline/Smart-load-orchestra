package control

import (
	"context"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestCreateJobBatchDAGAndIdempotency(t *testing.T) {
	ctx := context.Background()
	h, poolID, sourceID, profileID := setupJobDepsHarness(t)

	makeJob := func(tenant, idem string) domain.Job {
		return makeDepJob(poolID, sourceID, profileID, tenant, idem, nil)
	}

	// Submit child before parent to verify Kahn's topological sorting.
	req := JobBatchRequest{
		Items: []JobBatchItem{
			{
				Key: "test",
				Job: makeJob("tenant-a", "batch-test"),
				DependsOn: []JobBatchDependency{{
					BatchKey: "build",
					ArtifactInputs: []domain.ArtifactInput{{
						Path:     "dist/app.bin",
						Dest:     "in/app.bin",
						Required: true,
					}},
				}},
			},
			{
				Key: "build",
				Job: makeJob("tenant-a", "batch-build"),
			},
		},
	}

	res, err := h.svc.CreateJobBatch(ctx, MutateOptions{IdempotencyKey: "batch-dag-1", TenantID: "tenant-a"}, req)
	if err != nil {
		t.Fatalf("CreateJobBatch: %v", err)
	}
	if len(res.Items) != 2 {
		t.Fatalf("len(items)=%d, want 2", len(res.Items))
	}
	if res.Items[0].Key != "build" || res.Items[1].Key != "test" {
		t.Fatalf("unexpected topological order: %s, %s", res.Items[0].Key, res.Items[1].Key)
	}
	buildJob := res.Items[0].Job
	testJob := res.Items[1].Job
	if len(testJob.DependsOn) != 1 || testJob.DependsOn[0].JobID != buildJob.ID {
		t.Fatalf("test depends_on=%+v, want [%s]", testJob.DependsOn, buildJob.ID)
	}
	if len(testJob.DependsOn[0].ArtifactInputs) != 1 || testJob.DependsOn[0].ArtifactInputs[0].Path != "dist/app.bin" {
		t.Fatalf("artifact_inputs not preserved: %+v", testJob.DependsOn[0].ArtifactInputs)
	}

	// Idempotent replay must return identical job IDs.
	replay, err := h.svc.CreateJobBatch(ctx, MutateOptions{IdempotencyKey: "batch-dag-1", TenantID: "tenant-a"}, req)
	if err != nil {
		t.Fatalf("CreateJobBatch replay: %v", err)
	}
	if replay.Items[0].Job.ID != buildJob.ID || replay.Items[1].Job.ID != testJob.ID {
		t.Fatalf("replay IDs mismatch: got (%s,%s), want (%s,%s)", replay.Items[0].Job.ID, replay.Items[1].Job.ID, buildJob.ID, testJob.ID)
	}

	// Cycle in batch must be rejected with 422.
	cycleReq := JobBatchRequest{
		Items: []JobBatchItem{
			{Key: "a", Job: makeJob("tenant-a", "cyc-a"), DependsOn: []JobBatchDependency{{BatchKey: "b"}}},
			{Key: "b", Job: makeJob("tenant-a", "cyc-b"), DependsOn: []JobBatchDependency{{BatchKey: "a"}}},
		},
	}
	if _, err := h.svc.CreateJobBatch(ctx, MutateOptions{IdempotencyKey: "batch-cyc", TenantID: "tenant-a"}, cycleReq); controlErrorCode(err) != ErrCodeUnprocessable {
		t.Fatalf("expected 422 for cycle, got %v", err)
	}

	// Multi-tenant batch must be rejected with 422.
	multiTenantReq := JobBatchRequest{
		Items: []JobBatchItem{
			{Key: "a", Job: makeJob("tenant-a", "mt-a")},
			{Key: "b", Job: makeJob("tenant-b", "mt-b")},
		},
	}
	if _, err := h.svc.CreateJobBatch(ctx, MutateOptions{IdempotencyKey: "batch-mt"}, multiTenantReq); controlErrorCode(err) != ErrCodeUnprocessable {
		t.Fatalf("expected 422 for multi-tenant batch, got %v", err)
	}

	// PutJob must enforce immutability of ArtifactInputs on DependsOn.
	mutated := testJob
	mutated.DependsOn = []domain.JobDependency{{
		JobID:          buildJob.ID,
		ArtifactInputs: []domain.ArtifactInput{{Path: "dist/other.bin", Required: true}},
	}}
	ifMatch := domain.ETag(testJob.Revision)
	if _, _, err := h.svc.PutJob(ctx, testJob.ID, MutateOptions{Precondition: Precondition{IfMatch: &ifMatch}}, mutated); controlErrorCode(err) != ErrCodeUnprocessable {
		t.Fatalf("expected 422 for mutating depends_on.artifact_inputs, got %v", err)
	}
}

func TestRetryJobDependsOnRemapAndRetryJobSubgraph(t *testing.T) {
	ctx := context.Background()
	h, poolID, sourceID, profileID := setupJobDepsHarness(t)

	makeJob := func(idem string) domain.Job {
		return makeDepJob(poolID, sourceID, profileID, "tenant-a", idem, nil)
	}

	// Admit A -> B -> C DAG with artifact inputs.
	batchRes, err := h.svc.CreateJobBatch(ctx, MutateOptions{IdempotencyKey: "dag-retry-1", TenantID: "tenant-a"}, JobBatchRequest{
		Items: []JobBatchItem{
			{Key: "a", Job: makeJob("sub-a")},
			{
				Key: "b",
				Job: makeJob("sub-b"),
				DependsOn: []JobBatchDependency{{
					BatchKey:       "a",
					ArtifactInputs: []domain.ArtifactInput{{Path: "a.bin", Dest: "in/a.bin", Required: true}},
				}},
			},
			{
				Key: "c",
				Job: makeJob("sub-c"),
				DependsOn: []JobBatchDependency{{
					BatchKey:       "b",
					ArtifactInputs: []domain.ArtifactInput{{Path: "b.bin", Dest: "in/b.bin", Required: true}},
				}},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateJobBatch: %v", err)
	}
	jobA, jobB, jobC := batchRes.Items[0].Job, batchRes.Items[1].Job, batchRes.Items[2].Job

	// Transition A -> failed, B -> cancelled, C -> cancelled (preserving dep:down edges).
	failJob := func(j domain.Job, state domain.JobState) domain.Job {
		cur, _, err := h.svc.GetJob(ctx, j.ID)
		if err != nil {
			t.Fatalf("GetJob(%s): %v", j.ID, err)
		}
		cur.State = state
		ifMatch := domain.ETag(cur.Revision)
		updated, _, err := h.svc.PutJob(ctx, cur.ID, MutateOptions{Precondition: Precondition{IfMatch: &ifMatch}}, cur)
		if err != nil {
			t.Fatalf("PutJob(%s -> %s): %v", cur.ID, state, err)
		}
		return updated
	}
	jobA = failJob(jobA, domain.JobFailed)
	jobB = failJob(jobB, domain.JobCancelled)
	jobC = failJob(jobC, domain.JobCancelled)

	// 1. Test RetryJob with DependsOnRemap on B.
	newA, _, err := h.svc.RetryJob(ctx, MutateOptions{IdempotencyKey: "retry-a-single", TenantID: "tenant-a"}, jobA.ID)
	if err != nil {
		t.Fatalf("RetryJob(A): %v", err)
	}
	remappedB, _, err := h.svc.RetryJob(ctx, MutateOptions{IdempotencyKey: "retry-b-remap", TenantID: "tenant-a"}, jobB.ID, RetryJobOverrides{
		DependsOnRemap: map[string]string{jobA.ID: newA.ID},
	})
	if err != nil {
		t.Fatalf("RetryJob(B remap): %v", err)
	}
	if len(remappedB.DependsOn) != 1 || remappedB.DependsOn[0].JobID != newA.ID || len(remappedB.DependsOn[0].ArtifactInputs) != 1 {
		t.Fatalf("remapped B depends_on=%+v, want [%s with 1 artifact input]", remappedB.DependsOn, newA.ID)
	}

	// 2. Test RetryJobSubgraph on A -> clones A, B, C in topo order and rewires B->A' and C->B'.
	subRes, err := h.svc.RetryJobSubgraph(ctx, MutateOptions{IdempotencyKey: "retry-subgraph-a", TenantID: "tenant-a"}, jobA.ID)
	if err != nil {
		t.Fatalf("RetryJobSubgraph(A): %v", err)
	}
	if subRes.RootSourceJobID != jobA.ID || len(subRes.Items) != 3 {
		t.Fatalf("RetryJobSubgraph result=%+v, want 3 items rooted at %s", subRes, jobA.ID)
	}
	bySource := map[string]domain.Job{}
	for _, item := range subRes.Items {
		bySource[item.SourceJobID] = item.Job
	}
	newRootA := bySource[jobA.ID]
	newSubB := bySource[jobB.ID]
	newSubC := bySource[jobC.ID]
	if subRes.RootJobID != newRootA.ID {
		t.Fatalf("RootJobID=%s, want %s", subRes.RootJobID, newRootA.ID)
	}
	if len(newSubB.DependsOn) != 1 || newSubB.DependsOn[0].JobID != newRootA.ID || len(newSubB.DependsOn[0].ArtifactInputs) != 1 {
		t.Fatalf("subB depends_on=%+v, want [%s]", newSubB.DependsOn, newRootA.ID)
	}
	if len(newSubC.DependsOn) != 1 || newSubC.DependsOn[0].JobID != newSubB.ID || len(newSubC.DependsOn[0].ArtifactInputs) != 1 {
		t.Fatalf("subC depends_on=%+v, want [%s]", newSubC.DependsOn, newSubB.ID)
	}
}
