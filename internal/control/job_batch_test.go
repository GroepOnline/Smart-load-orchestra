package control

import (
	"context"
	"strings"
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

func TestMultiHopDAGPropagatedCancelThenSubgraphRetry(t *testing.T) {
	ctx := context.Background()
	h, poolID, sourceID, profileID := setupJobDepsHarness(t)

	makeJob := func(idem string) domain.Job {
		return makeDepJob(poolID, sourceID, profileID, "tenant-a", idem, nil)
	}

	// Case 1: Propagated cancellation across multi-hop DAG (A -> B -> C).
	// Cancelling root A and reconciling must propagate cancellation to B and C,
	// prune all old active-waiter entries (idx:deps_waiting + dep:down:*),
	// keep retry lineage discoverable, and allow RetryJobSubgraph(A) with no
	// duplicate execution of old cancelled jobs.
	propBatch, err := h.svc.CreateJobBatch(ctx, MutateOptions{IdempotencyKey: "prop-dag-1", TenantID: "tenant-a"}, JobBatchRequest{
		Items: []JobBatchItem{
			{Key: "a", Job: makeJob("prop-a")},
			{Key: "b", Job: makeJob("prop-b"), DependsOn: []JobBatchDependency{{BatchKey: "a"}}},
			{Key: "c", Job: makeJob("prop-c"), DependsOn: []JobBatchDependency{{BatchKey: "b"}}},
		},
	})
	if err != nil {
		t.Fatalf("CreateJobBatch(prop): %v", err)
	}
	propA, propB, propC := propBatch.Items[0].Job, propBatch.Items[1].Job, propBatch.Items[2].Job

	if _, _, err := h.svc.CancelJob(ctx, MutateOptions{IdempotencyKey: "cancel-prop-a", TenantID: "tenant-a"}, propA.ID); err != nil {
		t.Fatalf("CancelJob(propA): %v", err)
	}
	if _, err := h.svc.ReconcileJobDependencies(ctx, 16); err != nil {
		t.Fatalf("ReconcileJobDependencies(prop): %v", err)
	}
	for _, id := range []string{propB.ID, propC.ID} {
		got, _, err := h.svc.GetJob(ctx, id)
		if err != nil || got.State != domain.JobCancelled {
			t.Fatalf("propagated job %s state=(%q, %v), want cancelled", id, got.State, err)
		}
	}
	if waiting, _, err := h.store.ScanWaitingDependentJobIDs(ctx, "", 16); err != nil || len(waiting) != 0 {
		t.Fatalf("waiting index after propagated cancel = (%v, %v), want empty", waiting, err)
	}
	for _, upID := range []string{propA.ID, propB.ID} {
		if down, _, err := h.store.ListDependentJobIDs(ctx, upID, "", 16); err != nil || len(down) != 0 {
			t.Fatalf("active waiters for %s after propagated cancel = (%v, %v), want empty", upID, down, err)
		}
	}
	if linA, _, err := h.store.ListJobDependencyLineage(ctx, propA.ID, "", 16); err != nil || len(linA) != 1 || linA[0] != propB.ID {
		t.Fatalf("lineage(%s) = (%v, %v), want [%s]", propA.ID, linA, err, propB.ID)
	}
	if linB, _, err := h.store.ListJobDependencyLineage(ctx, propB.ID, "", 16); err != nil || len(linB) != 1 || linB[0] != propC.ID {
		t.Fatalf("lineage(%s) = (%v, %v), want [%s]", propB.ID, linB, err, propC.ID)
	}

	retryProp, err := h.svc.RetryJobSubgraph(ctx, MutateOptions{IdempotencyKey: "retry-prop-a", TenantID: "tenant-a"}, propA.ID)
	if err != nil {
		t.Fatalf("RetryJobSubgraph(propA): %v", err)
	}
	if len(retryProp.Items) != 3 {
		t.Fatalf("RetryJobSubgraph(propA) items=%d, want 3", len(retryProp.Items))
	}
	// Old active waiters must remain empty and old cancelled jobs must never be re-dispatched.
	for _, upID := range []string{propA.ID, propB.ID} {
		if down, _, err := h.store.ListDependentJobIDs(ctx, upID, "", 16); err != nil || len(down) != 0 {
			t.Fatalf("active waiters for old %s after retry = (%v, %v), want empty", upID, down, err)
		}
	}
	if processed, err := h.svc.ReconcileJobDependencies(ctx, 16); err != nil || processed != 0 {
		t.Fatalf("ReconcileJobDependencies after retry before completion = (%d, %v), want (0, nil)", processed, err)
	}
	for _, oldID := range []string{propA.ID, propB.ID, propC.ID} {
		got, _, err := h.svc.GetJob(ctx, oldID)
		if err != nil || got.State != domain.JobCancelled {
			t.Fatalf("old job %s state=(%q, %v), want cancelled (no duplicate execution)", oldID, got.State, err)
		}
	}
}

func TestMultiHopDAGDirectCancelThenSubgraphRetry(t *testing.T) {
	ctx := context.Background()
	h, poolID, sourceID, profileID := setupJobDepsHarness(t)

	makeJob := func(idem string) domain.Job {
		return makeDepJob(poolID, sourceID, profileID, "tenant-a", idem, nil)
	}

	// Case 2: Direct cancellation of intermediate node B (A -> B -> C), then
	// propagated cancellation to C, then RetryJobSubgraph(B).
	dirBatch, err := h.svc.CreateJobBatch(ctx, MutateOptions{IdempotencyKey: "dir-dag-1", TenantID: "tenant-a"}, JobBatchRequest{
		Items: []JobBatchItem{
			{Key: "a", Job: makeJob("dir-a")},
			{Key: "b", Job: makeJob("dir-b"), DependsOn: []JobBatchDependency{{BatchKey: "a"}}},
			{Key: "c", Job: makeJob("dir-c"), DependsOn: []JobBatchDependency{{BatchKey: "b"}}},
		},
	})
	if err != nil {
		t.Fatalf("CreateJobBatch(dir): %v", err)
	}
	dirA, dirB, dirC := dirBatch.Items[0].Job, dirBatch.Items[1].Job, dirBatch.Items[2].Job

	// Directly cancel B (which depends on A) and reconcile so C is cancelled too.
	if _, _, err := h.svc.CancelJob(ctx, MutateOptions{IdempotencyKey: "cancel-dir-b", TenantID: "tenant-a"}, dirB.ID); err != nil {
		t.Fatalf("CancelJob(dirB): %v", err)
	}
	if _, err := h.svc.ReconcileJobDependencies(ctx, 16); err != nil {
		t.Fatalf("ReconcileJobDependencies(dir): %v", err)
	}
	if gotC, _, err := h.svc.GetJob(ctx, dirC.ID); err != nil || gotC.State != domain.JobCancelled {
		t.Fatalf("dirC state=(%q, %v), want cancelled", gotC.State, err)
	}
	if downA, _, err := h.store.ListDependentJobIDs(ctx, dirA.ID, "", 16); err != nil || len(downA) != 0 {
		t.Fatalf("active waiters for dirA after direct cancel of dirB = (%v, %v), want empty", downA, err)
	}
	if downB, _, err := h.store.ListDependentJobIDs(ctx, dirB.ID, "", 16); err != nil || len(downB) != 0 {
		t.Fatalf("active waiters for dirB after propagated cancel of dirC = (%v, %v), want empty", downB, err)
	}
	retryDirB, err := h.svc.RetryJobSubgraph(ctx, MutateOptions{IdempotencyKey: "retry-dir-b", TenantID: "tenant-a"}, dirB.ID)
	if err != nil {
		t.Fatalf("RetryJobSubgraph(dirB): %v", err)
	}
	if len(retryDirB.Items) != 2 {
		t.Fatalf("RetryJobSubgraph(dirB) items=%d, want 2 (B + C)", len(retryDirB.Items))
	}
	if retryDirB.Items[0].Job.DependsOn[0].JobID != dirA.ID {
		t.Fatalf("retried B depends_on=%+v, want [%s]", retryDirB.Items[0].Job.DependsOn, dirA.ID)
	}
	if retryDirB.Items[1].Job.DependsOn[0].JobID != retryDirB.Items[0].Job.ID {
		t.Fatalf("retried C depends_on=%+v, want [%s]", retryDirB.Items[1].Job.DependsOn, retryDirB.Items[0].Job.ID)
	}
}

func TestCreateJobBatchTrustTierIsolation(t *testing.T) {
	ctx := context.Background()
	h, poolID, sourceID, profileID := setupJobDepsHarness(t)

	newTierJob := func(tier, idem string) domain.Job {
		j := makeDepJob(poolID, sourceID, profileID, "tenant-a", idem, nil)
		j.TrustTier = tier
		return j
	}

	extTrusted, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-ext-trusted", TenantID: "tenant-a"}, newTierJob("trusted", "ext-trusted"))
	if err != nil {
		t.Fatalf("create extTrusted: %v", err)
	}
	extUntrusted, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-ext-untrusted", TenantID: "tenant-a"}, newTierJob("untrusted", "ext-untrusted"))
	if err != nil {
		t.Fatalf("create extUntrusted: %v", err)
	}

	cases := []struct {
		name string
		key  string
		req  JobBatchRequest
	}{
		{
			name: "intra-batch untrusted -> trusted",
			key:  "batch-intra-u2t",
			req: JobBatchRequest{Items: []JobBatchItem{
				{Key: "up", Job: newTierJob("trusted", "u2t-up")},
				{Key: "down", Job: newTierJob("untrusted", "u2t-down"), DependsOn: []JobBatchDependency{{BatchKey: "up"}}},
			}},
		},
		{
			name: "intra-batch trusted -> untrusted",
			key:  "batch-intra-t2u",
			req: JobBatchRequest{Items: []JobBatchItem{
				{Key: "up", Job: newTierJob("untrusted", "t2u-up")},
				{Key: "down", Job: newTierJob("trusted", "t2u-down"), DependsOn: []JobBatchDependency{{BatchKey: "up"}}},
			}},
		},
		{
			name: "external untrusted -> trusted with matching sibling",
			key:  "batch-ext-u2t",
			req: JobBatchRequest{Items: []JobBatchItem{
				{Key: "ok", Job: newTierJob("trusted", "ext-u2t-ok"), DependsOn: []JobBatchDependency{{JobID: extTrusted.ID}}},
				{Key: "bad", Job: newTierJob("untrusted", "ext-u2t-bad"), DependsOn: []JobBatchDependency{{JobID: extTrusted.ID}}},
			}},
		},
		{
			name: "external trusted -> untrusted",
			key:  "batch-ext-t2u",
			req: JobBatchRequest{Items: []JobBatchItem{
				{Key: "bad", Job: newTierJob("trusted", "ext-t2u-bad"), DependsOn: []JobBatchDependency{{JobID: extUntrusted.ID}}},
			}},
		},
	}
	for _, tc := range cases {
		_, err := h.svc.CreateJobBatch(ctx, MutateOptions{IdempotencyKey: tc.key, TenantID: "tenant-a"}, tc.req)
		requireControlError422(t, err, tc.name)
	}

	// Same-tier intra-batch and external dependencies succeed.
	sameTierReq := JobBatchRequest{Items: []JobBatchItem{
		{Key: "t-build", Job: newTierJob("trusted", "same-t-build"), DependsOn: []JobBatchDependency{{JobID: extTrusted.ID}}},
		{Key: "t-deploy", Job: newTierJob("trusted", "same-t-deploy"), DependsOn: []JobBatchDependency{{BatchKey: "t-build"}}},
		{Key: "u-build", Job: newTierJob("untrusted", "same-u-build"), DependsOn: []JobBatchDependency{{JobID: extUntrusted.ID}}},
		{Key: "u-test", Job: newTierJob("untrusted", "same-u-test"), DependsOn: []JobBatchDependency{{BatchKey: "u-build"}}},
	}}
	res, err := h.svc.CreateJobBatch(ctx, MutateOptions{IdempotencyKey: "batch-same-tier", TenantID: "tenant-a"}, sameTierReq)
	if err != nil {
		t.Fatalf("same-tier CreateJobBatch: %v", err)
	}
	if len(res.Items) != 4 {
		t.Fatalf("same-tier batch items=%d, want 4", len(res.Items))
	}
}

func TestValidateBatchItemKeyCountsRunes(t *testing.T) {
	// 50 CJK runes = 150 UTF-8 bytes (> 128 bytes, <= 128 characters).
	key50 := strings.Repeat("鍵", 50)
	if err := validateBatchItemKey(key50); err != nil {
		t.Fatalf("50-rune non-ASCII key should be accepted, got %v", err)
	}
	key129 := strings.Repeat("鍵", 129)
	if err := validateBatchItemKey(key129); err == nil {
		t.Fatal("129-rune key should be rejected")
	}
}
