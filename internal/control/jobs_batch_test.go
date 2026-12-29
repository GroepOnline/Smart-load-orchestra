package control

import (
	"context"
	"net/http"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestCreateJobBatchDiamondDAGAndIdempotentReplay(t *testing.T) {
	h, poolID, srcID, prfID := setupJobDepsHarness(t)
	ctx := context.Background()

	req := CreateJobBatchRequest{
		Nodes: []JobBatchNode{
			{
				Key: "package",
				Job: makeDepJob(poolID, srcID, prfID, "tenant-a", "pkg-job", nil),
				DependsOn: []JobBatchDependency{
					{NodeKey: "test-a", ArtifactInputs: []domain.ArtifactInput{{UpstreamPath: "reports/a.xml", DestPath: "in/a.xml", Required: true}}},
					{NodeKey: "test-b", ArtifactInputs: []domain.ArtifactInput{{UpstreamPath: "reports/b.xml", DestPath: "in/b.xml", Required: true}}},
				},
			},
			{
				Key: "test-a",
				Job: makeDepJob(poolID, srcID, prfID, "tenant-a", "test-a-job", nil),
				DependsOn: []JobBatchDependency{
					{NodeKey: "build", ArtifactInputs: []domain.ArtifactInput{{UpstreamPath: "dist/app", DestPath: "bin/app", Required: true}}},
				},
			},
			{
				Key:       "build",
				Job:       makeDepJob(poolID, srcID, prfID, "tenant-a", "build-job", nil),
				DependsOn: nil,
			},
			{
				Key: "test-b",
				Job: makeDepJob(poolID, srcID, prfID, "tenant-a", "test-b-job", nil),
				DependsOn: []JobBatchDependency{
					{NodeKey: "build", ArtifactInputs: []domain.ArtifactInput{{UpstreamPath: "dist/app", DestPath: "bin/app", Required: true}}},
				},
			},
		},
	}

	opts := MutateOptions{IdempotencyKey: "batch-diamond-1"}
	resp, err := h.svc.CreateJobBatch(ctx, opts, req)
	if err != nil {
		t.Fatalf("CreateJobBatch: %v", err)
	}
	if len(resp.Nodes) != 4 {
		t.Fatalf("len(resp.Nodes)=%d, want 4", len(resp.Nodes))
	}
	if resp.Nodes[0].Key != "build" || resp.Nodes[3].Key != "package" {
		t.Fatalf("expected topological order build..package, got %q..%q", resp.Nodes[0].Key, resp.Nodes[3].Key)
	}
	idByKey := map[string]string{}
	for _, n := range resp.Nodes {
		idByKey[n.Key] = n.Job.ID
	}
	pkg := resp.Nodes[3].Job
	if len(pkg.DependsOn) != 2 || pkg.DependsOn[0].JobID != idByKey["test-a"] || pkg.DependsOn[1].JobID != idByKey["test-b"] {
		t.Fatalf("package depends_on not resolved: %+v", pkg.DependsOn)
	}
	if len(pkg.DependsOn[0].ArtifactInputs) != 1 || pkg.DependsOn[0].ArtifactInputs[0].UpstreamPath != "reports/a.xml" {
		t.Fatalf("package artifact_inputs not preserved: %+v", pkg.DependsOn[0].ArtifactInputs)
	}

	replay, err := h.svc.CreateJobBatch(ctx, opts, req)
	if err != nil {
		t.Fatalf("CreateJobBatch replay: %v", err)
	}
	for i := range resp.Nodes {
		if replay.Nodes[i].Job.ID != resp.Nodes[i].Job.ID {
			t.Fatalf("replay node[%d] ID=%s want %s", i, replay.Nodes[i].Job.ID, resp.Nodes[i].Job.ID)
		}
	}
}

func TestCreateJobBatchRejectsCycleCrossTenantAndQuota(t *testing.T) {
	h, poolID, srcID, prfID := setupJobDepsHarness(t)
	ctx := context.Background()

	cycleReq := CreateJobBatchRequest{
		Nodes: []JobBatchNode{
			{Key: "a", Job: makeDepJob(poolID, srcID, prfID, "tenant-a", "cyc-a", nil), DependsOn: []JobBatchDependency{{NodeKey: "b"}}},
			{Key: "b", Job: makeDepJob(poolID, srcID, prfID, "tenant-a", "cyc-b", nil), DependsOn: []JobBatchDependency{{NodeKey: "a"}}},
		},
	}
	if _, err := h.svc.CreateJobBatch(ctx, MutateOptions{IdempotencyKey: "batch-cyc"}, cycleReq); err == nil {
		t.Fatal("expected cycle rejection")
	}

	crossTenantReq := CreateJobBatchRequest{
		Nodes: []JobBatchNode{
			{Key: "a", Job: makeDepJob(poolID, srcID, prfID, "tenant-a", "ct-a", nil)},
			{Key: "b", Job: makeDepJob(poolID, srcID, prfID, "tenant-b", "ct-b", nil), DependsOn: []JobBatchDependency{{NodeKey: "a"}}},
		},
	}
	if _, err := h.svc.CreateJobBatch(ctx, MutateOptions{IdempotencyKey: "batch-ct"}, crossTenantReq); err == nil {
		t.Fatal("expected cross-tenant rejection")
	}

	// Enforce tenant queued quota up front with zero partial commits.
	if _, _, err := h.svc.CreateTenantQuota(ctx, MutateOptions{IdempotencyKey: "quota-a"}, domain.TenantQuota{
		TenantID:           "tenant-a",
		MaxConcurrentJobs:  10,
		MaxQueuedJobs:      2,
		MaxAPIRPS:          100,
		MaxActiveWSStreams: 10,
	}); err != nil {
		t.Fatalf("CreateTenantQuota: %v", err)
	}
	quotaReq := CreateJobBatchRequest{
		Nodes: []JobBatchNode{
			{Key: "n1", Job: makeDepJob(poolID, srcID, prfID, "tenant-a", "q1", nil)},
			{Key: "n2", Job: makeDepJob(poolID, srcID, prfID, "tenant-a", "q2", nil), DependsOn: []JobBatchDependency{{NodeKey: "n1"}}},
			{Key: "n3", Job: makeDepJob(poolID, srcID, prfID, "tenant-a", "q3", nil), DependsOn: []JobBatchDependency{{NodeKey: "n2"}}},
		},
	}
	_, err := h.svc.CreateJobBatch(ctx, MutateOptions{IdempotencyKey: "batch-quota"}, quotaReq)
	ce, ok := AsControlError(err)
	if !ok || ce.StatusHint != http.StatusTooManyRequests {
		t.Fatalf("expected 429 quota exceeded, got err=%v", err)
	}
}

func TestRetryJobDependsOnRemapAndSubgraphRetry(t *testing.T) {
	h, poolID, srcID, prfID := setupJobDepsHarness(t)
	ctx := context.Background()

	batchResp, err := h.svc.CreateJobBatch(ctx, MutateOptions{IdempotencyKey: "subgraph-seed"}, CreateJobBatchRequest{
		Nodes: []JobBatchNode{
			{Key: "build", Job: makeDepJob(poolID, srcID, prfID, "tenant-a", "sg-build", nil)},
			{
				Key: "test",
				Job: makeDepJob(poolID, srcID, prfID, "tenant-a", "sg-test", nil),
				DependsOn: []JobBatchDependency{
					{NodeKey: "build", ArtifactInputs: []domain.ArtifactInput{{UpstreamPath: "dist/bin", DestPath: "in/bin", Required: true}}},
				},
			},
			{
				Key: "deploy",
				Job: makeDepJob(poolID, srcID, prfID, "tenant-a", "sg-deploy", nil),
				DependsOn: []JobBatchDependency{
					{NodeKey: "test", ArtifactInputs: []domain.ArtifactInput{{UpstreamPath: "dist/pkg", DestPath: "in/pkg", Required: true}}},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateJobBatch: %v", err)
	}
	buildID := batchResp.Nodes[0].Job.ID
	testID := batchResp.Nodes[1].Job.ID
	deployID := batchResp.Nodes[2].Job.ID

	// Fail build, then cancel downstream test and deploy (simulating cascade).
	transitionJobState(t, h, buildID, domain.JobRunning)
	transitionJobState(t, h, buildID, domain.JobFailed)
	transitionJobState(t, h, testID, domain.JobCancelled)
	transitionJobState(t, h, deployID, domain.JobCancelled)

	// Verify single RetryJob with DependsOnRemap rewrites depends_on and preserves ArtifactInputs.
	retriedBuild, _, err := h.svc.RetryJob(ctx, MutateOptions{IdempotencyKey: "retry-build-only"}, buildID)
	if err != nil {
		t.Fatalf("RetryJob(build): %v", err)
	}
	remappedTest, _, err := h.svc.RetryJob(ctx, MutateOptions{IdempotencyKey: "retry-test-remap"}, testID, RetryJobOverrides{
		DependsOnRemap: map[string]string{buildID: retriedBuild.ID},
	})
	if err != nil {
		t.Fatalf("RetryJob(test with remap): %v", err)
	}
	if len(remappedTest.DependsOn) != 1 || remappedTest.DependsOn[0].JobID != retriedBuild.ID {
		t.Fatalf("remapped depends_on=%+v, want %s", remappedTest.DependsOn, retriedBuild.ID)
	}
	if len(remappedTest.DependsOn[0].ArtifactInputs) != 1 || remappedTest.DependsOn[0].ArtifactInputs[0].UpstreamPath != "dist/bin" {
		t.Fatalf("remapped artifact_inputs lost: %+v", remappedTest.DependsOn[0].ArtifactInputs)
	}

	// Now retry the entire failed+cancelled subgraph atomically from buildID.
	sgResp, err := h.svc.RetryJobSubgraph(ctx, MutateOptions{IdempotencyKey: "retry-sg-1"}, buildID)
	if err != nil {
		t.Fatalf("RetryJobSubgraph: %v", err)
	}
	if len(sgResp.Nodes) != 3 {
		t.Fatalf("len(sgResp.Nodes)=%d, want 3 (build, test, deploy)", len(sgResp.Nodes))
	}
	newIDByOld := map[string]string{}
	for _, n := range sgResp.Nodes {
		newIDByOld[n.OriginalJobID] = n.Job.ID
		if n.Job.RetryOfJobID == nil || *n.Job.RetryOfJobID != n.OriginalJobID {
			t.Fatalf("cloned job %s missing retry_of_job_id=%s", n.Job.ID, n.OriginalJobID)
		}
	}
	clonedTest := sgResp.Nodes[1].Job
	if len(clonedTest.DependsOn) != 1 || clonedTest.DependsOn[0].JobID != newIDByOld[buildID] {
		t.Fatalf("cloned test depends_on=%+v, want %s", clonedTest.DependsOn, newIDByOld[buildID])
	}
	clonedDeploy := sgResp.Nodes[2].Job
	if len(clonedDeploy.DependsOn) != 1 || clonedDeploy.DependsOn[0].JobID != newIDByOld[testID] {
		t.Fatalf("cloned deploy depends_on=%+v, want %s", clonedDeploy.DependsOn, newIDByOld[testID])
	}

	// Historical Job.DependsOn remains immutable in PutJob.
	origTest, rev, err := h.svc.GetJob(ctx, testID)
	if err != nil {
		t.Fatalf("GetJob(origTest): %v", err)
	}
	origTest.DependsOn = []domain.JobDependency{{JobID: newIDByOld[buildID]}}
	etag := domain.ETag(rev)
	if _, _, err := h.svc.PutJob(ctx, testID, MutateOptions{Precondition: Precondition{IfMatch: &etag}}, origTest); err == nil {
		t.Fatal("expected PutJob to reject mutating historical Job.DependsOn")
	}
}
