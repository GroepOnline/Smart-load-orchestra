package control

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/control/depoutputs"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redact"
)

func transitionJobSucceededWithOutputs(t *testing.T, h *testControlHarness, jobID string, outputs map[string]string) domain.Job {
	t.Helper()
	ctx := context.Background()
	cur, rev, err := h.svc.GetJob(ctx, jobID)
	if err != nil {
		t.Fatalf("GetJob(%s): %v", jobID, err)
	}
	cur.State = domain.JobSucceeded
	cur.Outputs = outputs
	etag := domain.ETag(rev)
	updated, _, err := h.svc.PutJob(ctx, jobID, MutateOptions{Precondition: Precondition{IfMatch: &etag}}, cur)
	if err != nil {
		t.Fatalf("PutJob(%s -> succeeded with outputs): %v", jobID, err)
	}
	return updated
}

func TestJobCreateRejectsClientSuppliedOutputs(t *testing.T) {
	ctx := context.Background()
	h, poolID, sourceID, profileID := setupJobDepsHarness(t)

	withOutputs := makeDepJob(poolID, sourceID, profileID, "t1", "client-out", nil)
	withOutputs.Outputs = map[string]string{"k": "v"}
	if _, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-client-out", TenantID: "t1"}, withOutputs); err == nil {
		t.Fatal("expected client-supplied outputs on create to fail")
	} else {
		requireControlError422(t, err, "client-supplied outputs")
	}

	withResolved := makeDepJob(poolID, sourceID, profileID, "t1", "client-res", nil)
	withResolved.ResolvedOutputs = &domain.ResolvedJobOutputs{Env: map[string]string{"A": "B"}}
	if _, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-client-res", TenantID: "t1"}, withResolved); err == nil {
		t.Fatal("expected client-supplied resolved_outputs on create to fail")
	} else {
		requireControlError422(t, err, "client-supplied resolved_outputs")
	}
}

func TestJobDependencyOutputResolutionAndMissingRequiredFailClosed(t *testing.T) {
	ctx := context.Background()
	h, poolID, sourceID, profileID := setupJobDepsHarness(t)

	upstream, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-out-up", TenantID: "t1"},
		makeDepJob(poolID, sourceID, profileID, "t1", "out-up", nil))
	if err != nil {
		t.Fatalf("create upstream: %v", err)
	}

	// Downstream job expecting one required output and one optional missing output.
	downstream, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-out-down", TenantID: "t1"},
		makeDepJob(poolID, sourceID, profileID, "t1", "out-down", []domain.JobDependency{{
			JobID: upstream.ID,
			OutputInputs: []domain.OutputInput{
				{Key: "preview_url", Env: "PREVIEW_URL", NeedsJobID: "deploy", Required: true},
				{Key: "api_token", Env: "LEAKED_TOKEN", Required: true},
				{Key: "optional_tag", Env: "OPT_TAG", Required: false},
			},
		}}))
	if err != nil {
		t.Fatalf("create downstream: %v", err)
	}

	// Another downstream job requiring a key the upstream never produces -> cancelled on promotion.
	missingReq, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-out-missing", TenantID: "t1"},
		makeDepJob(poolID, sourceID, profileID, "t1", "out-missing", []domain.JobDependency{{
			JobID: upstream.ID,
			OutputInputs: []domain.OutputInput{
				{Key: "never_emitted", Env: "MISSING_ENV", Required: true},
			},
		}}))
	if err != nil {
		t.Fatalf("create missingReq: %v", err)
	}

	// Complete upstream with outputs (including a sensitive key to verify defensive redaction).
	transitionJobSucceededWithOutputs(t, h, upstream.ID, map[string]string{
		"preview_url": "https://pr19.example.workers.dev",
		"api_token":   "should-be-redacted",
	})

	if _, err := h.svc.ReconcileJobDependencies(ctx, 16); err != nil {
		t.Fatalf("ReconcileJobDependencies: %v", err)
	}

	gotDown, _, err := h.svc.GetJob(ctx, downstream.ID)
	if err != nil {
		t.Fatalf("GetJob(downstream): %v", err)
	}
	if gotDown.ResolvedOutputs == nil {
		t.Fatalf("expected ResolvedOutputs on promoted downstream job, got nil")
	}
	if gotDown.ResolvedOutputs.Env["PREVIEW_URL"] != "https://pr19.example.workers.dev" {
		t.Fatalf("PREVIEW_URL=%q", gotDown.ResolvedOutputs.Env["PREVIEW_URL"])
	}
	if gotDown.ResolvedOutputs.Env["LEAKED_TOKEN"] != redact.RedactedValue {
		t.Fatalf("LEAKED_TOKEN=%q, want redacted", gotDown.ResolvedOutputs.Env["LEAKED_TOKEN"])
	}
	if _, exists := gotDown.ResolvedOutputs.Env["OPT_TAG"]; exists {
		t.Fatalf("optional missing output should not be set: %#v", gotDown.ResolvedOutputs.Env)
	}
	if gotDown.ResolvedOutputs.Needs["deploy.preview_url"] != "https://pr19.example.workers.dev" {
		t.Fatalf("needs[deploy.preview_url]=%q", gotDown.ResolvedOutputs.Needs["deploy.preview_url"])
	}

	gotMissing, _, err := h.svc.GetJob(ctx, missingReq.ID)
	if err != nil {
		t.Fatalf("GetJob(missingReq): %v", err)
	}
	if gotMissing.State != domain.JobCancelled {
		t.Fatalf("missing required output job state=%s, want cancelled", gotMissing.State)
	}
}

func TestJobDependencyOutputIsolationFailClosed(t *testing.T) {
	ctx := context.Background()
	h, poolID, sourceID, profileID := setupJobDepsHarness(t)

	upstream := makeDepJob(poolID, sourceID, profileID, "t-other", "iso-up", nil)
	upstream.TrustTier = "untrusted"
	upstream.ID = "job_01J00000000000000000000111"
	upstream.State = domain.JobSucceeded
	upstream.Outputs = map[string]string{"preview_url": "https://untrusted.example"}

	downstream := makeDepJob(poolID, sourceID, profileID, "t1", "iso-down", []domain.JobDependency{{
		JobID:        upstream.ID,
		OutputInputs: []domain.OutputInput{{Key: "preview_url", Env: "PREVIEW_URL", Required: true}},
	}})
	downstream.TrustTier = "trusted"

	cache := map[string]*domain.Job{upstream.ID: &upstream}
	resolved, fail := depoutputs.Resolve(downstream, cache)
	if resolved != nil || fail == nil || fail.Reason != "isolation_violation" {
		t.Fatalf("expected isolation_violation fail-closed, got resolved=%#v fail=%#v", resolved, fail)
	}
	_ = ctx
	_ = h
}

func TestJobBatchAndGraphPreserveOutputInputs(t *testing.T) {
	ctx := context.Background()
	h, poolID, sourceID, profileID := setupJobDepsHarness(t)

	res, err := h.svc.CreateJobBatch(ctx, MutateOptions{IdempotencyKey: "k-batch-out", TenantID: "t1"}, JobBatchRequest{
		Items: []JobBatchItem{
			{Key: "deploy", Job: makeDepJob(poolID, sourceID, profileID, "t1", "b-deploy", nil)},
			{
				Key: "verify",
				Job: makeDepJob(poolID, sourceID, profileID, "t1", "b-verify", nil),
				DependsOn: []JobBatchDependency{{
					BatchKey: "deploy",
					OutputInputs: []domain.OutputInput{
						{Key: "preview_url", Env: "PREVIEW_URL", NeedsJobID: "deploy", Required: true},
					},
				}},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateJobBatch: %v", err)
	}
	if len(res.Items) != 2 || len(res.Items[1].Job.DependsOn) != 1 || len(res.Items[1].Job.DependsOn[0].OutputInputs) != 1 {
		t.Fatalf("batch output_inputs not preserved: %#v", res.Items)
	}

	graph, err := h.svc.GetJobGraph(ctx, res.Items[0].Job.ID, JobGraphOptions{Direction: JobGraphDirectionBoth})
	if err != nil {
		t.Fatalf("GetJobGraph: %v", err)
	}
	if len(graph.Edges) != 1 || len(graph.Edges[0].OutputInputs) != 1 || graph.Edges[0].OutputInputs[0].Key != "preview_url" {
		raw, _ := json.Marshal(graph)
		t.Fatalf("graph edge missing output_inputs: %s", string(raw))
	}
}
