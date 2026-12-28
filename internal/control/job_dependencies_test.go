package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func setupJobDepsHarness(t *testing.T) (*testControlHarness, string, string, string) {
	t.Helper()
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	pool, _, prf, src, _ := seedBasicInfra(t, h)
	return h, pool.ID, src.ID, prf.ID
}

func makeDepJob(poolID, sourceID, profileID, tenantID, key string, deps []domain.JobDependency) domain.Job {
	return domain.Job{
		TenantID:       tenantID,
		PoolID:         poolID,
		SourceID:       sourceID,
		ProfileID:      profileID,
		Priority:       10,
		TrustTier:      "standard",
		HandoffMode:    domain.HandoffJITEphemeral,
		EstimatedUnits: 1,
		IdempotencyKey: key,
		State:          domain.JobQueued,
		DependsOn:      deps,
	}
}

func transitionJobState(t *testing.T, h *testControlHarness, jobID string, state domain.JobState) domain.Job {
	t.Helper()
	ctx := context.Background()
	cur, rev, err := h.svc.GetJob(ctx, jobID)
	if err != nil {
		t.Fatalf("GetJob(%s): %v", jobID, err)
	}
	cur.State = state
	etag := domain.ETag(rev)
	updated, _, err := h.svc.PutJob(ctx, jobID, MutateOptions{Precondition: Precondition{IfMatch: &etag}}, cur)
	if err != nil {
		t.Fatalf("PutJob(%s -> %s): %v", jobID, state, err)
	}
	return updated
}

func requireControlError422(t *testing.T, err error, desc string) {
	t.Helper()
	ce, ok := AsControlError(err)
	if !ok || ce.StatusHint != 422 {
		t.Fatalf("%s: err=%v, want HTTP 422 ControlError", desc, err)
	}
}

func TestJobDependenciesValidationAndImmutability(t *testing.T) {
	ctx := context.Background()
	h, poolID, sourceID, profileID := setupJobDepsHarness(t)

	upstream, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-up", TenantID: "t1"},
		makeDepJob(poolID, sourceID, profileID, "t1", "up", nil))
	if err != nil {
		t.Fatalf("create upstream: %v", err)
	}

	// Missing upstream ID -> 422.
	missingID := "job_01J00000000000000000000099"
	_, _, err = h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-missing", TenantID: "t1"},
		makeDepJob(poolID, sourceID, profileID, "t1", "missing", []domain.JobDependency{{JobID: missingID}}))
	requireControlError422(t, err, "missing upstream")

	// Cross-tenant upstream ID -> 422.
	_, _, err = h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-xtenant", TenantID: "t2"},
		makeDepJob(poolID, sourceID, profileID, "t2", "xtenant", []domain.JobDependency{{JobID: upstream.ID}}))
	requireControlError422(t, err, "cross-tenant upstream")

	// Duplicate upstream ID -> 422.
	_, _, err = h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-dup", TenantID: "t1"},
		makeDepJob(poolID, sourceID, profileID, "t1", "dup", []domain.JobDependency{
			{JobID: upstream.ID},
			{JobID: upstream.ID, AllowFailure: true},
		}))
	requireControlError422(t, err, "duplicate upstream")

	// Self-reference -> 422.
	selfID := "job_01J00000000000000000000088"
	selfJob := makeDepJob(poolID, sourceID, profileID, "t1", "self", []domain.JobDependency{{JobID: selfID}})
	selfJob.ID = selfID
	_, _, err = h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-self", TenantID: "t1"}, selfJob)
	requireControlError422(t, err, "self-reference")

	// Cycle detection: seed jobX -> jobY, then submit jobY -> jobX.
	jobYID := "job_01J00000000000000000000077"
	jobX := makeDepJob(poolID, sourceID, profileID, "t1", "cyc-x", []domain.JobDependency{{JobID: jobYID}})
	jobX.ID = "job_01J00000000000000000000076"
	jobX.SchemaVersion = domain.SchemaV1
	jobX.Revision = 1
	jobX.CreatedAt = h.clock.Now().UTC()
	jobX.UpdatedAt = h.clock.Now().UTC()
	rawX, _ := json.Marshal(jobX)
	if err := h.store.Create(ctx, domain.KindJob, rawX); err != nil {
		t.Fatalf("seed jobX: %v", err)
	}
	jobY := makeDepJob(poolID, sourceID, profileID, "t1", "cyc-y", []domain.JobDependency{{JobID: jobX.ID}})
	jobY.ID = jobYID
	_, _, err = h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-cyc", TenantID: "t1"}, jobY)
	requireControlError422(t, err, "dependency cycle")

	// PutJob rejects depends_on mutations -> 422.
	child, rev, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-child", TenantID: "t1"},
		makeDepJob(poolID, sourceID, profileID, "t1", "child", []domain.JobDependency{{JobID: upstream.ID}}))
	if err != nil {
		t.Fatalf("create child: %v", err)
	}
	mutated := child
	mutated.DependsOn = nil
	etag := domain.ETag(rev)
	_, _, err = h.svc.PutJob(ctx, child.ID, MutateOptions{Precondition: Precondition{IfMatch: &etag}}, mutated)
	requireControlError422(t, err, "PutJob mutate depends_on")
}

func TestJobDependenciesLinearAndDiamondFanIn(t *testing.T) {
	ctx := context.Background()
	h, poolID, sourceID, profileID := setupJobDepsHarness(t)

	// Diamond: build -> (testA, testB) -> deploy.
	build, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-build", TenantID: "t1"},
		makeDepJob(poolID, sourceID, profileID, "t1", "build", nil))
	if err != nil {
		t.Fatalf("create build: %v", err)
	}
	requireDispatchTraceExists(t, h, build.ID)

	testA, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-testA", TenantID: "t1"},
		makeDepJob(poolID, sourceID, profileID, "t1", "testA", []domain.JobDependency{{JobID: build.ID}}))
	if err != nil {
		t.Fatalf("create testA: %v", err)
	}
	testB, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-testB", TenantID: "t1"},
		makeDepJob(poolID, sourceID, profileID, "t1", "testB", []domain.JobDependency{{JobID: build.ID}}))
	if err != nil {
		t.Fatalf("create testB: %v", err)
	}
	deploy, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-deploy", TenantID: "t1"},
		makeDepJob(poolID, sourceID, profileID, "t1", "deploy", []domain.JobDependency{
			{JobID: testA.ID},
			{JobID: testB.ID},
		}))
	if err != nil {
		t.Fatalf("create deploy: %v", err)
	}

	// All downstream jobs stay queued without Attempts.
	requireDispatchTraceMissing(t, h, testA.ID)
	requireDispatchTraceMissing(t, h, testB.ID)
	requireDispatchTraceMissing(t, h, deploy.ID)

	// Reconcile before build finishes dispatches nothing.
	n, err := h.svc.ReconcileJobDependencies(ctx, 10)
	if err != nil || n != 0 {
		t.Fatalf("reconcile before build = (%d, %v), want (0, nil)", n, err)
	}

	// Build succeeds -> testA and testB dispatch, deploy still waits.
	transitionJobState(t, h, build.ID, domain.JobSucceeded)
	n, err = h.svc.ReconcileJobDependencies(ctx, 10)
	if err != nil || n != 2 {
		t.Fatalf("reconcile after build = (%d, %v), want (2, nil)", n, err)
	}
	requireDispatchTraceExists(t, h, testA.ID)
	requireDispatchTraceExists(t, h, testB.ID)
	requireDispatchTraceMissing(t, h, deploy.ID)

	// Only testA succeeds -> deploy still waits.
	transitionJobState(t, h, testA.ID, domain.JobSucceeded)
	n, err = h.svc.ReconcileJobDependencies(ctx, 10)
	if err != nil || n != 0 {
		t.Fatalf("reconcile after testA = (%d, %v), want (0, nil)", n, err)
	}
	requireDispatchTraceMissing(t, h, deploy.ID)

	// testB succeeds -> deploy dispatches and waiting index is drained to 0 (O(active)).
	transitionJobState(t, h, testB.ID, domain.JobSucceeded)
	n, err = h.svc.ReconcileJobDependencies(ctx, 10)
	if err != nil || n != 1 {
		t.Fatalf("reconcile after testB = (%d, %v), want (1, nil)", n, err)
	}
	requireDispatchTraceExists(t, h, deploy.ID)
	waiting, _, err := h.store.ScanWaitingDependentJobIDs(ctx, "", 10)
	if err != nil || len(waiting) != 0 {
		t.Fatalf("waiting index after full completion = (%v, %v), want empty", waiting, err)
	}
}

func TestJobDependenciesFailureCancelMultiHopPropagation(t *testing.T) {
	ctx := context.Background()
	h, poolID, sourceID, profileID := setupJobDepsHarness(t)

	// Chain: stage1 -> stage2 -> stage3.
	stage1, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-s1", TenantID: "t1"},
		makeDepJob(poolID, sourceID, profileID, "t1", "s1", nil))
	if err != nil {
		t.Fatalf("create stage1: %v", err)
	}
	stage2, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-s2", TenantID: "t1"},
		makeDepJob(poolID, sourceID, profileID, "t1", "s2", []domain.JobDependency{{JobID: stage1.ID}}))
	if err != nil {
		t.Fatalf("create stage2: %v", err)
	}
	stage3, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-s3", TenantID: "t1"},
		makeDepJob(poolID, sourceID, profileID, "t1", "s3", []domain.JobDependency{{JobID: stage2.ID}}))
	if err != nil {
		t.Fatalf("create stage3: %v", err)
	}

	// stage1 fails -> reconciler cancels stage2 and propagates cancellation to stage3.
	transitionJobState(t, h, stage1.ID, domain.JobFailed)
	n, err := h.svc.ReconcileJobDependencies(ctx, 10)
	if err != nil || n != 2 {
		t.Fatalf("reconcile failure propagation = (%d, %v), want (2, nil)", n, err)
	}
	got2, _, err := h.svc.GetJob(ctx, stage2.ID)
	if err != nil || got2.State != domain.JobCancelled {
		t.Fatalf("stage2 state=%q err=%v, want cancelled", got2.State, err)
	}
	got3, _, err := h.svc.GetJob(ctx, stage3.ID)
	if err != nil || got3.State != domain.JobCancelled {
		t.Fatalf("stage3 state=%q err=%v, want cancelled", got3.State, err)
	}
	requireDispatchTraceMissing(t, h, stage2.ID)
	requireDispatchTraceMissing(t, h, stage3.ID)

	// Verify job.dependency_failed events were emitted.
	depFailedEvents := 0
	for _, ev := range h.store.outbox {
		if ev.Type == "job.dependency_failed" {
			depFailedEvents++
		}
	}
	if depFailedEvents != 2 {
		t.Fatalf("job.dependency_failed events = %d, want 2", depFailedEvents)
	}
}

func TestJobDependenciesAllowFailureWithWorkflowConcurrency(t *testing.T) {
	ctx := context.Background()
	h, poolID, sourceID, profileID := setupJobDepsHarness(t)

	// Optional lint (allow_failure: true) and required scan (allow_failure: false).
	lint, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-lint", TenantID: "t-impact"},
		makeDepJob(poolID, sourceID, profileID, "t-impact", "lint", nil))
	if err != nil {
		t.Fatalf("create lint: %v", err)
	}
	scan, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-scan", TenantID: "t-impact"},
		makeDepJob(poolID, sourceID, profileID, "t-impact", "scan", nil))
	if err != nil {
		t.Fatalf("create scan: %v", err)
	}

	// Occupy concurrency group "release-prod" with an active holder.
	holder := createControlConcurrencyJob(t, h, poolID, sourceID, profileID, "holder", "release-prod", false)
	requireDispatchTraceExists(t, h, holder.ID)

	// Submit release job in same concurrency group depending on lint(allow_failure) and scan(required).
	relImpact := controlConcurrencyImpact(h.clock.Now().UTC(), "release-prod", false)
	releaseJob := controlImpactJob(poolID, sourceID, profileID, "release", relImpact)
	releaseJob.DependsOn = []domain.JobDependency{
		{JobID: lint.ID, AllowFailure: true},
		{JobID: scan.ID, AllowFailure: false},
	}
	release, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-release", TenantID: "t-impact"}, releaseJob)
	if err != nil {
		t.Fatalf("create release: %v", err)
	}
	requireDispatchTraceMissing(t, h, release.ID)

	// Lint fails (allowed) and scan succeeds -> deps satisfied, but concurrency holder still blocks release.
	transitionJobState(t, h, lint.ID, domain.JobFailed)
	transitionJobState(t, h, scan.ID, domain.JobSucceeded)
	n, err := h.svc.ReconcileJobDependencies(ctx, 10)
	if err != nil || n != 0 {
		t.Fatalf("reconcile while concurrency holder active = (%d, %v), want (0, nil)", n, err)
	}
	requireDispatchTraceMissing(t, h, release.ID)

	// Holder finishes -> workflow concurrency promotes release, then dependency reconciler (or concurrency reconciler) dispatches it.
	transitionJobState(t, h, holder.ID, domain.JobSucceeded)
	if _, err := h.svc.ReconcileWorkflowConcurrency(ctx, 10); err != nil {
		t.Fatalf("ReconcileWorkflowConcurrency: %v", err)
	}
	requireDispatchTraceExists(t, h, release.ID)

	// Dependency reconciler prunes release cleanly without re-dispatching.
	n, err = h.svc.ReconcileJobDependencies(ctx, 10)
	if err != nil || n != 0 {
		t.Fatalf("reconcile after concurrency dispatch = (%d, %v), want (0, nil)", n, err)
	}
}

func TestJobDependenciesImmediateDispatchAndIdempotentRecovery(t *testing.T) {
	ctx := context.Background()
	h, poolID, sourceID, profileID := setupJobDepsHarness(t)

	up, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-up-imm", TenantID: "t1"},
		makeDepJob(poolID, sourceID, profileID, "t1", "up-imm", nil))
	if err != nil {
		t.Fatalf("create up: %v", err)
	}
	transitionJobState(t, h, up.ID, domain.JobSucceeded)

	// Already-satisfied dependency dispatches immediately on CreateJob.
	child, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-child-imm", TenantID: "t1"},
		makeDepJob(poolID, sourceID, profileID, "t1", "child-imm", []domain.JobDependency{{JobID: up.ID}}))
	if err != nil {
		t.Fatalf("create child: %v", err)
	}
	requireDispatchTraceExists(t, h, child.ID)

	// Replay with same Idempotency-Key returns same job idempotently.
	replayed, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-child-imm", TenantID: "t1"},
		makeDepJob(poolID, sourceID, profileID, "t1", "child-imm", []domain.JobDependency{{JobID: up.ID}}))
	if err != nil || replayed.ID != child.ID {
		t.Fatalf("replayed = (%s, %v), want (%s, nil)", replayed.ID, err, child.ID)
	}

	// RetryJob preserves DependsOn on terminal job.
	transitionJobState(t, h, child.ID, domain.JobFailed)
	retried, _, err := h.svc.RetryJob(ctx, MutateOptions{IdempotencyKey: "k-retry-child", TenantID: "t1"}, child.ID)
	if err != nil {
		t.Fatalf("RetryJob: %v", err)
	}
	if len(retried.DependsOn) != 1 || retried.DependsOn[0].JobID != up.ID {
		t.Fatalf("retried.DependsOn = %+v, want [%s]", retried.DependsOn, up.ID)
	}

	// ReconcileJobDependencies rejects non-positive limit.
	if _, err := h.svc.ReconcileJobDependencies(ctx, 0); err == nil {
		t.Fatal("expected error for limit=0")
	}

	// Verify O(active) scaling: terminal jobs are pruned from the waiting index
	// and never accumulate in idx:deps_waiting.
	blocker, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-blocker", TenantID: "t1"},
		makeDepJob(poolID, sourceID, profileID, "t1", "blocker", nil))
	if err != nil {
		t.Fatalf("create blocker: %v", err)
	}
	for i := 0; i < 5; i++ {
		j, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: fmt.Sprintf("k-hist-%d", i), TenantID: "t1"},
			makeDepJob(poolID, sourceID, profileID, "t1", fmt.Sprintf("hist-%d", i), []domain.JobDependency{{JobID: blocker.ID}}))
		if err != nil {
			t.Fatalf("create hist %d: %v", i, err)
		}
		transitionJobState(t, h, j.ID, domain.JobCancelled)
	}
	if _, err := h.svc.ReconcileJobDependencies(ctx, 10); err != nil {
		t.Fatalf("reconcile prune: %v", err)
	}
	waiting, _, err := h.store.ScanWaitingDependentJobIDs(ctx, "", 100)
	if err != nil || len(waiting) != 0 {
		t.Fatalf("waiting index = (%v, %v), want empty", waiting, err)
	}
	// Check redisstore.ErrNotFound helper usage.
	if _, _, err := getEntity[domain.Job](ctx, h.svc, domain.KindJob, "job_01J00000000000000000000098"); !errors.Is(err, redisstore.ErrNotFound) {
		t.Fatalf("expected not found, got %v", err)
	}
}
