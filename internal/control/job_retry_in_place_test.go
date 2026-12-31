package control

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestCreateJobResolvesRetryPolicyAndRejectsServerOwnedRetryFields(t *testing.T) {
	ctx := context.Background()
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	pool, _, prf, src, _ := seedBasicInfra(t, h)

	// Attach a default retry_policy to the execution profile.
	prf.RetryPolicy = &domain.RetryPolicy{
		MaxAttempts:    4,
		InitialDelayMs: new(int64(2500)),
	}
	etag := domain.ETag(prf.Revision)
	if _, _, err := h.svc.PutExecutionProfile(ctx, prf.ID, MutateOptions{Precondition: Precondition{IfMatch: &etag}}, prf); err != nil {
		t.Fatalf("PutExecutionProfile: %v", err)
	}

	// Job omitting retry_policy inherits the profile default.
	inherited, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-inherit", TenantID: "t1"},
		makeDepJob(pool.ID, src.ID, prf.ID, "t1", "inherit", nil))
	if err != nil {
		t.Fatalf("CreateJob inherit: %v", err)
	}
	if inherited.RetryPolicy == nil || inherited.RetryPolicy.MaxAttempts != 4 {
		t.Fatalf("inherited retry_policy=%+v, want max_attempts=4", inherited.RetryPolicy)
	}

	// Job specifying retry_policy overrides the profile default.
	overrideJob := makeDepJob(pool.ID, src.ID, prf.ID, "t1", "override", nil)
	overrideJob.RetryPolicy = &domain.RetryPolicy{MaxAttempts: 2, InitialDelayMs: new(int64(500))}
	overridden, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-override", TenantID: "t1"}, overrideJob)
	if err != nil {
		t.Fatalf("CreateJob override: %v", err)
	}
	if overridden.RetryPolicy == nil || overridden.RetryPolicy.MaxAttempts != 2 {
		t.Fatalf("overridden retry_policy=%+v, want max_attempts=2", overridden.RetryPolicy)
	}

	// Client-supplied attempt_count or next_retry_at must be rejected with 422.
	badCount := makeDepJob(pool.ID, src.ID, prf.ID, "t1", "bad-count", nil)
	badCount.AttemptCount = 1
	_, _, err = h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-bad-count", TenantID: "t1"}, badCount)
	requireControlError422(t, err, "client attempt_count")

	badNext := makeDepJob(pool.ID, src.ID, prf.ID, "t1", "bad-next", nil)
	nextAt := h.clock.Now().UTC().Add(time.Minute)
	badNext.NextRetryAt = &nextAt
	_, _, err = h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-bad-next", TenantID: "t1"}, badNext)
	requireControlError422(t, err, "client next_retry_at")
}

func seedSecondSystemForPool(t *testing.T, h *testControlHarness, template domain.System) domain.System {
	t.Helper()
	ctx := context.Background()
	sys, _, err := h.svc.CreateSystem(ctx, MutateOptions{IdempotencyKey: "sys-2"}, domain.System{
		AdapterTypeID:      template.AdapterTypeID,
		PoolID:             template.PoolID,
		Tier:               1,
		Resources:          domain.Resources{CPUMillis: 4000, MemoryBytes: 4096},
		SupportedIsolation: []string{"moby-rootless"},
		HandoffModes:       []domain.HandoffMode{domain.HandoffJITEphemeral},
		Capabilities:       []string{"linux"},
		Labels:             []string{"amd64"},
		TrustPolicy:        "trusted",
		RateCardRef:        template.RateCardRef,
		MaxConcurrency:     4,
		Status:             domain.SystemOnline,
	})
	if err != nil {
		t.Fatalf("CreateSystem sys-2: %v", err)
	}
	return sys
}

func transitionJobToRetryWait(t *testing.T, h *testControlHarness, jobID string, attemptCount int64, nextRetryAt time.Time) {
	t.Helper()
	ctx := context.Background()
	cur, rev, err := h.svc.GetJob(ctx, jobID)
	if err != nil {
		t.Fatal(err)
	}
	cur.State = domain.JobRetryWait
	cur.AttemptCount = attemptCount
	cur.NextRetryAt = &nextRetryAt
	cur.Revision = rev + 1
	cur.UpdatedAt = h.clock.Now().UTC()
	raw, err := json.Marshal(cur)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.store.SaveJobAdmission(ctx, raw, rev, cur.TenantID, jobAdmissionClass(domain.JobDispatching), jobAdmissionClass(domain.JobRetryWait)); err != nil {
		t.Fatalf("SaveJobAdmission retry_wait: %v", err)
	}
	if err := h.store.EnqueueJobRetry(ctx, cur.ID, nextRetryAt); err != nil {
		t.Fatalf("EnqueueJobRetry: %v", err)
	}
}

func TestInPlaceRetrySweepReplacesOnHealthyRunnerAndKeepsDependentsPending(t *testing.T) {
	ctx := context.Background()
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	pool, sys1, prf, src, _ := seedBasicInfra(t, h)

	upstreamInput := makeDepJob(pool.ID, src.ID, prf.ID, "t1", "up-retry", nil)
	upstreamInput.RetryPolicy = &domain.RetryPolicy{
		MaxAttempts:    3,
		InitialDelayMs: new(int64(5000)),
		JitterRatio:    new(0.0),
	}
	upstream, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-up-retry", TenantID: "t1"}, upstreamInput)
	if err != nil {
		t.Fatalf("CreateJob upstream: %v", err)
	}
	att1ID := dispatchAttemptID(upstream.ID, 1)
	loaded1, _, err := h.svc.GetJob(ctx, upstream.ID)
	if err != nil || loaded1.LatestAttemptID == nil || *loaded1.LatestAttemptID != att1ID {
		t.Fatalf("attempt 1 latest=%v err=%v, want %q", loaded1.LatestAttemptID, err, att1ID)
	}

	// Create a downstream job depending on upstream.
	child, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-child-retry", TenantID: "t1"},
		makeDepJob(pool.ID, src.ID, prf.ID, "t1", "child-retry", []domain.JobDependency{{JobID: upstream.ID}}))
	if err != nil {
		t.Fatalf("CreateJob child: %v", err)
	}

	// Simulate attempt 1 failing with a retryable error -> upstream enters retry_wait.
	nextRetryAt := h.clock.Now().UTC().Add(5 * time.Second)
	transitionJobToRetryWait(t, h, upstream.ID, 1, nextRetryAt)

	// Reconciling dependencies while upstream is in retry_wait must keep child queued (not cancelled).
	if _, err := h.svc.ReconcileJobDependencies(ctx, 16); err != nil {
		t.Fatalf("ReconcileJobDependencies during retry_wait: %v", err)
	}
	childDuringRetry, _, err := h.svc.GetJob(ctx, child.ID)
	if err != nil {
		t.Fatal(err)
	}
	if childDuringRetry.State != domain.JobQueued {
		t.Fatalf("child state during upstream retry_wait=%s, want queued", childDuringRetry.State)
	}

	// Before backoff elapses, SweepDueRetries must not dispatch.
	earlyReport, err := h.svc.SweepDueRetries(ctx, 10)
	if err != nil {
		t.Fatalf("early SweepDueRetries: %v", err)
	}
	if earlyReport.Scanned != 0 || earlyReport.Dispatched != 0 {
		t.Fatalf("early sweep report=%+v, want zero", earlyReport)
	}

	// Mark sys1 unhealthy and add healthy sys2 so ILB must re-place attempt 2 onto sys2.
	sys1Cur, sys1Rev, err := h.svc.GetSystem(ctx, sys1.ID)
	if err != nil {
		t.Fatal(err)
	}
	sys1Cur.Status = domain.SystemUnhealthy
	sys1ETag := domain.ETag(sys1Rev)
	if _, _, err := h.svc.PutSystem(ctx, sys1.ID, MutateOptions{Precondition: Precondition{IfMatch: &sys1ETag}}, sys1Cur); err != nil {
		t.Fatalf("mark sys1 unhealthy: %v", err)
	}
	sys2 := seedSecondSystemForPool(t, h, sys1)

	// Advance clock past next_retry_at and run SweepDueRetries.
	h.clock.Advance(6 * time.Second)
	report, err := h.svc.SweepDueRetries(ctx, 10)
	if err != nil {
		t.Fatalf("SweepDueRetries: %v", err)
	}
	if report.Dispatched != 1 || report.Errors != 0 {
		t.Fatalf("sweep report=%+v, want dispatched=1 errors=0", report)
	}

	// Verify attempt 2 has a distinct deterministic ID, distinct trace ID, new ILB placement on sys2, and updates latest_attempt_id.
	att2ID := dispatchAttemptID(upstream.ID, 2)
	trace2ID := dispatchTraceID(upstream.ID, 2)
	if att2ID == att1ID {
		t.Fatalf("attempt 2 ID must differ from attempt 1 ID %q", att1ID)
	}
	att2, _, err := getEntity[domain.Attempt](ctx, h.svc, domain.KindAttempt, att2ID)
	if err != nil {
		t.Fatalf("load attempt 2: %v", err)
	}
	if att2.SystemID != sys2.ID {
		t.Fatalf("attempt 2 placed on %q, want healthy runner %q", att2.SystemID, sys2.ID)
	}
	if _, _, err := getEntity[domain.DecisionTrace](ctx, h.svc, domain.KindDecisionTrace, trace2ID); err != nil {
		t.Fatalf("load decision trace 2: %v", err)
	}
	loaded2, _, err := h.svc.GetJob(ctx, upstream.ID)
	if err != nil || loaded2.LatestAttemptID == nil || *loaded2.LatestAttemptID != att2ID {
		t.Fatalf("latest attempt after retry=%v err=%v, want %q", loaded2.LatestAttemptID, err, att2ID)
	}

	// Mark upstream succeeded and verify downstream child dispatches.
	transitionJobState(t, h, upstream.ID, domain.JobSucceeded)
	dispatchedDeps, err := h.svc.ReconcileJobDependencies(ctx, 16)
	if err != nil {
		t.Fatalf("ReconcileJobDependencies after success: %v", err)
	}
	if dispatchedDeps != 1 {
		t.Fatalf("dispatchedDeps after upstream retry succeeded=%d, want 1", dispatchedDeps)
	}
	if _, _, err := getEntity[domain.DecisionTrace](ctx, h.svc, domain.KindDecisionTrace, dispatchTraceID(child.ID)); err != nil {
		t.Fatalf("expected child dispatch trace after upstream retry succeeded: %v", err)
	}
}

func TestCancelJobInRetryWaitRemovesIndexAndBlocksSweep(t *testing.T) {
	ctx := context.Background()
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	pool, _, prf, src, _ := seedBasicInfra(t, h)

	jobInput := makeDepJob(pool.ID, src.ID, prf.ID, "t1", "cancel-retry", nil)
	jobInput.RetryPolicy = &domain.RetryPolicy{MaxAttempts: 3, InitialDelayMs: new(int64(3000))}
	job, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-cancel-retry", TenantID: "t1"}, jobInput)
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	nextRetryAt := h.clock.Now().UTC().Add(3 * time.Second)
	transitionJobToRetryWait(t, h, job.ID, 1, nextRetryAt)

	cancelled, _, err := h.svc.CancelJob(ctx, MutateOptions{IdempotencyKey: "k-do-cancel"}, job.ID)
	if err != nil {
		t.Fatalf("CancelJob in retry_wait: %v", err)
	}
	if cancelled.State != domain.JobCancelled || cancelled.NextRetryAt != nil {
		t.Fatalf("cancelled job=%+v, want state=cancelled next_retry_at=nil", cancelled)
	}

	h.clock.Advance(10 * time.Second)
	report, err := h.svc.SweepDueRetries(ctx, 10)
	if err != nil {
		t.Fatalf("SweepDueRetries after cancel: %v", err)
	}
	if report.Dispatched != 0 || report.Scanned != 0 {
		t.Fatalf("sweep after cancel=%+v, want zero", report)
	}
}

func TestSweepDueRetriesPrunesStaleAndSkipsFutureEntries(t *testing.T) {
	ctx := context.Background()
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	pool, _, prf, src, _ := seedBasicInfra(t, h)

	// 1. Missing job ID in retry index should be pruned.
	missingID := domain.DeterministicEntityID(domain.KindJob, "missing-retry-job")
	if err := h.store.EnqueueJobRetry(ctx, missingID, h.clock.Now().UTC().Add(-time.Second)); err != nil {
		t.Fatalf("EnqueueJobRetry missing: %v", err)
	}

	// 2. Non-retry_wait job in retry index should be pruned.
	staleJob, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-stale-retry", TenantID: "t1"},
		makeDepJob(pool.ID, src.ID, prf.ID, "t1", "stale-retry", nil))
	if err != nil {
		t.Fatalf("CreateJob stale: %v", err)
	}
	if err := h.store.EnqueueJobRetry(ctx, staleJob.ID, h.clock.Now().UTC().Add(-time.Second)); err != nil {
		t.Fatalf("EnqueueJobRetry stale: %v", err)
	}

	// 3. retry_wait job whose true next_retry_at is in the future (stale earlier score) should be skipped and re-indexed.
	futureInput := makeDepJob(pool.ID, src.ID, prf.ID, "t1", "future-retry", nil)
	futureInput.RetryPolicy = &domain.RetryPolicy{MaxAttempts: 3, InitialDelayMs: new(int64(5000))}
	futureJob, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-future-retry", TenantID: "t1"}, futureInput)
	if err != nil {
		t.Fatalf("CreateJob future: %v", err)
	}
	futureAt := h.clock.Now().UTC().Add(30 * time.Second)
	transitionJobToRetryWait(t, h, futureJob.ID, 1, futureAt)
	// Overwrite index score with an earlier due timestamp to exercise the re-index guard.
	if err := h.store.EnqueueJobRetry(ctx, futureJob.ID, h.clock.Now().UTC().Add(-time.Second)); err != nil {
		t.Fatalf("EnqueueJobRetry stale score: %v", err)
	}

	// limit=0 exercises the DefaultPageLimit fallback.
	report, err := h.svc.SweepDueRetries(ctx, 0)
	if err != nil {
		t.Fatalf("SweepDueRetries: %v", err)
	}
	if report.Scanned != 3 || report.Pruned != 2 || report.Skipped != 1 || report.Dispatched != 0 || report.Errors != 0 {
		t.Fatalf("unexpected sweep report=%+v, want scanned=3 pruned=2 skipped=1 dispatched=0 errors=0", report)
	}

	// Subsequent sweep at the same clock must see 0 due IDs (missing & stale pruned, future re-indexed to +30s).
	second, err := h.svc.SweepDueRetries(ctx, 10)
	if err != nil {
		t.Fatalf("second SweepDueRetries: %v", err)
	}
	if second.Scanned != 0 {
		t.Fatalf("second sweep scanned=%d, want 0", second.Scanned)
	}
}
