package control

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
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

func TestSweepDueRetriesRestoresBacklogOnDispatchError(t *testing.T) {
	ctx := context.Background()
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	pool, _, prf, src, _ := seedBasicInfra(t, h)

	jobInput := makeDepJob(pool.ID, src.ID, prf.ID, "t1", "dispatch-err-retry", nil)
	jobInput.RetryPolicy = &domain.RetryPolicy{MaxAttempts: 3, InitialDelayMs: new(int64(1000))}
	job, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-dispatch-err", TenantID: "t1"}, jobInput)
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	nextRetryAt := h.clock.Now().UTC().Add(time.Second)
	transitionJobToRetryWait(t, h, job.ID, 1, nextRetryAt)
	h.clock.Advance(2 * time.Second)

	// Inject a non-saturation dispatch failure (nil Attempts store).
	savedAttempts := h.svc.deps.Attempts
	h.svc.deps.Attempts = nil
	report, err := h.svc.SweepDueRetries(ctx, 10)
	h.svc.deps.Attempts = savedAttempts
	if err != nil {
		t.Fatalf("SweepDueRetries: %v", err)
	}
	if report.Errors != 1 || report.Dispatched != 0 {
		t.Fatalf("sweep report=%+v, want errors=1 dispatched=0", report)
	}

	// Job must be in queued state AND discoverable in the pool backlog.
	got, _, err := h.svc.GetJob(ctx, job.ID)
	if err != nil {
		t.Fatalf("GetJob: %v", err)
	}
	if got.State != domain.JobQueued {
		t.Fatalf("job state=%s, want queued", got.State)
	}
	entries, err := h.store.ListPoolBacklogCandidates(ctx, pool.ID, 10, 10)
	if err != nil {
		t.Fatalf("ListPoolBacklogCandidates: %v", err)
	}
	found := false
	for _, e := range entries {
		if e.JobID == job.ID {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("expected job %q to be restored to pool backlog after non-saturation dispatch error, entries=%+v", job.ID, entries)
	}
}

type countingFallbackEntityStore struct {
	domain.EntityStore
	attemptLoads int
}

func (c *countingFallbackEntityStore) Load(ctx context.Context, kind domain.EntityKind, id string) (json.RawMessage, int64, error) {
	if kind == domain.KindAttempt {
		c.attemptLoads++
		return nil, 0, redisstore.ErrNotFound
	}
	return c.EntityStore.Load(ctx, kind, id)
}

func TestPopulateJobLatestAttemptIDFallbackIsO1(t *testing.T) {
	ctx := context.Background()
	h := newTestControlHarness(t)
	counting := &countingFallbackEntityStore{EntityStore: h.store}
	h.svc.deps.Entities = counting

	job := domain.Job{
		ID:           domain.DeterministicEntityID(domain.KindJob, "o1-fallback-job"),
		State:        domain.JobQueued,
		AttemptCount: 8,
	}
	if err := h.svc.populateJobLatestAttemptID(ctx, &job); err != nil {
		t.Fatalf("populateJobLatestAttemptID queued: %v", err)
	}
	if counting.attemptLoads > 2 {
		t.Fatalf("queued fallback issued %d attempt loads for AttemptCount=8, want <= 2", counting.attemptLoads)
	}

	counting.attemptLoads = 0
	job.State = domain.JobRetryWait
	if err := h.svc.populateJobLatestAttemptID(ctx, &job); err != nil {
		t.Fatalf("populateJobLatestAttemptID retry_wait: %v", err)
	}
	if counting.attemptLoads != 1 {
		t.Fatalf("retry_wait fallback issued %d attempt loads for AttemptCount=8, want 1", counting.attemptLoads)
	}
}

type flakyRetryAuxStore struct {
	AuxStore
	failRemove     bool
	failEnqueue    bool
	failBacklog    bool
	failSaveOnCall int
	saveCalls      int
}

func (f *flakyRetryAuxStore) SaveJobAdmission(ctx context.Context, payload json.RawMessage, ifMatch int64, tenantID, oldClass, newClass string) (int64, error) {
	f.saveCalls++
	if f.failSaveOnCall > 0 && f.saveCalls == f.failSaveOnCall {
		return 0, errors.New("injected save job admission error")
	}
	return f.AuxStore.SaveJobAdmission(ctx, payload, ifMatch, tenantID, oldClass, newClass)
}

func (f *flakyRetryAuxStore) RemoveJobRetry(ctx context.Context, jobID string) error {
	if f.failRemove {
		return errors.New("injected remove retry error")
	}
	return f.AuxStore.RemoveJobRetry(ctx, jobID)
}

func (f *flakyRetryAuxStore) EnqueueJobRetry(ctx context.Context, jobID string, nextRetryAt time.Time) error {
	if f.failEnqueue {
		return errors.New("injected enqueue retry error")
	}
	return f.AuxStore.EnqueueJobRetry(ctx, jobID, nextRetryAt)
}

func (f *flakyRetryAuxStore) EnqueuePoolBacklog(ctx context.Context, poolID, jobID, tenantID string, priority int64, frontOfTier bool) (bool, error) {
	if f.failBacklog {
		return false, errors.New("injected pool backlog enqueue error")
	}
	return f.AuxStore.EnqueuePoolBacklog(ctx, poolID, jobID, tenantID, priority, frontOfTier)
}

func TestSweepDueRetriesHandlesIndexErrorsAndSaturationDeferral(t *testing.T) {
	ctx := context.Background()
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	pool, sys1, prf, src, _ := seedBasicInfra(t, h)

	// Seed: missing ID, stale non-retry_wait job, future retry_wait job, and due retry_wait job.
	missingID := domain.DeterministicEntityID(domain.KindJob, "missing-err-job")
	if err := h.store.EnqueueJobRetry(ctx, missingID, h.clock.Now().UTC().Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	staleJob, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-stale-err", TenantID: "t1"},
		makeDepJob(pool.ID, src.ID, prf.ID, "t1", "stale-err", nil))
	if err != nil {
		t.Fatal(err)
	}
	if err := h.store.EnqueueJobRetry(ctx, staleJob.ID, h.clock.Now().UTC().Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	futureIn := makeDepJob(pool.ID, src.ID, prf.ID, "t1", "future-err", nil)
	futureIn.RetryPolicy = &domain.RetryPolicy{MaxAttempts: 3, InitialDelayMs: new(int64(5000))}
	futureJob, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-future-err", TenantID: "t1"}, futureIn)
	if err != nil {
		t.Fatal(err)
	}
	transitionJobToRetryWait(t, h, futureJob.ID, 1, h.clock.Now().UTC().Add(30*time.Second))
	if err := h.store.EnqueueJobRetry(ctx, futureJob.ID, h.clock.Now().UTC().Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	dueIn := makeDepJob(pool.ID, src.ID, prf.ID, "t1", "due-remove-err", nil)
	dueIn.RetryPolicy = &domain.RetryPolicy{MaxAttempts: 3, InitialDelayMs: new(int64(1000))}
	dueJob, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-due-remove-err", TenantID: "t1"}, dueIn)
	if err != nil {
		t.Fatal(err)
	}
	transitionJobToRetryWait(t, h, dueJob.ID, 1, h.clock.Now().UTC().Add(-time.Second))

	// Inject RemoveJobRetry + EnqueueJobRetry errors; claimed dueJob must still dispatch.
	savedAux := h.svc.deps.Aux
	h.svc.deps.Aux = &flakyRetryAuxStore{AuxStore: savedAux, failRemove: true, failEnqueue: true}
	report, err := h.svc.SweepDueRetries(ctx, 10)
	h.svc.deps.Aux = savedAux
	if err != nil {
		t.Fatalf("SweepDueRetries with flaky aux: %v", err)
	}
	if report.Dispatched != 1 || report.Pruned != 2 || report.Skipped != 1 || report.Errors != 0 {
		t.Fatalf("flaky aux sweep report=%+v, want dispatched=1 pruned=2 skipped=1 errors=0", report)
	}

	// Clean up stale entries, create satJob, saturate sys1 at capacity, and verify saturation deferral.
	if _, err := h.svc.SweepDueRetries(ctx, 10); err != nil {
		t.Fatal(err)
	}
	satIn := makeDepJob(pool.ID, src.ID, prf.ID, "t1", "sat-retry", nil)
	satIn.RetryPolicy = &domain.RetryPolicy{MaxAttempts: 3, InitialDelayMs: new(int64(1000))}
	satJob, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-sat-retry", TenantID: "t1"}, satIn)
	if err != nil {
		t.Fatal(err)
	}
	transitionJobToRetryWait(t, h, satJob.ID, 1, h.clock.Now().UTC().Add(-time.Second))
	sysCur, sysRev, err := h.svc.GetSystem(ctx, sys1.ID)
	if err != nil {
		t.Fatal(err)
	}
	sysCur.MaxConcurrency = 1
	etag := domain.ETag(sysRev)
	if _, _, err := h.svc.PutSystem(ctx, sys1.ID, MutateOptions{Precondition: Precondition{IfMatch: &etag}}, sysCur); err != nil {
		t.Fatal(err)
	}
	// Saturate sys1's single concurrency slot before sweeping satJob.
	if _, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-sat-filler", TenantID: "t1"},
		makeDepJob(pool.ID, src.ID, prf.ID, "t1", "sat-filler", nil)); err != nil {
		t.Fatal(err)
	}
	satReport, err := h.svc.SweepDueRetries(ctx, 10)
	if err != nil {
		t.Fatalf("SweepDueRetries saturated: %v", err)
	}
	if satReport.Deferred != 1 || satReport.Errors != 0 {
		t.Fatalf("expected saturated sweep to defer, got %+v", satReport)
	}
}

func TestSweepDueRetriesDefersToBacklogWhenDispatchDeclined(t *testing.T) {
	ctx := context.Background()
	h := newTestControlHarness(t)
	pol := seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	pool, _, prf, src, _ := seedBasicInfra(t, h)

	jobInput := makeDepJob(pool.ID, src.ID, prf.ID, "t1", "shadow-declined-retry", nil)
	jobInput.RetryPolicy = &domain.RetryPolicy{MaxAttempts: 3, InitialDelayMs: new(int64(1000))}
	job, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-shadow-declined", TenantID: "t1"}, jobInput)
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}

	// Transition to retry_wait with non-ephemeral handoff mode under shadow dispatch policy,
	// so dispatchAcceptedJobForAttempt returns (false, nil).
	nextRetryAt := h.clock.Now().UTC().Add(time.Second)
	cur, rev, err := h.svc.GetJob(ctx, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	cur.State = domain.JobRetryWait
	cur.HandoffMode = domain.HandoffExternalCI
	cur.AttemptCount = 1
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
	pol.DispatchMode = domain.DispatchShadow
	polETag := domain.ETag(pol.Revision)
	if _, _, err := h.svc.PutPlatformPolicy(ctx, MutateOptions{Precondition: Precondition{IfMatch: &polETag}}, pol); err != nil {
		t.Fatalf("PutPlatformPolicy shadow: %v", err)
	}
	h.clock.Advance(2 * time.Second)

	report, err := h.svc.SweepDueRetries(ctx, 10)
	if err != nil {
		t.Fatalf("SweepDueRetries: %v", err)
	}
	if report.Dispatched != 0 || report.Deferred != 1 || report.Errors != 0 {
		t.Fatalf("sweep report=%+v, want dispatched=0 deferred=1 errors=0", report)
	}
	if _, _, err := getEntity[domain.Attempt](ctx, h.svc, domain.KindAttempt, dispatchAttemptID(job.ID, 2)); err == nil {
		t.Fatal("expected no attempt 2 created when dispatch is declined")
	}
	got, _, err := h.svc.GetJob(ctx, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != domain.JobQueued {
		t.Fatalf("job state=%s, want queued", got.State)
	}
	entries, err := h.store.ListPoolBacklogCandidates(ctx, pool.ID, 10, 10)
	if err != nil {
		t.Fatalf("ListPoolBacklogCandidates: %v", err)
	}
	found := false
	for _, e := range entries {
		if e.JobID == job.ID {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("expected declined retry job %q to be enqueued in pool backlog, entries=%+v", job.ID, entries)
	}
}

func TestSweepDueRetriesRollsBackToRetryWaitWhenBacklogRestoreFails(t *testing.T) {
	ctx := context.Background()
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	pool, _, prf, src, _ := seedBasicInfra(t, h)

	jobInput := makeDepJob(pool.ID, src.ID, prf.ID, "t1", "backlog-fail-retry", nil)
	jobInput.RetryPolicy = &domain.RetryPolicy{MaxAttempts: 3, InitialDelayMs: new(int64(1000))}
	job, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-backlog-fail", TenantID: "t1"}, jobInput)
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	nextRetryAt := h.clock.Now().UTC().Add(time.Second)
	transitionJobToRetryWait(t, h, job.ID, 1, nextRetryAt)
	h.clock.Advance(2 * time.Second)

	// Inject both a dispatch error and a pool backlog enqueue failure.
	savedAttempts := h.svc.deps.Attempts
	savedAux := h.svc.deps.Aux
	h.svc.deps.Attempts = nil
	h.svc.deps.Aux = &flakyRetryAuxStore{AuxStore: savedAux, failBacklog: true}
	report, err := h.svc.SweepDueRetries(ctx, 10)
	h.svc.deps.Attempts = savedAttempts
	h.svc.deps.Aux = savedAux
	if err != nil {
		t.Fatalf("SweepDueRetries: %v", err)
	}
	if report.Errors != 1 || report.Dispatched != 0 {
		t.Fatalf("sweep report=%+v, want errors=1 dispatched=0", report)
	}

	// Job must be rolled back to retry_wait and remain indexed for the next sweep.
	got, _, err := h.svc.GetJob(ctx, job.ID)
	if err != nil {
		t.Fatalf("GetJob: %v", err)
	}
	if got.State != domain.JobRetryWait || got.NextRetryAt == nil {
		t.Fatalf("expected rollback to retry_wait, got state=%s next_retry_at=%v", got.State, got.NextRetryAt)
	}
	due, err := h.store.ListDueJobRetryIDs(ctx, h.clock.Now().UTC(), 10)
	if err != nil {
		t.Fatalf("ListDueJobRetryIDs: %v", err)
	}
	if len(due) != 1 || due[0] != job.ID {
		t.Fatalf("expected job %q still indexed for retry, got %v", job.ID, due)
	}

	// Once stores recover, the next sweep dispatches attempt 2 cleanly.
	recovered, err := h.svc.SweepDueRetries(ctx, 10)
	if err != nil {
		t.Fatalf("recovery SweepDueRetries: %v", err)
	}
	if recovered.Dispatched != 1 || recovered.Errors != 0 {
		t.Fatalf("recovery sweep report=%+v, want dispatched=1 errors=0", recovered)
	}
}

func TestDispatchTraceIDForAttemptAndGenerationDistinctPerAttempt(t *testing.T) {
	ctx := context.Background()
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	pool, sys1, prf, src, _ := seedBasicInfra(t, h)

	jobInput := makeDepJob(pool.ID, src.ID, prf.ID, "t1", "gen-retry-trace", nil)
	jobInput.RetryPolicy = &domain.RetryPolicy{MaxAttempts: 3, InitialDelayMs: new(int64(1000))}
	job, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-gen-retry-trace", TenantID: "t1"}, jobInput)
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}

	const gen = int64(2)
	traceGen1 := dispatchTraceIDForAttemptAndGeneration(job.ID, 1, gen)
	if traceGen1 != dispatchTraceIDForGeneration(job.ID, gen) {
		t.Fatalf("attempt 1 trace=%q, want backward-compatible generation trace %q", traceGen1, dispatchTraceIDForGeneration(job.ID, gen))
	}
	traceGen2 := dispatchTraceIDForAttemptAndGeneration(job.ID, 2, gen)
	if traceGen2 == traceGen1 {
		t.Fatalf("attempt 2 trace %q must differ from attempt 1 trace %q within generation %d", traceGen2, traceGen1, gen)
	}

	pol, err := h.svc.admissionPolicy(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Dispatch attempt 1 under generation 2 -> places on sys1.
	if ok, err := h.svc.dispatchAcceptedJobForGeneration(ctx, job, pol, nil, gen, nil); err != nil || !ok {
		t.Fatalf("dispatch attempt 1 gen %d: ok=%v err=%v", gen, ok, err)
	}

	// Mark sys1 unhealthy and add healthy sys2, then dispatch attempt 2 under the same generation.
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

	jobAttempt2 := job
	jobAttempt2.AttemptCount = 1
	if ok, err := h.svc.dispatchAcceptedJobForGeneration(ctx, jobAttempt2, pol, nil, gen, nil); err != nil || !ok {
		t.Fatalf("dispatch attempt 2 gen %d: ok=%v err=%v", gen, ok, err)
	}
	att2ID, err := dispatchAttemptIDForAttemptAndGeneration(job.ID, 2, gen)
	if err != nil {
		t.Fatal(err)
	}
	att2, _, err := getEntity[domain.Attempt](ctx, h.svc, domain.KindAttempt, att2ID)
	if err != nil {
		t.Fatalf("load attempt 2: %v", err)
	}
	if att2.SystemID != sys2.ID {
		t.Fatalf("attempt 2 placed on %q, want healthy runner %q (must not reuse attempt 1 trace)", att2.SystemID, sys2.ID)
	}
}

func TestSweepOneDueRetryJobStaleSnapshotDoesNotPruneRolledBackRetryWait(t *testing.T) {
	ctx := context.Background()
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	pool, _, prf, src, _ := seedBasicInfra(t, h)

	jobInput := makeDepJob(pool.ID, src.ID, prf.ID, "t1", "stale-prune-retry", nil)
	jobInput.RetryPolicy = &domain.RetryPolicy{MaxAttempts: 3, InitialDelayMs: new(int64(1000))}
	job, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-stale-prune", TenantID: "t1"}, jobInput)
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	nextRetryAt := h.clock.Now().UTC().Add(time.Second)
	transitionJobToRetryWait(t, h, job.ID, 1, nextRetryAt)
	h.clock.Advance(2 * time.Second)

	// Simulate an overlapping sweep holding a stale queued snapshot after
	// rollbackQueuedRetryToWait restored the live job to retry_wait and re-indexed it.
	pol, err := h.svc.admissionPolicy(ctx)
	if err != nil {
		t.Fatal(err)
	}
	staleQueued := job
	staleQueued.State = domain.JobQueued
	var staleReport RetrySweepReport
	h.svc.sweepOneDueRetryJob(ctx, staleQueued, staleQueued.Revision, pol, h.clock.Now().UTC(), &staleReport)

	due, err := h.store.ListDueJobRetryIDs(ctx, h.clock.Now().UTC(), 10)
	if err != nil {
		t.Fatalf("ListDueJobRetryIDs: %v", err)
	}
	if len(due) != 1 || due[0] != job.ID {
		t.Fatalf("stale sweep pruned rolled-back retry_wait job %q; due=%v", job.ID, due)
	}
}
