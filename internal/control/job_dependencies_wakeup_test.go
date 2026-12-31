package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestJobDependenciesIdleTickZeroBatchLoads(t *testing.T) {
	ctx := context.Background()
	h, entSpy, auxSpy := newSpyDepHarness(t)
	poolID, sourceID, profileID := seedDepBenchInfra(t, h)
	seedWaitingDepFanout(t, h, poolID, sourceID, profileID, "idle-reg", 50)

	auxSpy.reset(entSpy)
	for tick := range 3 {
		n, err := h.svc.ReconcileJobDependencies(ctx, 100)
		if err != nil || n != 0 {
			t.Fatalf("tick %d: ReconcileJobDependencies = (%d, %v), want (0, nil)", tick, n, err)
		}
		h.clock.Advance(5 * time.Second)
	}
	if got := auxSpy.loadJobsBatchCalls.Load(); got != 0 {
		t.Fatalf("idle ticks performed %d LoadJobsBatch calls, want 0", got)
	}
	if got := auxSpy.scanWaitingCalls.Load(); got != 0 {
		t.Fatalf("idle ticks performed %d ScanWaitingDependentJobIDs calls, want 0", got)
	}
	if got := auxSpy.listDependentCalls.Load(); got != 0 {
		t.Fatalf("idle ticks performed %d ListDependentJobIDs calls, want 0", got)
	}
	if got := entSpy.policyScans.Load(); got != 0 {
		t.Fatalf("idle ticks performed %d PlatformPolicy scans, want 0", got)
	}
}

func TestJobDependenciesMultiHopCascadeSkipsUnrelatedWaitingJobs(t *testing.T) {
	ctx := context.Background()
	h, entSpy, auxSpy := newSpyDepHarness(t)
	poolID, sourceID, profileID := seedDepBenchInfra(t, h)
	seedWaitingDepFanout(t, h, poolID, sourceID, profileID, "unrelated", 50)

	s1, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-mh-1", TenantID: "t1"},
		makeDepJob(poolID, sourceID, profileID, "t1", "mh-1", nil))
	if err != nil {
		t.Fatalf("create s1: %v", err)
	}
	s2, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-mh-2", TenantID: "t1"},
		makeDepJob(poolID, sourceID, profileID, "t1", "mh-2", []domain.JobDependency{{JobID: s1.ID}}))
	if err != nil {
		t.Fatalf("create s2: %v", err)
	}
	s3, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-mh-3", TenantID: "t1"},
		makeDepJob(poolID, sourceID, profileID, "t1", "mh-3", []domain.JobDependency{{JobID: s2.ID}}))
	if err != nil {
		t.Fatalf("create s3: %v", err)
	}
	s4, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-mh-4", TenantID: "t1"},
		makeDepJob(poolID, sourceID, profileID, "t1", "mh-4", []domain.JobDependency{{JobID: s3.ID}}))
	if err != nil {
		t.Fatalf("create s4: %v", err)
	}

	transitionJobState(t, h, s1.ID, domain.JobFailed)
	auxSpy.reset(entSpy)

	n, err := h.svc.ReconcileJobDependencies(ctx, 100)
	if err != nil || n != 3 {
		t.Fatalf("ReconcileJobDependencies = (%d, %v), want (3, nil)", n, err)
	}
	for _, id := range []string{s2.ID, s3.ID, s4.ID} {
		got, _, err := h.svc.GetJob(ctx, id)
		if err != nil || got.State != domain.JobCancelled {
			t.Fatalf("job %s state = (%q, %v), want cancelled", id, got.State, err)
		}
	}
	if got := auxSpy.scanWaitingCalls.Load(); got != 0 {
		t.Fatalf("cascade scanned waiting index %d times, want 0", got)
	}
	if got := auxSpy.loadJobsBatchIDs.Load(); got > 10 {
		t.Fatalf("cascade loaded %d job IDs (scanned unrelated waiting jobs), want <= 10", got)
	}
	dirty, _, err := h.store.ScanDirtyDependencyUpstreamIDs(ctx, "", 10)
	if err != nil || len(dirty) != 0 {
		t.Fatalf("dirty index after cascade = (%v, %v), want empty", dirty, err)
	}
}

func TestJobDependenciesOutboxFailureRetainsDirtyMarkerForRetry(t *testing.T) {
	ctx := context.Background()
	var outbox *failOnceDepFailedOutbox
	h, _, _ := newSpyDepHarness(t, func(_ *Config, d *Dependencies) {
		outbox = &failOnceDepFailedOutbox{EventOutbox: d.Outbox}
		d.Outbox = outbox
	})
	poolID, sourceID, profileID := seedDepBenchInfra(t, h)

	upstream, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-dirty-up", TenantID: "t1"},
		makeDepJob(poolID, sourceID, profileID, "t1", "dirty-up", nil))
	if err != nil {
		t.Fatalf("create upstream: %v", err)
	}
	child, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-dirty-child", TenantID: "t1"},
		makeDepJob(poolID, sourceID, profileID, "t1", "dirty-child", []domain.JobDependency{{JobID: upstream.ID}}))
	if err != nil {
		t.Fatalf("create child: %v", err)
	}
	grandchild, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-dirty-gc", TenantID: "t1"},
		makeDepJob(poolID, sourceID, profileID, "t1", "dirty-gc", []domain.JobDependency{{JobID: child.ID}}))
	if err != nil {
		t.Fatalf("create grandchild: %v", err)
	}

	transitionJobState(t, h, upstream.ID, domain.JobFailed)
	if _, err := h.svc.ReconcileJobDependencies(ctx, 10); err == nil {
		t.Fatal("first ReconcileJobDependencies succeeded, want injected outbox error")
	}
	if !outbox.failedOnce {
		t.Fatal("expected injected outbox failure")
	}
	dirty, _, err := h.store.ScanDirtyDependencyUpstreamIDs(ctx, "", 10)
	if err != nil || len(dirty) == 0 || dirty[0] != upstream.ID {
		t.Fatalf("dirty index after outbox failure = (%v, %v), want %s retained", dirty, err, upstream.ID)
	}

	// Second tick retries child's job.dependency_failed event and cascades cancellation to grandchild.
	n, err := h.svc.ReconcileJobDependencies(ctx, 10)
	if err != nil || n != 2 {
		t.Fatalf("second ReconcileJobDependencies = (%d, %v), want (2, nil)", n, err)
	}
	gotGC, _, err := h.svc.GetJob(ctx, grandchild.ID)
	if err != nil || gotGC.State != domain.JobCancelled {
		t.Fatalf("grandchild state = (%q, %v), want cancelled", gotGC.State, err)
	}
	dirty, _, err = h.store.ScanDirtyDependencyUpstreamIDs(ctx, "", 10)
	if err != nil || len(dirty) != 0 {
		t.Fatalf("dirty index after retry = (%v, %v), want empty", dirty, err)
	}
	waiting, _, err := h.store.ScanWaitingDependentJobIDs(ctx, "", 10)
	if err != nil || len(waiting) != 0 {
		t.Fatalf("waiting index after retry = (%v, %v), want empty", waiting, err)
	}
}

func TestJobDependenciesSafetySweepConvergesConcurrencyUnblockAndLegacyWaiting(t *testing.T) {
	ctx := context.Background()
	sweepInterval := 30 * time.Second
	h, entSpy, auxSpy := newSpyDepHarness(t, func(cfg *Config, _ *Dependencies) {
		cfg.JobDepsSafetySweepInterval = sweepInterval
		cfg.DefaultPageLimit = 2
		cfg.MaxPageLimit = 2
	})
	poolID, sourceID, profileID := seedDepBenchInfra(t, h)

	// Part 1: Workflow concurrency unblock converges via safety sweep without dirty marker.
	depUp, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-sw-up", TenantID: "t-impact"},
		makeDepJob(poolID, sourceID, profileID, "t-impact", "sw-up", nil))
	if err != nil {
		t.Fatalf("create depUp: %v", err)
	}
	holder := createControlConcurrencyJob(t, h, poolID, sourceID, profileID, "sw-holder", "sw-group", false)
	relImpact := controlConcurrencyImpact(h.clock.Now().UTC(), "sw-group", false)
	relJob := controlImpactJob(poolID, sourceID, profileID, "sw-release", relImpact)
	relJob.TrustTier = depUp.TrustTier
	relJob.DependsOn = []domain.JobDependency{{JobID: depUp.ID}}
	release, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-sw-rel", TenantID: "t-impact"}, relJob)
	if err != nil {
		t.Fatalf("create release: %v", err)
	}

	// Upstream finishes while concurrency holder still blocks release; dirty marker is drained cleanly.
	transitionJobState(t, h, depUp.ID, domain.JobSucceeded)
	n, err := h.svc.ReconcileJobDependencies(ctx, 10)
	if err != nil || n != 0 {
		t.Fatalf("reconcile while concurrency blocked = (%d, %v), want (0, nil)", n, err)
	}
	requireDispatchTraceMissing(t, h, release.ID)
	dirty, _, err := h.store.ScanDirtyDependencyUpstreamIDs(ctx, "", 10)
	if err != nil || len(dirty) != 0 {
		t.Fatalf("dirty index after concurrency-blocked drain = (%v, %v), want empty", dirty, err)
	}

	// Holder finishes (promoting release to concurrency holder), without touching depUp.
	transitionJobState(t, h, holder.ID, domain.JobSucceeded)
	// Before sweep interval elapses, idle tick does not scan waiting index.
	h.clock.Advance(10 * time.Second)
	auxSpy.reset(entSpy)
	if n, err := h.svc.ReconcileJobDependencies(ctx, 10); err != nil || n != 0 {
		t.Fatalf("pre-sweep tick = (%d, %v), want (0, nil)", n, err)
	}
	if auxSpy.scanWaitingCalls.Load() != 0 {
		t.Fatalf("expected 0 waiting scans before sweep interval, got %d", auxSpy.scanWaitingCalls.Load())
	}

	// Advance past sweep interval -> bounded safety sweep scans one page and dispatches release.
	h.clock.Advance(sweepInterval)
	n, err = h.svc.ReconcileJobDependencies(ctx, 10)
	if err != nil || n != 1 {
		t.Fatalf("safety sweep tick = (%d, %v), want (1, nil)", n, err)
	}
	requireDispatchTraceExists(t, h, release.ID)

	// Part 2: Bounded one-page-per-interval cursor sweep for pre-upgrade waiting jobs.
	legacyUp, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-leg-up", TenantID: "t1"},
		makeDepJob(poolID, sourceID, profileID, "t1", "leg-up", nil))
	if err != nil {
		t.Fatalf("create legacyUp: %v", err)
	}
	var legacyChildren []string
	for i := range 4 {
		k := fmt.Sprintf("leg-c-%d", i)
		c, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-" + k, TenantID: "t1"},
			makeDepJob(poolID, sourceID, profileID, "t1", k, []domain.JobDependency{{JobID: legacyUp.ID}}))
		if err != nil {
			t.Fatalf("create legacy child %d: %v", i, err)
		}
		legacyChildren = append(legacyChildren, c.ID)
	}
	// Simulate pre-upgrade terminal transition with no dirty marker by saving directly and clearing dirty.
	curUp, rev, err := h.svc.GetJob(ctx, legacyUp.ID)
	if err != nil {
		t.Fatalf("get legacyUp: %v", err)
	}
	curUp.State = domain.JobSucceeded
	rawUp, _ := json.Marshal(curUp)
	if _, err := h.store.Save(ctx, domain.KindJob, rawUp, rev); err != nil {
		t.Fatalf("raw save legacyUp: %v", err)
	}
	_ = h.store.ClearDirtyDependencyUpstreamIDs(ctx, legacyUp.ID)

	// First sweep scans at most MaxPageLimit (2) waiting jobs.
	h.clock.Advance(sweepInterval)
	auxSpy.reset(entSpy)
	n1, err := h.svc.ReconcileJobDependencies(ctx, 10)
	if err != nil || n1 != 2 {
		t.Fatalf("legacy sweep 1 = (%d, %v), want (2, nil)", n1, err)
	}
	if auxSpy.scanWaitingCalls.Load() != 1 {
		t.Fatalf("legacy sweep 1 waiting scans = %d, want 1", auxSpy.scanWaitingCalls.Load())
	}

	// Second sweep scans the remaining 2 waiting jobs.
	h.clock.Advance(sweepInterval)
	n2, err := h.svc.ReconcileJobDependencies(ctx, 10)
	if err != nil || n2 != 2 {
		t.Fatalf("legacy sweep 2 = (%d, %v), want (2, nil)", n2, err)
	}
	for _, cid := range legacyChildren {
		requireDispatchTraceExists(t, h, cid)
	}
}

func TestJobDependenciesSinglePolicyLoadAndDeleteWakeup(t *testing.T) {
	ctx := context.Background()
	h, entSpy, auxSpy := newSpyDepHarness(t)
	poolID, sourceID, profileID := seedDepBenchInfra(t, h)

	rootID := seedWaitingDepFanout(t, h, poolID, sourceID, profileID, "pol", 10)
	transitionJobState(t, h, rootID, domain.JobSucceeded)
	auxSpy.reset(entSpy)

	n, err := h.svc.ReconcileJobDependencies(ctx, 100)
	if err != nil || n != 10 {
		t.Fatalf("batch ready reconcile = (%d, %v), want (10, nil)", n, err)
	}
	if got := entSpy.policyScans.Load(); got != 1 {
		t.Fatalf("PlatformPolicy scans for 10 ready dispatches = %d, want 1", got)
	}

	// Deleting an upstream job atomically enqueues dirty wakeup and cancels dependent with missing upstream.
	delUp, rev, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-del-up", TenantID: "t1"},
		makeDepJob(poolID, sourceID, profileID, "t1", "del-up", nil))
	if err != nil {
		t.Fatalf("create delUp: %v", err)
	}
	delChild, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-del-child", TenantID: "t1"},
		makeDepJob(poolID, sourceID, profileID, "t1", "del-child", []domain.JobDependency{{JobID: delUp.ID}}))
	if err != nil {
		t.Fatalf("create delChild: %v", err)
	}
	etag := domain.ETag(rev)
	if err := h.svc.DeleteJob(ctx, delUp.ID, MutateOptions{Precondition: Precondition{IfMatch: &etag}}); err != nil {
		t.Fatalf("DeleteJob(delUp): %v", err)
	}
	n, err = h.svc.ReconcileJobDependencies(ctx, 10)
	if err != nil || n != 1 {
		t.Fatalf("reconcile after upstream delete = (%d, %v), want (1, nil)", n, err)
	}
	gotChild, _, err := h.svc.GetJob(ctx, delChild.ID)
	if err != nil || gotChild.State != domain.JobCancelled {
		t.Fatalf("delChild state = (%q, %v), want cancelled", gotChild.State, err)
	}
}

type pruneFailAuxStore struct {
	AuxStore
	failErr error
}

func (p *pruneFailAuxStore) PruneWaitingDependentJob(ctx context.Context, jobID string, upstreamJobIDs []string, force bool) (bool, error) {
	if p.failErr != nil {
		return false, p.failErr
	}
	return p.AuxStore.PruneWaitingDependentJob(ctx, jobID, upstreamJobIDs, force)
}

func TestJobDependenciesCountsDispatchedProgressWhenPruneFails(t *testing.T) {
	ctx := context.Background()
	h := newTestControlHarness(t)
	poolID, sourceID, profileID := seedDepBenchInfra(t, h)
	rootID := seedWaitingDepFanout(t, h, poolID, sourceID, profileID, "prune-fail", 2)
	transitionJobState(t, h, rootID, domain.JobSucceeded)

	pruneWrapper := &pruneFailAuxStore{AuxStore: h.svc.deps.Aux, failErr: errors.New("prune transient error")}
	h.svc.deps.Aux = pruneWrapper

	// With limit=1 and prune failing after the first dispatch, the dispatch MUST still be counted
	// toward processed/limit so the second candidate is not dispatched in the same tick.
	n, err := h.svc.ReconcileJobDependencies(ctx, 1)
	if err == nil {
		t.Fatal("expected prune error, got nil")
	}
	if n != 1 {
		t.Fatalf("processed = %d, want 1 even when follow-up prune fails", n)
	}
	dirty, _, scanErr := h.store.ScanDirtyDependencyUpstreamIDs(ctx, "", 10)
	if scanErr != nil || len(dirty) != 1 || dirty[0] != rootID {
		t.Fatalf("dirty index after prune failure = (%v, %v), want [%s]", dirty, scanErr, rootID)
	}
}
