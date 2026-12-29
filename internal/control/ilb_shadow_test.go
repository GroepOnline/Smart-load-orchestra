package control

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

func seedShadowPlacementFixture(t *testing.T, h *testControlHarness) (domain.Job, domain.ExecutionProfile) {
	t.Helper()
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	pool, _, prf, src, _ := seedBasicInfra(t, h)
	now := h.svc.nowUTC()
	job := domain.Job{
		Envelope: domain.Envelope{
			ID:            "job_01KE5Q8600YP1F1M7WM20HANKA",
			SchemaVersion: domain.SchemaV1,
			Revision:      1,
			CreatedAt:     now,
			UpdatedAt:     now,
		},
		TenantID:       "tenant-1",
		PoolID:         pool.ID,
		SourceID:       src.ID,
		ProfileID:      prf.ID,
		Priority:       1,
		TrustTier:      "trusted",
		HandoffMode:    domain.HandoffJITEphemeral,
		EstimatedUnits: 10,
		IdempotencyKey: "idem-shadow-1",
		State:          domain.JobQueued,
	}
	return job, prf
}

func TestILBShadowStageDryRunPromoteRollbackAndRace(t *testing.T) {
	t.Parallel()
	h := newTestControlHarness(t)
	ctx := context.Background()
	job, prf := seedShadowPlacementFixture(t, h)

	// Initial status check.
	st, rev, err := h.svc.GetILBPolicyStatus(ctx)
	if err != nil || rev != 1 || st.Shadow != nil {
		t.Fatalf("GetILBPolicyStatus rev=%d st=%+v err=%v", rev, st, err)
	}

	cand := h.svc.scheduler.activePolicy()
	cand.Weights.Latency = 4.0
	cand.UCB1Mu = 0.25

	// Dry-run staging must not mutate store or active shadow scheduler.
	drySt, dryRev, err := h.svc.StageShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)},
		DryRun:       true,
	}, cand)
	if err != nil || dryRev != 2 || drySt.Shadow == nil {
		t.Fatalf("DryRun StageShadowILBPolicy rev=%d st=%+v err=%v", dryRev, drySt, err)
	}
	afterDry, revAfterDry, err := h.svc.GetILBPolicyStatus(ctx)
	if err != nil || revAfterDry != 1 || afterDry.Shadow != nil {
		t.Fatalf("DryRun mutated state: rev=%d shadow=%v err=%v", revAfterDry, afterDry.Shadow, err)
	}

	// Stage candidate policy with If-Match CAS.
	staged, rev, err := h.svc.StageShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)},
	}, cand)
	if err != nil || rev != 2 || staged.Shadow == nil {
		t.Fatalf("StageShadowILBPolicy rev=%d st=%+v err=%v", rev, staged, err)
	}

	// Promote before any shadow evaluations must fail closed.
	if _, _, err := h.svc.PromoteShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: ptrStr(`"rev-2"`)},
	}, ILBPromotionGate{MinEvaluations: 1}); err == nil {
		t.Fatal("expected promote to fail before minimum evaluations")
	}

	// Run concurrent placeJob calls under -race while shadow is active.
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			dec, pErr := h.svc.placeJob(ctx, job, prf)
			if pErr != nil || dec.Chosen.SystemID == "" {
				t.Errorf("placeJob failed: dec=%+v err=%v", dec, pErr)
			}
		}()
	}
	wg.Wait()

	afterEval, _, err := h.svc.GetILBPolicyStatus(ctx)
	if err != nil {
		t.Fatalf("GetILBPolicyStatus: %v", err)
	}
	if afterEval.ShadowMetrics.Evaluations < 8 {
		t.Fatalf("expected >= 8 shadow evaluations, got %+v", afterEval.ShadowMetrics)
	}
	if afterEval.ShadowMetrics.SafetyViolations != 0 {
		t.Fatalf("unexpected shadow safety violations: %+v", afterEval.ShadowMetrics)
	}

	// Promote shadow atomically to active.
	promoted, rev, err := h.svc.PromoteShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: ptrStr(`"rev-2"`)},
	}, ILBPromotionGate{MinEvaluations: 8})
	if err != nil || rev != 3 || promoted.Shadow != nil || promoted.Previous == nil {
		t.Fatalf("PromoteShadowILBPolicy rev=%d st=%+v err=%v", rev, promoted, err)
	}
	if promoted.Active.Weights.Latency != 4.0 {
		t.Fatalf("expected promoted active latency weight 4.0, got %v", promoted.Active.Weights.Latency)
	}

	// Rollback atomically to previous policy without restart.
	rolled, rev, err := h.svc.RollbackILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: ptrStr(`"rev-3"`)},
	})
	if err != nil || rev != 4 {
		t.Fatalf("RollbackILBPolicy rev=%d err=%v", rev, err)
	}
	if rolled.Active.Weights.Latency == 4.0 {
		t.Fatalf("expected rollback to restore original latency weight, got %v", rolled.Active.Weights.Latency)
	}
}

func TestShadowPanicErrorAndLatencySpikeFailClosed(t *testing.T) {
	t.Parallel()
	h := newTestControlHarness(t)
	ctx := context.Background()
	job, prf := seedShadowPlacementFixture(t, h)

	cand := h.svc.scheduler.activePolicy()
	cand.Weights.Cost = 1.25
	if _, _, err := h.svc.StageShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)},
	}, cand); err != nil {
		t.Fatalf("StageShadowILBPolicy: %v", err)
	}

	// 1. Inject panic in shadow scheduler: live placement must still succeed!
	panicHook := func(_ ilb.Scheduler, _ ilb.ScheduleInput) (ilb.Decision, error) {
		panic("simulated shadow panic")
	}
	h.svc.scheduler.shadowHook.Store(&panicHook)
	dec, err := h.svc.placeJob(ctx, job, prf)
	if err != nil || dec.Chosen.SystemID == "" {
		t.Fatalf("live placement failed during shadow panic: dec=%+v err=%v", dec, err)
	}

	// 2. Inject error in shadow scheduler: live placement must still succeed!
	errHook := func(_ ilb.Scheduler, _ ilb.ScheduleInput) (ilb.Decision, error) {
		return ilb.Decision{}, errors.New("simulated shadow error")
	}
	h.svc.scheduler.shadowHook.Store(&errHook)
	dec, err = h.svc.placeJob(ctx, job, prf)
	if err != nil || dec.Chosen.SystemID == "" {
		t.Fatalf("live placement failed during shadow error: dec=%+v err=%v", dec, err)
	}

	// 3. Inject latency spike: live placement must still succeed!
	h.svc.scheduler.latencySpikeThreshold.Store(int64(time.Nanosecond))
	slowHook := func(sched ilb.Scheduler, in ilb.ScheduleInput) (ilb.Decision, error) {
		time.Sleep(time.Millisecond)
		return sched.Schedule(in)
	}
	h.svc.scheduler.shadowHook.Store(&slowHook)
	dec, err = h.svc.placeJob(ctx, job, prf)
	if err != nil || dec.Chosen.SystemID == "" {
		t.Fatalf("live placement failed during shadow latency spike: dec=%+v err=%v", dec, err)
	}

	m := h.svc.scheduler.shadowMetrics()
	if m.Panics != 1 || m.Errors != 1 || m.LatencySpikes == 0 {
		t.Fatalf("expected panic=1, error=1, latencySpikes>0, got %+v", m)
	}

	// Promotion must be blocked when panics/errors/spikes occurred.
	if _, _, err := h.svc.PromoteShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: ptrStr(`"rev-2"`)},
	}, ILBPromotionGate{MinEvaluations: 1}); err == nil {
		t.Fatal("expected promotion to be rejected after shadow panics/errors")
	}
}
