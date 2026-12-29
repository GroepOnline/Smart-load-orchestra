package control

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

func candidateILBPolicy(base ilb.PolicyConfig) ilb.PolicyConfig {
	cand := base
	cand.Weights.Latency = base.Weights.Latency + 1.0
	cand.Weights.Pressure = base.Weights.Pressure + 0.5
	return cand
}

func TestILBShadowStageDryRunPromoteAndRollback(t *testing.T) {
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	ctx := context.Background()

	status0, rev0, err := h.svc.GetILBPolicyStatus(ctx)
	if err != nil {
		t.Fatalf("GetILBPolicyStatus: %v", err)
	}
	if rev0 != 1 || status0.HasShadow || status0.HasPrevious {
		t.Fatalf("unexpected initial status: rev=%d %+v", rev0, status0)
	}

	cand := candidateILBPolicy(status0.ActivePolicy)

	// Dry-run staging must not mutate active/shadow state or PlatformPolicy revision.
	dryStatus, dryRev, err := h.svc.StageShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)},
		DryRun:       true,
	}, StageShadowILBPolicyRequest{Policy: cand, MinObservations: 1, MinObservationWindowS: 5})
	if err != nil {
		t.Fatalf("DryRun StageShadowILBPolicy: %v", err)
	}
	if dryRev != 2 || !dryStatus.HasShadow {
		t.Fatalf("unexpected dry-run status: rev=%d %+v", dryRev, dryStatus)
	}
	afterDry, revAfterDry, err := h.svc.GetILBPolicyStatus(ctx)
	if err != nil || revAfterDry != 1 || afterDry.HasShadow {
		t.Fatalf("dry-run mutated state: rev=%d status=%+v err=%v", revAfterDry, afterDry, err)
	}

	// Stale If-Match must fail with 412.
	if _, _, err := h.svc.StageShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: ptrStr(`"rev-99"`)},
	}, StageShadowILBPolicyRequest{Policy: cand}); err == nil {
		t.Fatal("expected precondition failure for stale If-Match")
	}

	// Stage shadow for real with min observations=1 and min window=10s.
	staged, rev2, err := h.svc.StageShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)},
	}, StageShadowILBPolicyRequest{Policy: cand, MinObservations: 1, MinObservationWindowS: 10})
	if err != nil {
		t.Fatalf("StageShadowILBPolicy: %v", err)
	}
	if rev2 != 2 || !staged.HasShadow || staged.ShadowStats == nil || staged.ShadowStats.ReadyToPromote {
		t.Fatalf("unexpected staged status: rev=%d %+v", rev2, staged)
	}

	// Promotion must fail-closed before minimum observations and window pass.
	if _, _, err := h.svc.PromoteShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: ptrStr(`"rev-2"`)},
	}, PromoteShadowILBPolicyRequest{}); err == nil {
		t.Fatal("expected promotion gate rejection before observations/window")
	}

	// Simulate one side-by-side shadow evaluation without altering live decision.
	in := ilb.ScheduleInput{
		Job: ilb.JobInput{
			ID:                "job_shadow_1",
			PoolID:            "polp_1",
			SourceClass:       "webhook",
			HandoffMode:       ilb.HandoffJITEphemeral,
			RequiredIsolation: "container",
			Resources:         ilb.Resources{CPUMillis: 1000, MemoryBytes: 1 << 30},
			EstimatedUnits:    10,
		},
		Rule: ilb.RuleInput{AllowedIsolation: []string{"container"}},
		Pool: ilb.PoolInput{ID: "polp_1", Tiers: []ilb.PoolTier{{Tier: 1, Placement: ilb.PlacementSpread}}},
		Systems: []ilb.SystemInput{
			{
				ID:                 "sys_1",
				PoolID:             "polp_1",
				Tier:               1,
				Status:             ilb.StatusOnline,
				Resources:          ilb.Resources{CPUMillis: 8000, MemoryBytes: 16 << 30},
				MaxConcurrency:     4,
				SupportedIsolation: []string{"container"},
				HandoffModes:       []string{ilb.HandoffJITEphemeral},
				PSI:                ilb.PSI{CPUAvg10: 10_000_000, MemoryAvg10: 20_000_000, IOAvg10: 5_000_000, AsOfMs: 1_000},
			},
		},
		NowMs: 1_000,
	}
	st := h.svc.ilbState.Load()
	liveDec, liveErr := st.active.Schedule(in)
	if liveErr != nil {
		t.Fatalf("live Schedule: %v", liveErr)
	}
	h.svc.evaluateShadow(ctx, st, in, liveDec, liveErr)

	// Still blocked by minimum observation window until clock advances.
	if _, _, err := h.svc.PromoteShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: ptrStr(`"rev-2"`)},
	}, PromoteShadowILBPolicyRequest{}); err == nil {
		t.Fatal("expected promotion gate rejection before observation window elapsed")
	}

	h.clock.Advance(15 * time.Second)
	readyStatus, _, err := h.svc.GetILBPolicyStatus(ctx)
	if err != nil || readyStatus.ShadowStats == nil || !readyStatus.ShadowStats.ReadyToPromote {
		t.Fatalf("expected shadow ready to promote, got %+v err=%v", readyStatus, err)
	}

	// Promote atomically without restarting chef-server.
	promoted, rev3, err := h.svc.PromoteShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: ptrStr(`"rev-2"`)},
	}, PromoteShadowILBPolicyRequest{})
	if err != nil {
		t.Fatalf("PromoteShadowILBPolicy: %v", err)
	}
	if rev3 != 3 || promoted.HasShadow || !promoted.HasPrevious || promoted.ActiveDigest != staged.ShadowDigest {
		t.Fatalf("unexpected promoted status: rev=%d %+v", rev3, promoted)
	}
	if h.svc.activeScheduler().Policy().Weights.Latency != cand.Weights.Latency {
		t.Fatalf("active scheduler did not update atomically")
	}

	// Rollback atomically restores previous active policy.
	rolledBack, rev4, err := h.svc.RollbackILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: ptrStr(`"rev-3"`)},
	})
	if err != nil {
		t.Fatalf("RollbackILBPolicy: %v", err)
	}
	if rev4 != 4 || rolledBack.HasPrevious || rolledBack.ActiveDigest != status0.ActiveDigest {
		t.Fatalf("unexpected rollback status: rev=%d %+v", rev4, rolledBack)
	}
	if h.svc.activeScheduler().Policy().Weights.Latency != status0.ActivePolicy.Weights.Latency {
		t.Fatalf("active scheduler did not roll back atomically")
	}
}

func TestILBShadowSafetyViolationBlocksPromotionAndConcurrentReadsRaceFree(t *testing.T) {
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	ctx := context.Background()

	status0, _, err := h.svc.GetILBPolicyStatus(ctx)
	if err != nil {
		t.Fatalf("GetILBPolicyStatus: %v", err)
	}
	cand := candidateILBPolicy(status0.ActivePolicy)
	if _, _, err := h.svc.StageShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)},
	}, StageShadowILBPolicyRequest{Policy: cand, MinObservations: 1}); err != nil {
		t.Fatalf("StageShadowILBPolicy: %v", err)
	}

	// Concurrent shadow evaluations and status reads must pass -race cleanly.
	var wg sync.WaitGroup
	st := h.svc.ilbState.Load()
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _, _ = h.svc.GetILBPolicyStatus(ctx)
			h.svc.evaluateShadow(ctx, st, ilb.ScheduleInput{
				Job:  ilb.JobInput{ID: "job_err", PoolID: "polp_empty"},
				Pool: ilb.PoolInput{ID: "polp_empty"},
			}, ilb.Decision{}, domain.ErrValidation)
		}()
	}
	wg.Wait()

	// Shadow errors recorded -> promotion must fail closed.
	if _, _, err := h.svc.PromoteShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: ptrStr(`"rev-2"`)},
	}, PromoteShadowILBPolicyRequest{}); err == nil {
		t.Fatal("expected promotion failure when shadow recorded errors")
	}

	// Rollback clears staged shadow even when there is no previous active policy.
	cleared, rev3, err := h.svc.RollbackILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: ptrStr(`"rev-2"`)},
	})
	if err != nil || rev3 != 3 || cleared.HasShadow {
		t.Fatalf("rollback shadow clear failed: rev=%d status=%+v err=%v", rev3, cleared, err)
	}
}
