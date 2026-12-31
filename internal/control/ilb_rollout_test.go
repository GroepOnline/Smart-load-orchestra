package control

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

func newReplicaService(t *testing.T, h *testControlHarness, cfgMut func(*Config)) *Service {
	t.Helper()
	cfg := h.cfg
	cfg.ILBPolicySyncInterval = 25 * time.Millisecond
	cfg.ILBWatchdogInterval = 25 * time.Millisecond
	if cfgMut != nil {
		cfgMut(&cfg)
	}
	svc, err := NewService(cfg, Dependencies{
		Entities:    h.store,
		Aux:         h.store,
		Leases:      h.store,
		Outbox:      h.store,
		Idempotency: h.store,
		Validator:   h.svc.deps.Validator,
		Clock:       h.clock,
		IDs:         h.ids,
		Attempts:    h.store,
	})
	if err != nil {
		t.Fatalf("NewService replica: %v", err)
	}
	return svc
}

func sampleILBScheduleInput(jobID string, cpuPSI int64) ilb.ScheduleInput {
	return ilb.ScheduleInput{
		Job: ilb.JobInput{
			ID:                jobID,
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
				PSI:                ilb.PSI{CPUAvg10: cpuPSI, MemoryAvg10: 20_000_000, IOAvg10: 5_000_000, AsOfMs: 1_000},
			},
		},
		NowMs: 1_000,
	}
}

func TestILBPolicyRestartHydratesDurableState(t *testing.T) {
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	ctx := context.Background()

	st0, _, err := h.svc.GetILBPolicyStatus(ctx)
	if err != nil {
		t.Fatalf("GetILBPolicyStatus: %v", err)
	}
	v2 := candidateILBPolicy(st0.ActivePolicy)
	if _, _, err := h.svc.StageShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-1"`)},
	}, StageShadowILBPolicyRequest{Policy: v2}); err != nil {
		t.Fatalf("StageShadowILBPolicy v2: %v", err)
	}
	promoted, rev3, err := h.svc.PromoteShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-2"`)},
	}, PromoteShadowILBPolicyRequest{})
	if err != nil || rev3 != 3 {
		t.Fatalf("PromoteShadowILBPolicy: rev=%d err=%v", rev3, err)
	}

	v3 := candidateILBPolicy(v2)
	if _, _, err := h.svc.StageShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-3"`)},
	}, StageShadowILBPolicyRequest{Policy: v3, MinObservations: 2}); err != nil {
		t.Fatalf("StageShadowILBPolicy v3: %v", err)
	}
	guardrails := ILBSLOGuardrails{Enabled: true, MaxErrorRatePct: 5, MaxPSIBreaches: 2, SoakWindowSec: 300}
	if _, _, err := h.svc.ConfigureILBCanary(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-4"`)},
	}, ConfigureILBCanaryRequest{CanaryWeightPct: 30, SLOGuardrails: &guardrails}); err != nil {
		t.Fatalf("ConfigureILBCanary: %v", err)
	}

	// Simulate chef-server restart with different static cfg.ILBPolicy.
	restarted := newReplicaService(t, h, func(c *Config) {
		c.ILBPolicy.Weights.Cost = 9.9
	})
	got, rev, err := restarted.GetILBPolicyStatus(ctx)
	if err != nil {
		t.Fatalf("restarted.GetILBPolicyStatus: %v", err)
	}
	if rev != 5 || got.ActiveDigest != promoted.ActiveDigest || !got.HasPrevious || got.PreviousDigest != st0.ActiveDigest {
		t.Fatalf("restarted active/previous mismatch: rev=%d %+v", rev, got)
	}
	if !got.HasShadow || got.ShadowDigest != ilbPolicyDigest(v3) || got.CanaryWeightPct != 30 {
		t.Fatalf("restarted shadow/canary mismatch: %+v", got)
	}
	if !got.SLOGuardrails.Enabled || got.SLOGuardrails.SoakWindowSec != 300 {
		t.Fatalf("restarted guardrails mismatch: %+v", got.SLOGuardrails)
	}
}

func TestILBMultiReplicaSyncPubSubReconcileAndClusterCounters(t *testing.T) {
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	ctx := context.Background()

	replicaA := h.svc
	replicaB := newReplicaService(t, h, nil)

	syncCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go replicaB.RunILBPolicySync(syncCtx)

	// Wait briefly for replicaB Pub/Sub subscription to attach.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && !replicaB.ilbSync.pubsubConnected.Load() {
		time.Sleep(5 * time.Millisecond)
	}

	st0, _, _ := replicaA.GetILBPolicyStatus(ctx)
	cand := candidateILBPolicy(st0.ActivePolicy)
	staged, _, err := replicaA.StageShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-1"`)},
	}, StageShadowILBPolicyRequest{Policy: cand, MinObservations: 2})
	if err != nil {
		t.Fatalf("replicaA StageShadowILBPolicy: %v", err)
	}
	if _, _, err := replicaA.ConfigureILBCanary(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-2"`)},
	}, ConfigureILBCanaryRequest{CanaryWeightPct: 40}); err != nil {
		t.Fatalf("replicaA ConfigureILBCanary: %v", err)
	}

	// Replica B must converge via Pub/Sub without calling GetILBPolicyStatus first.
	deadline = time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		stB := replicaB.ilbState.Load()
		if stB != nil && stB.shadowDigest == staged.ShadowDigest && stB.canaryWeightPct == 40 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if stB := replicaB.ilbState.Load(); stB.shadowDigest != staged.ShadowDigest || stB.canaryWeightPct != 40 {
		t.Fatalf("replicaB did not converge via Pub/Sub: %+v", stB)
	}

	// Record shadow observations on both replicas; counters must aggregate in Valkey.
	in := sampleILBScheduleInput("job_cluster_1", 10_000_000)
	liveDec, liveErr := replicaA.ilbState.Load().active.Schedule(in)
	replicaA.evaluateShadow(ctx, replicaA.ilbState.Load(), in, liveDec, liveErr)
	replicaB.evaluateShadow(ctx, replicaB.ilbState.Load(), in, liveDec, liveErr)

	gotA, revA, err := replicaA.GetILBPolicyStatus(ctx)
	if err != nil {
		t.Fatalf("replicaA GetILBPolicyStatus: %v", err)
	}
	gotB, revB, err := replicaB.GetILBPolicyStatus(ctx)
	if err != nil {
		t.Fatalf("replicaB GetILBPolicyStatus: %v", err)
	}
	if revA != revB || gotA.ShadowDigest != gotB.ShadowDigest || gotA.CanaryWeightPct != gotB.CanaryWeightPct {
		t.Fatalf("replica status diverged: A=(%d,%+v) B=(%d,%+v)", revA, gotA, revB, gotB)
	}
	if gotA.ShadowStats == nil || gotB.ShadowStats == nil || gotA.ShadowStats.Observations != 2 || gotB.ShadowStats.Observations != 2 {
		t.Fatalf("expected cluster-aggregated shadow observations=2 on both replicas, got A=%+v B=%+v", gotA.ShadowStats, gotB.ShadowStats)
	}

	// Disable Pub/Sub and verify periodic reconciliation still converges a fresh replica C.
	h.store.mu.Lock()
	h.store.ilbPubSubDisabled = true
	h.store.mu.Unlock()
	replicaC := newReplicaService(t, h, nil)
	syncCtxC, cancelC := context.WithCancel(ctx)
	defer cancelC()
	go replicaC.RunILBPolicySync(syncCtxC)

	if _, _, err := replicaA.ConfigureILBCanary(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-3"`)},
	}, ConfigureILBCanaryRequest{CanaryWeightPct: 75}); err != nil {
		t.Fatalf("replicaA ConfigureILBCanary 75: %v", err)
	}
	deadline = time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if replicaC.ilbState.Load().canaryWeightPct == 75 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if replicaC.ilbState.Load().canaryWeightPct != 75 {
		t.Fatalf("replicaC did not converge via periodic reconcile, got weight=%d", replicaC.ilbState.Load().canaryWeightPct)
	}
}

func TestILBWeightedCanaryRoutingFailClosedFallbackAndTraceAudit(t *testing.T) {
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	ctx := context.Background()

	st0, _, _ := h.svc.GetILBPolicyStatus(ctx)
	cand := candidateILBPolicy(st0.ActivePolicy)
	staged, _, err := h.svc.StageShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-1"`)},
	}, StageShadowILBPolicyRequest{Policy: cand})
	if err != nil {
		t.Fatalf("StageShadowILBPolicy: %v", err)
	}
	if _, _, err := h.svc.ConfigureILBCanary(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-2"`)},
	}, ConfigureILBCanaryRequest{CanaryWeightPct: 50}); err != nil {
		t.Fatalf("ConfigureILBCanary: %v", err)
	}

	var canaryHits, activeHits int
	for i := range 100 {
		jobID := "job_canary_" + string(rune('a'+(i%26))) + "_" + string(rune('0'+(i/26)))
		res1, err := h.svc.placeJobWithILB(ctx, jobID, sampleILBScheduleInput(jobID, 10_000_000))
		if err != nil {
			t.Fatalf("placeJobWithILB %s: %v", jobID, err)
		}
		res2, err := h.svc.placeJobWithILB(ctx, jobID, sampleILBScheduleInput(jobID, 10_000_000))
		if err != nil || res1.policyRole != res2.policyRole || res1.policyDigest != res2.policyDigest {
			t.Fatalf("non-deterministic canary routing for %s: %+v vs %+v", jobID, res1, res2)
		}
		switch res1.policyRole {
		case ilbPolicyRoleCanary:
			if res1.policyDigest != staged.ShadowDigest {
				t.Fatalf("canary digest=%q want %q", res1.policyDigest, staged.ShadowDigest)
			}
			canaryHits++
		case ilbPolicyRoleActive:
			if res1.policyDigest != st0.ActiveDigest {
				t.Fatalf("active digest=%q want %q", res1.policyDigest, st0.ActiveDigest)
			}
			activeHits++
		default:
			t.Fatalf("unexpected policyRole %q", res1.policyRole)
		}
	}
	if canaryHits == 0 || activeHits == 0 {
		t.Fatalf("expected weighted split between canary and active, got canary=%d active=%d", canaryHits, activeHits)
	}

	// Fail-closed fallback: stage a canary policy with strict PSI limit that fails
	// while active scheduler allows higher PSI; live job must fall back to active.
	strict := st0.ActivePolicy
	strict.PSILimits.CPUAvg10 = 1_000_000
	if _, _, err := h.svc.StageShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-3"`)},
	}, StageShadowILBPolicyRequest{Policy: strict}); err != nil {
		t.Fatalf("StageShadowILBPolicy strict: %v", err)
	}
	if _, _, err := h.svc.ConfigureILBCanary(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-4"`)},
	}, ConfigureILBCanaryRequest{CanaryWeightPct: 100}); err != nil {
		t.Fatalf("ConfigureILBCanary 100: %v", err)
	}
	fallbackRes, err := h.svc.placeJobWithILB(ctx, "job_fallback_1", sampleILBScheduleInput("job_fallback_1", 5_000_000))
	if err != nil {
		t.Fatalf("expected fallback to active scheduler on canary error, got err=%v", err)
	}
	if fallbackRes.policyRole != ilbPolicyRoleActive || fallbackRes.policyDigest != st0.ActiveDigest {
		t.Fatalf("expected active fallback role/digest, got %+v", fallbackRes)
	}
	afterFallback, _, err := h.svc.GetILBPolicyStatus(ctx)
	if err != nil || afterFallback.CanaryStats == nil || afterFallback.CanaryStats.Errors < 1 {
		t.Fatalf("expected canary error counter incremented, got %+v err=%v", afterFallback.CanaryStats, err)
	}
}

func TestILBSLOWatchdogAutoRollbackCanaryAndPostPromotionSoak(t *testing.T) {
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	ctx := context.Background()

	st0, _, _ := h.svc.GetILBPolicyStatus(ctx)
	cand := candidateILBPolicy(st0.ActivePolicy)
	staged, _, err := h.svc.StageShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-1"`)},
	}, StageShadowILBPolicyRequest{Policy: cand})
	if err != nil {
		t.Fatalf("StageShadowILBPolicy: %v", err)
	}
	guardrails := ILBSLOGuardrails{
		Enabled:            true,
		MaxErrorRatePct:    10,
		MaxFailoverRatePct: 20,
		MaxPSIBreaches:     1,
		MinSamples:         1,
		SoakWindowSec:      300,
	}
	if _, _, err := h.svc.ConfigureILBCanary(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-2"`)},
	}, ConfigureILBCanaryRequest{CanaryWeightPct: 50, SLOGuardrails: &guardrails}); err != nil {
		t.Fatalf("ConfigureILBCanary: %v", err)
	}

	// Inject canary PSI breach in Valkey counters -> watchdog must auto-rollback canary via CAS.
	canaryEpoch := h.svc.ilbState.Load().epochs.shadow
	if err := h.store.IncrILBCounters(ctx, staged.ShadowDigest, canaryEpoch, map[string]int64{
		"canary_observations": 2,
		"canary_psi_assigns":  1,
	}); err != nil {
		t.Fatalf("IncrILBCounters: %v", err)
	}
	rolledBack, reason, err := h.svc.EvaluateILBSLOWatchdog(ctx)
	if err != nil || !rolledBack || reason == "" {
		t.Fatalf("expected canary auto-rollback, got rolledBack=%v reason=%q err=%v", rolledBack, reason, err)
	}
	afterCanaryRB, rev4, err := h.svc.GetILBPolicyStatus(ctx)
	if err != nil || rev4 != 4 || afterCanaryRB.HasShadow || afterCanaryRB.CanaryWeightPct != 0 || afterCanaryRB.LastRollbackReason == "" {
		t.Fatalf("unexpected state after canary auto-rollback: rev=%d %+v err=%v", rev4, afterCanaryRB, err)
	}

	// Verify emitted ilb.policy_rolled_back event carries auto_rollback=true and reason.
	foundAutoRollbackEvent := false
	h.store.mu.Lock()
	for _, ev := range h.store.outbox {
		if ev.Type == "ilb.policy_rolled_back" {
			if auto, _ := ev.Data["auto_rollback"].(bool); auto && ev.Data["reason"] == reason {
				foundAutoRollbackEvent = true
			}
		}
	}
	h.store.mu.Unlock()
	if !foundAutoRollbackEvent {
		t.Fatal("expected ilb.policy_rolled_back event with auto_rollback=true and reason")
	}

	// Now stage a clean candidate, promote it, and inject post-promotion soak error breach.
	v2 := candidateILBPolicy(cand)
	if _, _, err := h.svc.StageShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-4"`)},
	}, StageShadowILBPolicyRequest{Policy: v2}); err != nil {
		t.Fatalf("StageShadowILBPolicy v2: %v", err)
	}
	promoted, rev6, err := h.svc.PromoteShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-5"`)},
	}, PromoteShadowILBPolicyRequest{})
	if err != nil || rev6 != 6 {
		t.Fatalf("PromoteShadowILBPolicy v2: rev=%d err=%v", rev6, err)
	}
	activeEpoch := h.svc.ilbState.Load().epochs.active
	if err := h.store.IncrILBCounters(ctx, promoted.ActiveDigest, activeEpoch, map[string]int64{
		"active_observations": 5,
		"active_errors":       2,
	}); err != nil {
		t.Fatalf("IncrILBCounters active soak: %v", err)
	}
	soakRB, soakReason, err := h.svc.EvaluateILBSLOWatchdog(ctx)
	if err != nil || !soakRB || soakReason == "" {
		t.Fatalf("expected post-promotion soak auto-rollback, got rolledBack=%v reason=%q err=%v", soakRB, soakReason, err)
	}
	afterSoakRB, rev7, err := h.svc.GetILBPolicyStatus(ctx)
	if err != nil || rev7 != 7 || afterSoakRB.ActiveDigest != st0.ActiveDigest || afterSoakRB.HasPrevious {
		t.Fatalf("expected rollback to original active policy, got rev=%d %+v err=%v", rev7, afterSoakRB, err)
	}
}

func TestILBCanaryAndGuardrailsPreconditionsAndDryRun(t *testing.T) {
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	ctx := context.Background()

	// Stale If-Match on guardrails must return 412 without mutating state.
	_, _, err := h.svc.UpdateILBSLOGuardrails(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-99"`)},
	}, UpdateILBSLOGuardrailsRequest{SLOGuardrails: ILBSLOGuardrails{Enabled: true, MaxErrorRatePct: 5}})
	if ce, ok := AsControlError(err); !ok || ce.StatusHint != http.StatusPreconditionFailed {
		t.Fatalf("expected 412 on stale If-Match guardrails, got %v", err)
	}

	// Dry-run guardrails must not persist.
	dryStatus, dryRev, err := h.svc.UpdateILBSLOGuardrails(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-1"`)},
		DryRun:       true,
	}, UpdateILBSLOGuardrailsRequest{SLOGuardrails: ILBSLOGuardrails{Enabled: true, MaxErrorRatePct: 5}})
	if err != nil || dryRev != 2 || !dryStatus.SLOGuardrails.Enabled {
		t.Fatalf("unexpected dry-run guardrails: rev=%d %+v err=%v", dryRev, dryStatus, err)
	}
	cur, rev, _ := h.svc.GetILBPolicyStatus(ctx)
	if rev != 1 || cur.SLOGuardrails.Enabled {
		t.Fatalf("dry-run mutated guardrails: rev=%d %+v", rev, cur)
	}

	// Invalid canary weight or enabling canary without shadow must fail.
	if _, _, err := h.svc.ConfigureILBCanary(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-1"`)},
	}, ConfigureILBCanaryRequest{CanaryWeightPct: 101}); err == nil {
		t.Fatal("expected error for canary_weight_pct > 100")
	}
	if _, _, err := h.svc.ConfigureILBCanary(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-1"`)},
	}, ConfigureILBCanaryRequest{CanaryWeightPct: 10}); err == nil {
		t.Fatal("expected conflict when enabling canary without staged shadow")
	}

	// Validate DecisionTrace JSON schema accepts policy_role and policy_digest.
	traceID, err := h.ids.NewEntityID(domain.KindDecisionTrace)
	if err != nil {
		t.Fatalf("NewEntityID trace: %v", err)
	}
	jobID, err := h.ids.NewEntityID(domain.KindJob)
	if err != nil {
		t.Fatalf("NewEntityID job: %v", err)
	}
	trace := domain.DecisionTrace{
		ID:            traceID,
		SchemaVersion: domain.SchemaV1,
		Revision:      1,
		CreatedAt:     h.clock.Now(),
		UpdatedAt:     h.clock.Now(),
		JobID:         jobID,
		Candidates:    []domain.TraceCandidate{},
		PolicyRole:    ilbPolicyRoleCanary,
		PolicyDigest:  ilbPolicyDigest(h.svc.cfg.ILBPolicy),
	}
	raw, err := json.Marshal(trace)
	if err != nil {
		t.Fatalf("marshal trace: %v", err)
	}
	if err := h.svc.validateRawAndDomain(ctx, domain.KindDecisionTrace, raw, trace.Validate); err != nil {
		t.Fatalf("DecisionTrace with policy_role/policy_digest failed schema validation: %v", err)
	}
}
