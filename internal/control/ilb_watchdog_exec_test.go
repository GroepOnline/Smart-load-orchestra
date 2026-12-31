package control

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestILBWatchdogExecGuardrailsTriggerCanaryAndActiveSoakRollback(t *testing.T) {
	cases := []struct {
		name       string
		guardrails ILBSLOGuardrails
		counters   map[string]int64
		wantReason string
	}{
		{
			name: "exec_failure_rate",
			guardrails: ILBSLOGuardrails{
				Enabled: true, MinSamples: 10, MaxExecFailureRatePct: 5,
			},
			counters:   map[string]int64{"exec_completed": 10, "exec_failed": 2},
			wantReason: "execution failure rate",
		},
		{
			name: "exec_timeout_rate",
			guardrails: ILBSLOGuardrails{
				Enabled: true, MinSamples: 10, MaxExecTimeoutRatePct: 5,
			},
			counters:   map[string]int64{"exec_completed": 10, "exec_timed_out": 2},
			wantReason: "execution timeout rate",
		},
		{
			name: "exec_infra_error_rate",
			guardrails: ILBSLOGuardrails{
				Enabled: true, MinSamples: 10, MaxExecInfraErrorRatePct: 5,
			},
			counters:   map[string]int64{"exec_completed": 10, "exec_infra_error": 1},
			wantReason: "execution infra-error rate",
		},
		{
			name: "exec_latency_breach_rate",
			guardrails: ILBSLOGuardrails{
				Enabled: true, MinSamples: 10, MaxExecLatencyBreachRatePct: 10,
			},
			counters:   map[string]int64{"exec_completed": 10, "exec_latency_breaches": 3},
			wantReason: "execution latency breach rate",
		},
		{
			name: "exec_mean_latency",
			guardrails: ILBSLOGuardrails{
				Enabled: true, MinSamples: 10, MaxExecLatencyMS: 500,
			},
			counters:   map[string]int64{"exec_completed": 10, "exec_latency_ms_sum": 8000},
			wantReason: "execution mean latency",
		},
	}

	for _, tc := range cases {
		t.Run("canary_"+tc.name, func(t *testing.T) {
			runCanaryExecGuardrailCase(t, tc.guardrails, tc.counters, tc.wantReason)
		})
		t.Run("active_soak_"+tc.name, func(t *testing.T) {
			runActiveSoakExecGuardrailCase(t, tc.guardrails, tc.counters, tc.wantReason)
		})
	}
}

func prefixCounters(prefix string, src map[string]int64) map[string]int64 {
	out := make(map[string]int64, len(src))
	for k, v := range src {
		out[prefix+k] = v
	}
	return out
}

func runCanaryExecGuardrailCase(t *testing.T, guardrails ILBSLOGuardrails, counters map[string]int64, wantReason string) {
	t.Helper()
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
	}, ConfigureILBCanaryRequest{CanaryWeightPct: 25, SLOGuardrails: &guardrails}); err != nil {
		t.Fatalf("ConfigureILBCanary: %v", err)
	}

	epoch := h.svc.ilbState.Load().epochs.shadow
	// Below MinSamples must NOT trigger rollback.
	if err := h.store.IncrILBCounters(ctx, staged.ShadowDigest, epoch, map[string]int64{
		"canary_exec_completed": 2, "canary_exec_failed": 2, "canary_exec_timed_out": 2,
		"canary_exec_infra_error": 2, "canary_exec_latency_breaches": 2, "canary_exec_latency_ms_sum": 100000,
	}); err != nil {
		t.Fatalf("IncrILBCounters below MinSamples: %v", err)
	}
	if rolled, _, err := h.svc.EvaluateILBSLOWatchdog(ctx); err != nil || rolled {
		t.Fatalf("expected no rollback below MinSamples, got rolled=%v err=%v", rolled, err)
	}

	// Reset epoch counters cleanly by bumping directly to the case's exact counts.
	h.store.mu.Lock()
	h.store.ilbCounters = nil
	h.store.mu.Unlock()
	if err := h.store.IncrILBCounters(ctx, staged.ShadowDigest, epoch, prefixCounters("canary_", counters)); err != nil {
		t.Fatalf("IncrILBCounters: %v", err)
	}
	rolled, reason, err := h.svc.EvaluateILBSLOWatchdog(ctx)
	if err != nil || !rolled || !strings.Contains(reason, wantReason) {
		t.Fatalf("canary watchdog = (%v, %q, %v), want rolled=true containing %q", rolled, reason, err, wantReason)
	}
}

func runActiveSoakExecGuardrailCase(t *testing.T, guardrails ILBSLOGuardrails, counters map[string]int64, wantReason string) {
	t.Helper()
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	ctx := context.Background()

	st0, _, _ := h.svc.GetILBPolicyStatus(ctx)
	v2 := candidateILBPolicy(st0.ActivePolicy)
	if _, _, err := h.svc.StageShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-1"`)},
	}, StageShadowILBPolicyRequest{Policy: v2}); err != nil {
		t.Fatalf("StageShadowILBPolicy: %v", err)
	}
	guardrails.SoakWindowSec = 600
	if _, _, err := h.svc.UpdateILBSLOGuardrails(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-2"`)},
	}, UpdateILBSLOGuardrailsRequest{SLOGuardrails: guardrails}); err != nil {
		t.Fatalf("UpdateILBSLOGuardrails: %v", err)
	}
	promoted, _, err := h.svc.PromoteShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-3"`)},
	}, PromoteShadowILBPolicyRequest{})
	if err != nil {
		t.Fatalf("PromoteShadowILBPolicy: %v", err)
	}

	activeEpoch := h.svc.ilbState.Load().epochs.active
	if err := h.store.IncrILBCounters(ctx, promoted.ActiveDigest, activeEpoch, prefixCounters("active_", counters)); err != nil {
		t.Fatalf("IncrILBCounters active: %v", err)
	}
	rolled, reason, err := h.svc.EvaluateILBSLOWatchdog(ctx)
	if err != nil || !rolled || !strings.Contains(reason, wantReason) {
		t.Fatalf("active soak watchdog = (%v, %q, %v), want rolled=true containing %q", rolled, reason, err, wantReason)
	}
	after, _, err := h.svc.GetILBPolicyStatus(ctx)
	if err != nil {
		t.Fatalf("GetILBPolicyStatus: %v", err)
	}
	if after.ActiveDigest != st0.ActiveDigest {
		t.Fatalf("expected rollback to %q, got %q", st0.ActiveDigest, after.ActiveDigest)
	}
}

func TestILBRestagingRolledBackDigestStartsFreshRolloutEpoch(t *testing.T) {
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	ctx := context.Background()

	st0, _, _ := h.svc.GetILBPolicyStatus(ctx)
	cand := candidateILBPolicy(st0.ActivePolicy)
	staged1, _, err := h.svc.StageShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-1"`)},
	}, StageShadowILBPolicyRequest{Policy: cand, MinObservations: 5})
	if err != nil {
		t.Fatalf("StageShadowILBPolicy(1): %v", err)
	}
	epoch1 := h.svc.ilbState.Load().epochs.shadow
	if epoch1 < 1 {
		t.Fatalf("expected positive shadow epoch on first stage, got %d", epoch1)
	}
	guardrails := ILBSLOGuardrails{Enabled: true, MaxErrors: 1}
	if _, _, err := h.svc.ConfigureILBCanary(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-2"`)},
	}, ConfigureILBCanaryRequest{CanaryWeightPct: 20, SLOGuardrails: &guardrails}); err != nil {
		t.Fatalf("ConfigureILBCanary(1): %v", err)
	}
	if err := h.store.IncrILBCounters(ctx, staged1.ShadowDigest, epoch1, map[string]int64{
		"observations": 10, "canary_errors": 2, "canary_exec_completed": 10, "canary_exec_failed": 5,
	}); err != nil {
		t.Fatalf("IncrILBCounters epoch1: %v", err)
	}
	if rolled, _, err := h.svc.EvaluateILBSLOWatchdog(ctx); err != nil || !rolled {
		t.Fatalf("expected rollback of epoch1, got rolled=%v err=%v", rolled, err)
	}

	// Re-stage the exact same policy digest: must allocate a new epoch with zero inherited errors/observations.
	staged2, _, err := h.svc.StageShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-4"`)},
	}, StageShadowILBPolicyRequest{Policy: cand, MinObservations: 5})
	if err != nil {
		t.Fatalf("StageShadowILBPolicy(2): %v", err)
	}
	epoch2 := h.svc.ilbState.Load().epochs.shadow
	if epoch2 <= epoch1 {
		t.Fatalf("expected monotonically increasing shadow epoch, got epoch1=%d epoch2=%d", epoch1, epoch2)
	}
	if staged2.ShadowDigest != staged1.ShadowDigest {
		t.Fatalf("digest mismatch: %q vs %q", staged2.ShadowDigest, staged1.ShadowDigest)
	}
	if staged2.ShadowStats == nil || staged2.ShadowStats.Observations != 0 {
		t.Fatalf("expected zero inherited observations on fresh epoch, got %+v", staged2.ShadowStats)
	}
	if _, _, err := h.svc.ConfigureILBCanary(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-5"`)},
	}, ConfigureILBCanaryRequest{CanaryWeightPct: 20, SLOGuardrails: &guardrails}); err != nil {
		t.Fatalf("ConfigureILBCanary(2): %v", err)
	}
	if rolled, reason, err := h.svc.EvaluateILBSLOWatchdog(ctx); err != nil || rolled {
		t.Fatalf("fresh epoch must not inherit prior epoch errors: rolled=%v reason=%q err=%v", rolled, reason, err)
	}
}

func TestILBPolicySyncReconnectsPubSubWithBackoffAndReconciles(t *testing.T) {
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	ctx := context.Background()

	replicaA := h.svc
	replicaB := newReplicaService(t, h, nil)
	replicaB.cfg.ILBPubSubReconnectInitial = 10 * time.Millisecond
	replicaB.cfg.ILBPubSubReconnectMax = 30 * time.Millisecond
	replicaB.cfg.ILBPolicySyncInterval = time.Hour // isolate reconnect-triggered reconcile from periodic polling

	syncCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go replicaB.RunILBPolicySync(syncCtx)

	waitForCondition(t, time.Second, func() bool {
		return replicaB.ilbSync.pubsubConnected.Load()
	}, "initial Pub/Sub connection")

	// Simulate Pub/Sub outage: disable subscribe and drop all active subscriber channels.
	h.store.mu.Lock()
	h.store.ilbPubSubDisabled = true
	for id, ch := range h.store.ilbPubSubSubs {
		delete(h.store.ilbPubSubSubs, id)
		close(ch)
	}
	h.store.mu.Unlock()

	waitForCondition(t, time.Second, func() bool {
		return !replicaB.ilbSync.pubsubConnected.Load()
	}, "Pub/Sub disconnect detection")

	// While disconnected, replicaA stages a shadow policy (notification is lost during outage).
	st0, _, _ := replicaA.GetILBPolicyStatus(ctx)
	cand := candidateILBPolicy(st0.ActivePolicy)
	staged, _, err := replicaA.StageShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-1"`)},
	}, StageShadowILBPolicyRequest{Policy: cand})
	if err != nil {
		t.Fatalf("replicaA StageShadowILBPolicy during outage: %v", err)
	}

	// Restore Pub/Sub availability; replicaB must reconnect and immediately reconcile missed state.
	h.store.mu.Lock()
	h.store.ilbPubSubDisabled = false
	h.store.mu.Unlock()

	waitForCondition(t, 2*time.Second, func() bool {
		cur := replicaB.ilbState.Load()
		return replicaB.ilbSync.pubsubConnected.Load() && cur != nil && cur.shadowDigest == staged.ShadowDigest
	}, "Pub/Sub reconnect and immediate reconcile")
}

func waitForCondition(t *testing.T, timeout time.Duration, cond func() bool, desc string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func TestILBPolicySyncFlappingPubSubBacksOffAndSuppressesShutdownWarning(t *testing.T) {
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)

	// Cancelled context during subscribe must NOT log a spurious warning.
	var logBuf bytes.Buffer
	origLogger := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(origLogger) })

	h.store.mu.Lock()
	h.store.ilbPubSubDisabled = true
	h.store.mu.Unlock()
	cancelledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, ok := subscribeILBPubSub(cancelledCtx, &h.svc.ilbPolicyService); ok {
		t.Fatal("expected subscribeILBPubSub to fail when disabled")
	}
	if strings.Contains(logBuf.String(), "Pub/Sub unavailable") {
		t.Fatalf("unexpected shutdown warning logged: %q", logBuf.String())
	}

	// Flapping feed: immediately close every opened subscription so backoff grows toward max instead of resetting.
	h.store.mu.Lock()
	h.store.ilbPubSubDisabled = false
	h.store.mu.Unlock()

	replica := newReplicaService(t, h, nil)
	replica.cfg.ILBPubSubReconnectInitial = 20 * time.Millisecond
	replica.cfg.ILBPubSubReconnectMax = 160 * time.Millisecond
	replica.cfg.ILBPolicySyncInterval = time.Hour

	syncCtx, stopSync := context.WithCancel(context.Background())
	defer stopSync()
	go replica.RunILBPolicySync(syncCtx)

	// Close each opened subscription immediately over ~220ms; with exponential backoff (20, 40, 80, 160ms),
	// at most ~5 subscriptions should open instead of ~10+ from an unbacked-off 20ms loop.
	deadline := time.Now().Add(220 * time.Millisecond)
	closedCount := 0
	for time.Now().Before(deadline) {
		h.store.mu.Lock()
		for id, ch := range h.store.ilbPubSubSubs {
			delete(h.store.ilbPubSubSubs, id)
			close(ch)
			closedCount++
		}
		h.store.mu.Unlock()
		time.Sleep(2 * time.Millisecond)
	}
	stopSync()
	if closedCount < 2 || closedCount > 6 {
		t.Fatalf("expected exponential backoff on flapping Pub/Sub (2..6 opens in 220ms), got %d", closedCount)
	}
}

func TestILBShadowStatusOmitsStatsWhenCounterReadFails(t *testing.T) {
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	ctx := context.Background()

	st0, _, _ := h.svc.GetILBPolicyStatus(ctx)
	cand := candidateILBPolicy(st0.ActivePolicy)
	if _, _, err := h.svc.StageShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-1"`)},
	}, StageShadowILBPolicyRequest{Policy: cand}); err != nil {
		t.Fatalf("StageShadowILBPolicy: %v", err)
	}

	h.store.mu.Lock()
	h.store.ilbLoadCountersErr = errors.New("valkey timeout")
	h.store.mu.Unlock()
	t.Cleanup(func() {
		h.store.mu.Lock()
		h.store.ilbLoadCountersErr = nil
		h.store.mu.Unlock()
	})

	status, _, err := h.svc.GetILBPolicyStatus(ctx)
	if err != nil {
		t.Fatalf("GetILBPolicyStatus: %v", err)
	}
	if !status.HasShadow || status.ShadowStats != nil || status.CanaryStats != nil {
		t.Fatalf("expected HasShadow=true with nil ShadowStats/CanaryStats on counter read error, got %+v", status)
	}
}

func TestDispatchTraceEpochDoesNotInheritSupersededRolloutAndRefreshesOnConflict(t *testing.T) {
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	ctx := context.Background()

	st0, _, _ := h.svc.GetILBPolicyStatus(ctx)
	cand := candidateILBPolicy(st0.ActivePolicy)
	staged1, _, err := h.svc.StageShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-1"`)},
	}, StageShadowILBPolicyRequest{Policy: cand})
	if err != nil {
		t.Fatalf("StageShadowILBPolicy(1): %v", err)
	}
	oldTraceTime := h.clock.Now().UTC().Add(time.Second)
	h.clock.Advance(5 * time.Second)
	if _, _, err := h.svc.RollbackILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-2"`)},
	}); err != nil {
		t.Fatalf("RollbackILBPolicy: %v", err)
	}
	h.clock.Advance(5 * time.Second)
	if _, _, err := h.svc.StageShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-3"`)},
	}, StageShadowILBPolicyRequest{Policy: cand}); err != nil {
		t.Fatalf("StageShadowILBPolicy(2): %v", err)
	}
	epoch2 := h.svc.ilbState.Load().epochs.shadow

	// A trace created during rollout 1 must NOT inherit rollout 2's epoch.
	staleTrace := domain.DecisionTrace{
		Envelope:     domain.Envelope{CreatedAt: oldTraceTime},
		PolicyRole:   ilbPolicyRoleCanary,
		PolicyDigest: staged1.ShadowDigest,
	}
	if got := h.svc.currentPolicyEpochForTrace(staleTrace); got >= 0 {
		t.Fatalf("stale pre-rollback trace inherited epoch %d, want < 0", got)
	}

	// A fresh trace created during rollout 2 resolves to epoch2 and refreshes plan.policyEpoch on conflict.
	jobID := deterministicEntityID(domain.KindJob, "test", "job", "epoch-conflict")
	sysID := deterministicEntityID(domain.KindSystem, "test", "sys", "epoch-conflict")
	traceID := dispatchTraceID(jobID)
	now := h.clock.Now().UTC()
	winner := domain.DecisionTrace{
		Envelope:     domain.Envelope{ID: traceID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		JobID:        jobID,
		ToSystemID:   &sysID,
		Candidates:   []domain.TraceCandidate{{SystemID: sysID, ScoreMicro: 100, Subscores: map[string]int64{}, RejectionReasons: []string{}}},
		PolicyRole:   ilbPolicyRoleCanary,
		PolicyDigest: staged1.ShadowDigest,
	}
	raw, err := json.Marshal(winner)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.store.Create(ctx, domain.KindDecisionTrace, raw); err != nil {
		t.Fatalf("seed winner trace: %v", err)
	}

	plan := dispatchPlan{
		trace:       winner,
		traceRaw:    raw,
		policyEpoch: 999, // losing request's stale epoch
		attempt:     domain.Attempt{JobID: jobID, SystemID: sysID},
		acceptTTL:   time.Minute,
	}
	if err := h.svc.persistDispatchTrace(ctx, &plan); err != nil {
		t.Fatalf("persistDispatchTrace(conflict): %v", err)
	}
	if plan.policyEpoch != epoch2 {
		t.Fatalf("persistDispatchTrace did not refresh policyEpoch: got %d, want %d", plan.policyEpoch, epoch2)
	}
}
