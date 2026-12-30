package control

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func TestILBTwoReplicaWriteObserveRevisionAndIdenticalCounters(t *testing.T) {
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	ctx := context.Background()

	replicaA := h.svc
	replicaB := newReplicaService(t, h, nil)

	// Fresh startup on empty Valkey must not report a loaded "startup" sync.
	if stB, _, err := replicaB.GetILBPolicyStatus(ctx); err != nil {
		t.Fatalf("replicaB initial GetILBPolicyStatus: %v", err)
	} else if stB.SyncStatus.SyncSource != "" || stB.SyncStatus.LastSyncedAt != nil {
		t.Fatalf("expected empty sync metadata before durable state exists, got %+v", stB.SyncStatus)
	}

	syncCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go replicaB.RunILBPolicySync(syncCtx)

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && !replicaB.ilbSync.pubsubConnected.Load() {
		time.Sleep(5 * time.Millisecond)
	}

	st0, _, err := replicaA.GetILBPolicyStatus(ctx)
	if err != nil {
		t.Fatalf("replicaA GetILBPolicyStatus: %v", err)
	}
	cand := candidateILBPolicy(st0.ActivePolicy)
	staged, rev2, err := replicaA.StageShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-1"`)},
	}, StageShadowILBPolicyRequest{Policy: cand, MinObservations: 2})
	if err != nil || rev2 != 2 {
		t.Fatalf("replicaA StageShadowILBPolicy: rev=%d err=%v", rev2, err)
	}

	// Replica B must observe revision 1 via canonical :rev Pub/Sub without polling.
	deadline = time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		curB := replicaB.ilbState.Load()
		if curB != nil && curB.stateRevision == 1 && curB.shadowDigest == staged.ShadowDigest {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	curB := replicaB.ilbState.Load()
	if curB == nil || curB.stateRevision != 1 || curB.shadowDigest != staged.ShadowDigest {
		t.Fatalf("replicaB did not observe revision 1 via Pub/Sub: %+v", curB)
	}

	// Both replicas record shadow observations and read identical digest counters.
	in := sampleILBScheduleInput("job_two_replica_1", 10_000_000)
	liveDec, liveErr := replicaA.ilbState.Load().active.Schedule(in)
	replicaA.evaluateShadow(ctx, replicaA.ilbState.Load(), in, liveDec, liveErr)
	replicaB.evaluateShadow(ctx, replicaB.ilbState.Load(), in, liveDec, liveErr)

	countsA, err := replicaA.loadILBCounters(ctx, staged.ShadowDigest)
	if err != nil {
		t.Fatalf("replicaA loadILBCounters: %v", err)
	}
	countsB, err := replicaB.loadILBCounters(ctx, staged.ShadowDigest)
	if err != nil {
		t.Fatalf("replicaB loadILBCounters: %v", err)
	}
	if countsA["observations"] != 2 || countsB["observations"] != 2 {
		t.Fatalf("expected identical canonical shadow observations=2, got A=%+v B=%+v", countsA, countsB)
	}
	if len(countsA) != len(countsB) {
		t.Fatalf("replica counter maps diverged: A=%+v B=%+v", countsA, countsB)
	}
	for k, v := range countsA {
		if countsB[k] != v {
			t.Fatalf("counter %q mismatch: A=%d B=%d", k, v, countsB[k])
		}
	}
}

func TestILBUnHydratedReplicaCannotOverwriteExistingDurableState(t *testing.T) {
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

	// Simulate an unhydrated local state (stateRevision == 0) trying to persist
	// directly over an already-populated Valkey document.
	stale := &ilbSchedulerState{
		policyRevision: 1,
		stateRevision:  0,
		active:         h.svc.ilbState.Load().active,
		activeDigest:   st0.ActiveDigest,
	}
	h.svc.ilbMu.Lock()
	err = h.svc.persistILBStateLocked(ctx, stale)
	h.svc.ilbMu.Unlock()
	if err == nil {
		t.Fatal("expected ErrAlreadyExists conflict when unhydrated replica attempts overwrite")
	}

	// Durable state in Valkey must remain intact with the staged shadow policy.
	after, _, err := h.svc.GetILBPolicyStatus(ctx)
	if err != nil {
		t.Fatalf("GetILBPolicyStatus after rejected overwrite: %v", err)
	}
	if !after.HasShadow || after.ShadowDigest != staged.ShadowDigest {
		t.Fatalf("durable shadow state was clobbered: %+v", after)
	}
}

func TestILBFailClosedOnCounterAndSyncReadErrors(t *testing.T) {
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	ctx := context.Background()

	st0, _, _ := h.svc.GetILBPolicyStatus(ctx)
	cand := candidateILBPolicy(st0.ActivePolicy)
	if _, _, err := h.svc.StageShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-1"`)},
	}, StageShadowILBPolicyRequest{Policy: cand, MinObservations: 0}); err != nil {
		t.Fatalf("StageShadowILBPolicy: %v", err)
	}
	guardrails := ILBSLOGuardrails{Enabled: true, MaxErrors: 1}
	if _, _, err := h.svc.ConfigureILBCanary(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-2"`)},
	}, ConfigureILBCanaryRequest{CanaryWeightPct: 20, SLOGuardrails: &guardrails}); err != nil {
		t.Fatalf("ConfigureILBCanary: %v", err)
	}

	// Counter read failure must block promotion even with MinObservations=0 and fail watchdog.
	h.store.mu.Lock()
	h.store.ilbLoadCountersErr = errors.New("valkey counter read timeout")
	h.store.mu.Unlock()
	if _, _, err := h.svc.PromoteShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-3"`)},
	}, PromoteShadowILBPolicyRequest{}); err == nil {
		t.Fatal("expected PromoteShadowILBPolicy to fail closed on counter read error")
	}
	if _, _, err := h.svc.EvaluateILBSLOWatchdog(ctx); err == nil {
		t.Fatal("expected EvaluateILBSLOWatchdog to propagate counter read error")
	}
	h.store.mu.Lock()
	h.store.ilbLoadCountersErr = nil
	h.store.mu.Unlock()

	// State sync read failure must fail closed on mutations.
	h.store.mu.Lock()
	h.store.ilbLoadStateErr = errors.New("valkey state read timeout")
	h.store.mu.Unlock()
	if _, _, err := h.svc.UpdateILBSLOGuardrails(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-3"`)},
	}, UpdateILBSLOGuardrailsRequest{SLOGuardrails: guardrails}); err == nil {
		t.Fatal("expected UpdateILBSLOGuardrails to fail closed on sync error")
	}
	h.store.mu.Lock()
	h.store.ilbLoadStateErr = nil
	h.store.mu.Unlock()
}

func TestILBPromotionPreservesRollbackHistoryAndWatchdogChecksSoakWithActiveCanary(t *testing.T) {
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	ctx := context.Background()

	st0, _, _ := h.svc.GetILBPolicyStatus(ctx)
	v2 := candidateILBPolicy(st0.ActivePolicy)
	if _, _, err := h.svc.StageShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-1"`)},
	}, StageShadowILBPolicyRequest{Policy: v2}); err != nil {
		t.Fatalf("stage v2: %v", err)
	}
	guardrails := ILBSLOGuardrails{Enabled: true, MaxErrors: 1, SoakWindowSec: 600}
	if _, _, err := h.svc.ConfigureILBCanary(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-2"`)},
	}, ConfigureILBCanaryRequest{CanaryWeightPct: 10, SLOGuardrails: &guardrails}); err != nil {
		t.Fatalf("canary v2: %v", err)
	}
	// Trigger canary auto-rollback so LastRollbackReason / LastRollbackAt are populated.
	if err := h.store.IncrILBCounters(ctx, ilbPolicyDigest(v2), map[string]int64{"canary_errors": 1}); err != nil {
		t.Fatalf("IncrILBCounters canary_errors: %v", err)
	}
	rolledBack, reason, err := h.svc.EvaluateILBSLOWatchdog(ctx)
	if err != nil || !rolledBack || reason == "" {
		t.Fatalf("expected canary auto-rollback, got (%v, %q, %v)", rolledBack, reason, err)
	}

	// Stage and promote a clean v3 policy; rollback history must be preserved.
	v3 := candidateILBPolicy(v2)
	if _, _, err := h.svc.StageShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-4"`)},
	}, StageShadowILBPolicyRequest{Policy: v3}); err != nil {
		t.Fatalf("stage v3: %v", err)
	}
	promoted, _, err := h.svc.PromoteShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-5"`)},
	}, PromoteShadowILBPolicyRequest{})
	if err != nil {
		t.Fatalf("promote v3: %v", err)
	}
	if promoted.LastRollbackReason != reason || promoted.LastRollbackAt == nil {
		t.Fatalf("promotion dropped rollback history: reason=%q at=%v", promoted.LastRollbackReason, promoted.LastRollbackAt)
	}

	// Stage a healthy v4 canary while v3 is still in its post-promotion soak window.
	v4 := candidateILBPolicy(v3)
	if _, _, err := h.svc.StageShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-6"`)},
	}, StageShadowILBPolicyRequest{Policy: v4}); err != nil {
		t.Fatalf("stage v4: %v", err)
	}
	if _, _, err := h.svc.ConfigureILBCanary(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-7"`)},
	}, ConfigureILBCanaryRequest{CanaryWeightPct: 10}); err != nil {
		t.Fatalf("canary v4: %v", err)
	}
	// Inject an active soak error on v3 while v4 canary is healthy.
	if err := h.store.IncrILBCounters(ctx, promoted.ActiveDigest, map[string]int64{"active_errors": 1}); err != nil {
		t.Fatalf("IncrILBCounters active_errors: %v", err)
	}
	soakRolledBack, soakReason, err := h.svc.EvaluateILBSLOWatchdog(ctx)
	if err != nil || !soakRolledBack || soakReason == "" {
		t.Fatalf("expected active soak rollback even with healthy canary active, got (%v, %q, %v)", soakRolledBack, soakReason, err)
	}

	// Confirm canonical keyspace contract from redisstore matches.
	if redisstore.ILBPolicyRevisionChannel() != "{tenant:ctl-ilb-policy}:rev" {
		t.Fatalf("unexpected revision channel: %q", redisstore.ILBPolicyRevisionChannel())
	}
}
