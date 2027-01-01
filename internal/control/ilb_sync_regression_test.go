package control

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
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

	shadowEpoch := replicaA.ilbState.Load().epochs.shadow
	countsA, err := replicaA.loadILBCounters(ctx, staged.ShadowDigest, shadowEpoch)
	if err != nil {
		t.Fatalf("replicaA loadILBCounters: %v", err)
	}
	countsB, err := replicaB.loadILBCounters(ctx, staged.ShadowDigest, curB.epochs.shadow)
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
	if err := h.store.IncrILBCounters(ctx, ilbPolicyDigest(v2), h.svc.ilbState.Load().epochs.shadow, map[string]int64{"canary_errors": 1}); err != nil {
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
	if err := h.store.IncrILBCounters(ctx, promoted.ActiveDigest, h.svc.ilbState.Load().epochs.active, map[string]int64{"active_errors": 1}); err != nil {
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

func saveDurableILBStateForTest(t *testing.T, store *memStore, doc durableILBPolicyState, ifMatch int64) int64 {
	t.Helper()
	ctx := t.Context()
	raw, err := json.Marshal(doc)
	if err != nil {
		t.Fatalf("marshal durableILBPolicyState: %v", err)
	}
	if ifMatch == 0 {
		if err := store.CreateILBPolicyState(ctx, raw); err != nil {
			t.Fatalf("CreateILBPolicyState: %v", err)
		}
		return 1
	}
	rev, err := store.SaveILBPolicyState(ctx, raw, ifMatch)
	if err != nil {
		t.Fatalf("SaveILBPolicyState(ifMatch=%d): %v", ifMatch, err)
	}
	return rev
}

func mustPolicyDigest(t *testing.T, pol ilb.PolicyConfig) string {
	t.Helper()
	sched, err := ilb.NewScheduler(pol)
	if err != nil {
		t.Fatalf("ilb.NewScheduler: %v", err)
	}
	return ilbPolicyDigest(sched.Policy())
}

func TestILBReconcileRejectsMismatchedDigestsWithoutSwappingSnapshot(t *testing.T) {
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	ctx := context.Background()

	polA := h.svc.cfg.ILBPolicy
	polPrev := candidateILBPolicy(polA)
	polShadow := candidateILBPolicy(polPrev)
	polB := candidateILBPolicy(polShadow)

	digestA := mustPolicyDigest(t, polA)
	digestPrev := mustPolicyDigest(t, polPrev)
	digestShadow := mustPolicyDigest(t, polShadow)

	now := h.svc.nowUTC()
	validDoc := durableILBPolicyState{
		PolicyRevision:   2,
		ActivePolicy:     polA,
		ActiveRevision:   2,
		ActiveDigest:     digestA,
		PreviousPolicy:   &polPrev,
		PreviousRevision: 1,
		PreviousDigest:   digestPrev,
		ShadowPolicy:     &polShadow,
		ShadowRevision:   2,
		ShadowDigest:     digestShadow,
		ShadowStagedAt:   &now,
		UpdatedAt:        now,
	}
	rev := saveDurableILBStateForTest(t, h.store, validDoc, 0)
	if err := h.svc.ReconcileILBPolicy(ctx); err != nil {
		t.Fatalf("initial ReconcileILBPolicy(valid A): %v", err)
	}
	if err := h.store.IncrILBCounters(ctx, digestShadow, h.svc.ilbState.Load().epochs.shadow, map[string]int64{"observations": 5}); err != nil {
		t.Fatalf("IncrILBCounters(shadow): %v", err)
	}
	liveBefore := h.svc.ilbState.Load()

	cases := []struct {
		name   string
		mutate func(d *durableILBPolicyState)
	}{
		{
			name: "active policy B with stale digest A",
			mutate: func(d *durableILBPolicyState) {
				d.ActivePolicy = polB
				d.ActiveDigest = digestA
			},
		},
		{
			name: "shadow policy B with stale shadow digest",
			mutate: func(d *durableILBPolicyState) {
				p := polB
				d.ShadowPolicy = &p
				d.ShadowDigest = digestShadow
			},
		},
		{
			name: "previous policy B with stale previous digest",
			mutate: func(d *durableILBPolicyState) {
				p := polB
				d.PreviousPolicy = &p
				d.PreviousDigest = digestPrev
			},
		},
		{
			name: "dangling shadow digest without shadow policy",
			mutate: func(d *durableILBPolicyState) {
				d.ShadowPolicy = nil
				d.ShadowDigest = digestShadow
			},
		},
		{
			name: "dangling previous digest without previous policy",
			mutate: func(d *durableILBPolicyState) {
				d.PreviousPolicy = nil
				d.PreviousDigest = digestPrev
			},
		},
	}

	for _, tc := range cases {
		doc := validDoc
		doc.PolicyRevision++
		tc.mutate(&doc)
		rev = saveDurableILBStateForTest(t, h.store, doc, rev)

		err := h.svc.ReconcileILBPolicy(ctx)
		if err == nil || !strings.Contains(err.Error(), "digest") {
			t.Fatalf("%s: ReconcileILBPolicy err = %v, want digest mismatch error", tc.name, err)
		}
		liveAfter := h.svc.ilbState.Load()
		if liveAfter != liveBefore || liveAfter.stateRevision != 1 || liveAfter.activeDigest != digestA {
			t.Fatalf("%s: live snapshot swapped on rejected reconcile: rev=%d active=%q", tc.name, liveAfter.stateRevision, liveAfter.activeDigest)
		}
		status, _, statusErr := h.svc.GetILBPolicyStatus(ctx)
		if statusErr != nil {
			t.Fatalf("%s: GetILBPolicyStatus: %v", tc.name, statusErr)
		}
		if status.ActiveDigest != digestA || status.ShadowDigest != digestShadow || status.PreviousDigest != digestPrev {
			t.Fatalf("%s: status drifted after rejected reconcile: %+v", tc.name, status)
		}
		if _, _, promoErr := h.svc.PromoteShadowILBPolicy(ctx, MutateOptions{
			Precondition: Precondition{IfMatch: new(`"rev-1"`)},
		}, PromoteShadowILBPolicyRequest{}); promoErr == nil {
			t.Fatalf("%s: PromoteShadowILBPolicy must fail closed on inconsistent durable state", tc.name)
		}
	}
}

func TestILBReconcileAcceptsMatchingAndLegacyMissingDigests(t *testing.T) {
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	ctx := context.Background()

	polA := h.svc.cfg.ILBPolicy
	polPrev := candidateILBPolicy(polA)
	polShadow := candidateILBPolicy(polPrev)

	digestA := mustPolicyDigest(t, polA)
	digestPrev := mustPolicyDigest(t, polPrev)
	digestShadow := mustPolicyDigest(t, polShadow)

	now := h.svc.nowUTC()
	matchingDoc := durableILBPolicyState{
		PolicyRevision:   2,
		ActivePolicy:     polA,
		ActiveRevision:   2,
		ActiveDigest:     digestA,
		PreviousPolicy:   &polPrev,
		PreviousRevision: 1,
		PreviousDigest:   digestPrev,
		ShadowPolicy:     &polShadow,
		ShadowRevision:   2,
		ShadowDigest:     digestShadow,
		ShadowStagedAt:   &now,
		UpdatedAt:        now,
	}
	rev := saveDurableILBStateForTest(t, h.store, matchingDoc, 0)
	if err := h.svc.ReconcileILBPolicy(ctx); err != nil {
		t.Fatalf("ReconcileILBPolicy(matching digests): %v", err)
	}
	st1 := h.svc.ilbState.Load()
	if st1.stateRevision != rev || st1.activeDigest != digestA || st1.previousDigest != digestPrev || st1.shadowDigest != digestShadow {
		t.Fatalf("unexpected matching-digest state: rev=%d active=%q prev=%q shadow=%q", st1.stateRevision, st1.activeDigest, st1.previousDigest, st1.shadowDigest)
	}

	// Legacy record without stored digests must recompute from normalized Scheduler.Policy().
	polNext := candidateILBPolicy(polShadow)
	digestNext := mustPolicyDigest(t, polNext)
	legacyDoc := durableILBPolicyState{
		PolicyRevision:   3,
		ActivePolicy:     polNext,
		ActiveRevision:   3,
		PreviousPolicy:   &polA,
		PreviousRevision: 2,
		ShadowPolicy:     &polShadow,
		ShadowRevision:   3,
		ShadowStagedAt:   &now,
		UpdatedAt:        now,
	}
	rev = saveDurableILBStateForTest(t, h.store, legacyDoc, rev)
	if err := h.svc.ReconcileILBPolicy(ctx); err != nil {
		t.Fatalf("ReconcileILBPolicy(legacy missing digests): %v", err)
	}
	st2 := h.svc.ilbState.Load()
	if st2.stateRevision != rev || st2.activeDigest != digestNext || st2.previousDigest != digestA || st2.shadowDigest != digestShadow {
		t.Fatalf("unexpected legacy-recomputed digests: rev=%d active=%q prev=%q shadow=%q", st2.stateRevision, st2.activeDigest, st2.previousDigest, st2.shadowDigest)
	}
}
