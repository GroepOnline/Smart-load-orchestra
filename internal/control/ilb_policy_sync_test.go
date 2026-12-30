package control

import (
	"context"
	"crypto/rand"
	"errors"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

func newReplicaOnSharedStore(t *testing.T, base *testControlHarness, staticPolicy ilb.PolicyConfig) *Service {
	t.Helper()
	ids, err := domain.NewULIDGenerator(base.clock, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	svc, err := NewService(Config{
		Planes:                     []string{domain.Control},
		SchemaCount:                len(domain.EntityKinds()),
		IdemInflightTTL:            time.Minute,
		IdemDoneTTL:                time.Hour,
		MutationJournalTTL:         24 * time.Hour,
		DefaultPageLimit:           20,
		MaxPageLimit:               100,
		EventShardCount:            16,
		DefaultDispatchMode:        domain.DispatchLive,
		DefaultDedupePolicy:        domain.DedupeNone,
		ApprovalPolicy:             ApprovalPolicy{ReviewerScopes: []string{"control:approve"}, ConsumeMaxRetries: 2},
		ILBPolicy:                  staticPolicy,
		JobCancellationMaxAttempts: 3,
	}, Dependencies{
		Entities:    base.store,
		Aux:         base.store,
		Leases:      base.store,
		Outbox:      base.store,
		Idempotency: base.store,
		Validator:   base.svc.deps.Validator,
		Clock:       base.clock,
		IDs:         ids,
		Attempts:    base.store,
	})
	if err != nil {
		t.Fatalf("NewService replica: %v", err)
	}
	return svc
}

func sampleShadowScheduleInput(jobID string) ilb.ScheduleInput {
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
				PSI:                ilb.PSI{CPUAvg10: 10_000_000, MemoryAvg10: 20_000_000, IOAvg10: 5_000_000, AsOfMs: 1_000},
			},
		},
		NowMs: 1_000,
	}
}

func TestILBPolicyRestartRestoresActivePreviousShadowAndCounters(t *testing.T) {
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	ctx := context.Background()

	status0, _, err := h.svc.GetILBPolicyStatus(ctx)
	if err != nil {
		t.Fatalf("GetILBPolicyStatus: %v", err)
	}
	promotedCand := candidateILBPolicy(status0.ActivePolicy)

	if _, _, err := h.svc.StageShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-1"`)},
	}, StageShadowILBPolicyRequest{Policy: promotedCand, MinObservations: 1}); err != nil {
		t.Fatalf("StageShadow #1: %v", err)
	}
	in := sampleShadowScheduleInput("job_restart_1")
	st := h.svc.ilbState.Load()
	liveDec, liveErr := st.active.Schedule(in)
	h.svc.evaluateShadow(ctx, st, in, liveDec, liveErr)

	promoted, rev3, err := h.svc.PromoteShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-2"`)},
	}, PromoteShadowILBPolicyRequest{})
	if err != nil || rev3 != 3 {
		t.Fatalf("PromoteShadow: rev=%d err=%v", rev3, err)
	}

	// Stage a second shadow policy and record 1 observation before restarting.
	secondShadow := candidateILBPolicy(promotedCand)
	staged2, rev4, err := h.svc.StageShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-3"`)},
	}, StageShadowILBPolicyRequest{Policy: secondShadow, MinObservations: 2, MinObservationWindowS: 10})
	if err != nil || rev4 != 4 {
		t.Fatalf("StageShadow #2: rev=%d err=%v", rev4, err)
	}
	st2 := h.svc.ilbState.Load()
	liveDec2, liveErr2 := st2.active.Schedule(in)
	h.svc.evaluateShadow(ctx, st2, in, liveDec2, liveErr2)

	// Simulate pod restart with a completely different static cfg.ILBPolicy.
	differentStatic := candidateILBPolicy(secondShadow)
	restarted := newReplicaOnSharedStore(t, h, differentStatic)

	got, rev, err := restarted.GetILBPolicyStatus(ctx)
	if err != nil || rev != 4 {
		t.Fatalf("restarted GetILBPolicyStatus rev=%d err=%v", rev, err)
	}
	if got.ActiveDigest != promoted.ActiveDigest {
		t.Fatalf("restarted ActiveDigest=%q, want %q", got.ActiveDigest, promoted.ActiveDigest)
	}
	if !got.HasPrevious || got.PreviousDigest != status0.ActiveDigest {
		t.Fatalf("restarted previous=%v digest=%q, want %q", got.HasPrevious, got.PreviousDigest, status0.ActiveDigest)
	}
	if !got.HasShadow || got.ShadowDigest != staged2.ShadowDigest {
		t.Fatalf("restarted shadow=%v digest=%q, want %q", got.HasShadow, got.ShadowDigest, staged2.ShadowDigest)
	}
	if got.ShadowStats == nil || got.ShadowStats.Observations != 1 || got.ShadowStats.MinObservations != 2 {
		t.Fatalf("restarted ShadowStats=%+v, want observations=1 min=2", got.ShadowStats)
	}
	if got.SyncedRevision != 4 || got.LastSyncedAt == nil {
		t.Fatalf("restarted sync metadata synced_revision=%d last_synced_at=%v", got.SyncedRevision, got.LastSyncedAt)
	}
}

func waitForReplicaDigest(t *testing.T, replica *Service, wantRev int64, wantActiveDigest, wantShadowDigest string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		st := replica.ilbState.Load()
		if st != nil && st.syncedRevision == wantRev && st.activeDigest == wantActiveDigest && st.shadowDigest == wantShadowDigest {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	st := replica.ilbState.Load()
	t.Fatalf("replica did not sync: got rev=%d active=%q shadow=%q, want rev=%d active=%q shadow=%q",
		st.syncedRevision, st.activeDigest, st.shadowDigest, wantRev, wantActiveDigest, wantShadowDigest)
}

func TestILBPolicyMultiReplicaPubSubPropagation(t *testing.T) {
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	ctx := context.Background()

	status0, _, err := h.svc.GetILBPolicyStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	replica2 := newReplicaOnSharedStore(t, h, status0.ActivePolicy)

	syncCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		replica2.RunILBPolicySync(syncCtx, time.Hour)
	}()
	defer func() {
		cancel()
		<-done
	}()

	// Wait briefly for Pub/Sub subscription registration.
	time.Sleep(25 * time.Millisecond)

	cand := candidateILBPolicy(status0.ActivePolicy)
	staged, _, err := h.svc.StageShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-1"`)},
	}, StageShadowILBPolicyRequest{Policy: cand})
	if err != nil {
		t.Fatalf("StageShadowILBPolicy: %v", err)
	}
	waitForReplicaDigest(t, replica2, 2, status0.ActiveDigest, staged.ShadowDigest)

	promoted, _, err := h.svc.PromoteShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-2"`)},
	}, PromoteShadowILBPolicyRequest{})
	if err != nil {
		t.Fatalf("PromoteShadowILBPolicy: %v", err)
	}
	waitForReplicaDigest(t, replica2, 3, promoted.ActiveDigest, "")

	rolledBack, _, err := h.svc.RollbackILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-3"`)},
	})
	if err != nil {
		t.Fatalf("RollbackILBPolicy: %v", err)
	}
	waitForReplicaDigest(t, replica2, 4, rolledBack.ActiveDigest, "")
}

func TestILBPolicyMultiReplicaPeriodicFallbackWhenPubSubDropped(t *testing.T) {
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	ctx := context.Background()

	status0, _, err := h.svc.GetILBPolicyStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	h.store.mu.Lock()
	h.store.ilbPolicyLocked().dropPubSub = true
	h.store.mu.Unlock()

	replica2 := newReplicaOnSharedStore(t, h, status0.ActivePolicy)
	syncCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		replica2.RunILBPolicySync(syncCtx, 15*time.Millisecond)
	}()
	defer func() {
		cancel()
		<-done
	}()

	cand := candidateILBPolicy(status0.ActivePolicy)
	staged, _, err := h.svc.StageShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-1"`)},
	}, StageShadowILBPolicyRequest{Policy: cand})
	if err != nil {
		t.Fatalf("StageShadowILBPolicy: %v", err)
	}
	waitForReplicaDigest(t, replica2, 2, status0.ActiveDigest, staged.ShadowDigest)
}

func TestILBPolicyClusterWideShadowCountersAndSafetyBlocking(t *testing.T) {
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	ctx := context.Background()

	status0, _, err := h.svc.GetILBPolicyStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	replica2 := newReplicaOnSharedStore(t, h, status0.ActivePolicy)

	cand := candidateILBPolicy(status0.ActivePolicy)
	if _, _, err := h.svc.StageShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-1"`)},
	}, StageShadowILBPolicyRequest{Policy: cand, MinObservations: 2}); err != nil {
		t.Fatalf("StageShadowILBPolicy: %v", err)
	}
	if err := replica2.SyncILBPolicy(ctx); err != nil {
		t.Fatalf("replica2.SyncILBPolicy: %v", err)
	}

	// Replica 1 records 1 clean observation; Replica 2 records 1 clean observation.
	in := sampleShadowScheduleInput("job_cluster_1")
	st1 := h.svc.ilbState.Load()
	liveDec, liveErr := st1.active.Schedule(in)
	h.svc.evaluateShadow(ctx, st1, in, liveDec, liveErr)

	st2 := replica2.ilbState.Load()
	replica2.evaluateShadow(ctx, st2, in, liveDec, liveErr)

	// Both replicas observe aggregated count = 2 and ready_to_promote = true.
	for i, svc := range []*Service{h.svc, replica2} {
		st, _, err := svc.GetILBPolicyStatus(ctx)
		if err != nil || st.ShadowStats == nil || st.ShadowStats.Observations != 2 || !st.ShadowStats.ReadyToPromote {
			t.Fatalf("replica %d status=%+v err=%v, want observations=2 ready=true", i+1, st, err)
		}
	}

	// Replica 2 observes a shadow error -> promotion on Replica 1 must fail closed.
	replica2.evaluateShadow(ctx, st2, ilb.ScheduleInput{
		Job:  ilb.JobInput{ID: "job_err_r2", PoolID: "polp_empty"},
		Pool: ilb.PoolInput{ID: "polp_empty"},
	}, ilb.Decision{}, domain.ErrValidation)

	if _, _, err := h.svc.PromoteShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-2"`)},
	}, PromoteShadowILBPolicyRequest{}); err == nil {
		t.Fatal("expected promotion on replica 1 to fail closed after error on replica 2")
	}
}

func TestILBPolicyShadowCounterFailureDoesNotBlockLivePlacement(t *testing.T) {
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	ctx := context.Background()

	status0, _, err := h.svc.GetILBPolicyStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	cand := candidateILBPolicy(status0.ActivePolicy)
	if _, _, err := h.svc.StageShadowILBPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: new(`"rev-1"`)},
	}, StageShadowILBPolicyRequest{Policy: cand}); err != nil {
		t.Fatal(err)
	}

	h.store.mu.Lock()
	h.store.ilbPolicyLocked().incrCounterErr = errors.New("valkey timeout")
	h.store.mu.Unlock()

	in := sampleShadowScheduleInput("job_best_effort")
	st := h.svc.ilbState.Load()
	liveDec, liveErr := st.active.Schedule(in)
	if liveErr != nil || liveDec.Chosen.SystemID != "sys_1" {
		t.Fatalf("live Schedule dec=%+v err=%v", liveDec, liveErr)
	}
	// Must not panic or fail live placement when Valkey counter increment errors.
	h.svc.evaluateShadow(ctx, st, in, liveDec, liveErr)
}
