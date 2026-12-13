package control

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func seedBasicInfra(t *testing.T, h *testControlHarness) (domain.Pool, domain.System, domain.ExecutionProfile, domain.Source, domain.RateCard) {
	t.Helper()
	ctx := context.Background()
	now := h.clock.Now().UTC()

	adtID, _ := h.ids.NewEntityID(domain.KindAdapterType)
	adt := domain.AdapterType{
		Envelope: domain.Envelope{ID: adtID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Name:     domain.AdapterNodeDaemon, ConfigSchema: map[string]any{},
	}
	rawAdt, _ := json.Marshal(adt)
	if err := h.store.Create(ctx, domain.KindAdapterType, rawAdt); err != nil {
		t.Fatal(err)
	}

	prcID, _ := h.ids.NewEntityID(domain.KindRateCard)
	prc := domain.RateCard{
		Envelope: domain.Envelope{ID: prcID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Unit:     domain.UnitCredits, UnitMultiplier: 1.5, FreeAllowance: 10, Source: domain.RateCardManual, EffectiveAt: now,
	}
	rawPrc, _ := json.Marshal(prc)
	if err := h.store.Create(ctx, domain.KindRateCard, rawPrc); err != nil {
		t.Fatal(err)
	}

	pool, _, err := h.svc.CreatePool(ctx, MutateOptions{IdempotencyKey: "seed-pool"}, domain.Pool{
		Name: "p", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
	})
	if err != nil {
		t.Fatal(err)
	}
	sec, _, err := h.svc.CreateSecretRef(ctx, MutateOptions{IdempotencyKey: "seed-sec"}, domain.SecretRef{
		Provider: domain.SecretEnv, ExternalURI: "env://S", RotationVersion: 1, AllowedBindings: []string{"src"},
	})
	if err != nil {
		t.Fatal(err)
	}
	prf, _, err := h.svc.CreateExecutionProfile(ctx, MutateOptions{IdempotencyKey: "seed-prf"}, domain.ExecutionProfile{
		PreferredIsolationOrder: []string{"moby-rootless"},
		SpecsByIsolation:        map[string]map[string]any{"moby-rootless": {}},
		DefaultResources:        domain.Resources{CPUMillis: 500, MemoryBytes: 512},
		TimeoutSec:              60, CachePolicy: "none", AllowedSecretRefs: []string{},
	})
	if err != nil {
		t.Fatal(err)
	}
	src, _, err := h.svc.CreateSource(ctx, MutateOptions{IdempotencyKey: "seed-src"}, domain.Source{
		TrustTier: "trusted", SecretRef: sec.ID, CronPriorityCap: 5, LabelMapping: map[string]string{},
	})
	if err != nil {
		t.Fatal(err)
	}
	sys, _, err := h.svc.CreateSystem(ctx, MutateOptions{IdempotencyKey: "seed-sys"}, domain.System{
		AdapterTypeID: adtID, PoolID: pool.ID, Tier: 1,
		Resources:          domain.Resources{CPUMillis: 4000, MemoryBytes: 4096},
		SupportedIsolation: []string{"moby-rootless"},
		HandoffModes:       []domain.HandoffMode{domain.HandoffJITEphemeral},
		Capabilities:       []string{"linux"}, Labels: []string{"amd64"},
		TrustPolicy: "trusted", RateCardRef: &prcID, MaxConcurrency: 4, Status: domain.SystemOnline,
	})
	if err != nil {
		t.Fatal(err)
	}
	return pool, sys, prf, src, prc
}

func TestSystemAdmissionLifecycleActions(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	pool, onlineSys, _, _, _ := seedBasicInfra(t, h)

	newPending := func(key string) domain.System {
		t.Helper()
		sys, _, err := h.svc.CreateSystem(ctx, MutateOptions{IdempotencyKey: key}, domain.System{
			AdapterTypeID: onlineSys.AdapterTypeID, PoolID: pool.ID, Tier: 1,
			Resources:          domain.Resources{CPUMillis: 4000, MemoryBytes: 4096},
			SupportedIsolation: []string{"moby-rootless"},
			HandoffModes:       []domain.HandoffMode{domain.HandoffJITEphemeral},
			Capabilities:       []string{"linux"}, Labels: []string{"amd64"},
			TrustPolicy: "trusted", MaxConcurrency: 1, Status: domain.SystemPending,
		})
		if err != nil {
			t.Fatal(err)
		}
		return sys
	}

	pending := newPending("seed-pending-approve")
	if _, err := h.svc.ApproveSystem(ctx, MutateOptions{IdempotencyKey: "approve-missing-precondition"}, pending.ID); err == nil {
		t.Fatal("expected missing approval precondition to fail")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 428 {
		t.Fatalf("missing approval precondition err=%v, want 428", err)
	}
	if _, err := h.svc.ApproveSystem(ctx, MutateOptions{IdempotencyKey: "approve-stale-precondition", Precondition: Precondition{IfMatch: ptrStr(`"rev-99"`)}}, pending.ID); err == nil {
		t.Fatal("expected stale approval precondition to fail")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 412 {
		t.Fatalf("stale approval precondition err=%v, want 412", err)
	}
	res, err := h.svc.ApproveSystem(ctx, MutateOptions{IdempotencyKey: "approve-1", Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}, Reviewer: "reviewer-1"}, pending.ID)
	if err != nil || res.State != string(domain.SystemOnline) {
		t.Fatalf("ApproveSystem=%+v err=%v", res, err)
	}
	stored, _, err := h.svc.GetSystem(ctx, pending.ID)
	if err != nil || stored.Status != domain.SystemOnline {
		t.Fatalf("stored=%+v err=%v", stored, err)
	}
	events := h.store.outboxEvents("system.approve")
	if len(events) != 1 || events[0].Data["reviewer"] != "reviewer-1" || events[0].Data["reviewed_revision"] != int64(1) || events[0].Data["resulting_revision"] != int64(2) {
		t.Fatalf("approval events=%+v", events)
	}
	replayed, err := h.svc.ApproveSystem(ctx, MutateOptions{IdempotencyKey: "approve-1", Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, pending.ID)
	if err != nil || replayed != res {
		t.Fatalf("replayed=%+v first=%+v err=%v", replayed, res, err)
	}
	if _, err := h.svc.ApproveSystem(ctx, MutateOptions{IdempotencyKey: "approve-1", Precondition: Precondition{IfMatch: ptrStr(`"rev-2"`)}}, pending.ID); err == nil {
		t.Fatal("expected same idempotency key with different revision evidence to conflict")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 422 {
		t.Fatalf("idempotency/precondition mismatch err=%v, want 422", err)
	}
	if _, err := h.svc.ApproveSystem(ctx, MutateOptions{IdempotencyKey: "approve-again", Precondition: Precondition{IfMatch: ptrStr(`"rev-2"`)}}, pending.ID); err == nil {
		t.Fatal("expected conflict when approving an online system with a new operation")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 409 {
		t.Fatalf("approve online err=%v, want 409", err)
	}

	dryPending := newPending("seed-pending-dry")
	dry, err := h.svc.ApproveSystem(ctx, MutateOptions{IdempotencyKey: "approve-dry", DryRun: true, Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, dryPending.ID)
	if err != nil || dry.State != string(domain.SystemOnline) {
		t.Fatalf("dry ApproveSystem=%+v err=%v", dry, err)
	}
	stored, _, err = h.svc.GetSystem(ctx, dryPending.ID)
	if err != nil || stored.Status != domain.SystemPending {
		t.Fatalf("dry-run stored status=%q err=%v", stored.Status, err)
	}

	rejected := newPending("seed-pending-reject")
	res, err = h.svc.RejectSystem(ctx, MutateOptions{IdempotencyKey: "reject-1", Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}, Reviewer: "reviewer-1"}, rejected.ID)
	if err != nil || res.State != string(domain.SystemRejected) {
		t.Fatalf("RejectSystem=%+v err=%v", res, err)
	}
	stored, _, err = h.svc.GetSystem(ctx, rejected.ID)
	if err != nil || stored.Status != domain.SystemRejected {
		t.Fatalf("rejected stored=%+v err=%v", stored, err)
	}
	events = h.store.outboxEvents("system.reject")
	if len(events) != 1 || events[0].Data["reviewer"] != "reviewer-1" || events[0].Data["reviewed_revision"] != int64(1) || events[0].Data["resulting_revision"] != int64(2) {
		t.Fatalf("rejection events=%+v", events)
	}
	if _, err := h.svc.ApproveSystem(ctx, MutateOptions{IdempotencyKey: "approve-rejected", Precondition: Precondition{IfMatch: ptrStr(`"rev-2"`)}}, rejected.ID); err == nil {
		t.Fatal("expected conflict when approving a rejected system")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 409 {
		t.Fatalf("approve rejected err=%v, want 409", err)
	}
}

func TestSystemActionsAndPricingSyncProposal(t *testing.T) {
	h := newTestControlHarness(t, func(_ *Config, d *Dependencies) {
		d.Prober = stubProber{}
		d.Pricing = stubPricingSource{
			prop: domain.SyncProposal{
				CurrentLimit:  104857600,
				ProposedLimit: 209715200,
				Source:        "https://rates.invalid/api",
				State:         domain.ProposalPending,
			},
		}
	})
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	_, sys, _, _, prc := seedBasicInfra(t, h)

	// System FSM actions
	if res, err := h.svc.PauseSystem(ctx, MutateOptions{IdempotencyKey: "p1"}, sys.ID); err != nil || res.State != "paused" {
		t.Fatalf("PauseSystem=%+v err=%v", res, err)
	}
	// Pausing a paused system -> 409
	if _, err := h.svc.PauseSystem(ctx, MutateOptions{IdempotencyKey: "p2"}, sys.ID); err == nil {
		t.Fatal("expected 409 on double pause")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 409 {
		t.Fatalf("err=%v, want 409", err)
	}
	if res, err := h.svc.ResumeSystem(ctx, MutateOptions{IdempotencyKey: "r1"}, sys.ID); err != nil || res.State != "online" {
		t.Fatalf("ResumeSystem=%+v err=%v", res, err)
	}
	if res, err := h.svc.TestSystem(ctx, MutateOptions{IdempotencyKey: "t1"}, sys.ID); err != nil || res.State != "accepted" {
		t.Fatalf("TestSystem=%+v err=%v", res, err)
	}
	if res, err := h.svc.DrainSystem(ctx, MutateOptions{IdempotencyKey: "d1"}, sys.ID); err != nil || res.State != "draining" {
		t.Fatalf("DrainSystem=%+v err=%v", res, err)
	}
	gotPrc, _, err := h.svc.GetSystemPricing(ctx, sys.ID)
	if err != nil || gotPrc.ID != prc.ID {
		t.Fatalf("GetSystemPricing=%+v err=%v", gotPrc, err)
	}

	// SyncPricing -> Get -> Approve -> updates PlatformPolicy.Limits
	prop, err := h.svc.SyncPricing(ctx, MutateOptions{IdempotencyKey: "sp-1"})
	if err != nil || prop.State != domain.ProposalPending {
		t.Fatalf("SyncPricing=%+v err=%v", prop, err)
	}
	gotProp, err := h.svc.GetSyncProposal(ctx, prop.ID)
	if err != nil || gotProp.ID != prop.ID {
		t.Fatalf("GetSyncProposal=%+v err=%v", gotProp, err)
	}
	approved, err := h.svc.ApproveSyncProposal(ctx, MutateOptions{IdempotencyKey: "sp-app"}, prop.ID)
	if err != nil || approved.State != domain.ProposalApproved {
		t.Fatalf("ApproveSyncProposal=%+v err=%v", approved, err)
	}
	pol, _, err := h.svc.GetPlatformPolicy(ctx)
	if err != nil || pol.Limits[0].Value != 209715200 {
		t.Fatalf("policy limits not updated: %+v err=%v", pol.Limits, err)
	}
	// Reject after approve -> 409
	if _, err := h.svc.RejectSyncProposal(ctx, MutateOptions{IdempotencyKey: "sp-rej"}, prop.ID); err == nil {
		t.Fatal("expected 409 on rejecting approved proposal")
	}
	// Second proposal -> Reject
	prop2, err := h.svc.SyncPricing(ctx, MutateOptions{IdempotencyKey: "sp-2"})
	if err != nil {
		t.Fatal(err)
	}
	rejected, err := h.svc.RejectSyncProposal(ctx, MutateOptions{IdempotencyKey: "sp-rej-2"}, prop2.ID)
	if err != nil || rejected.State != domain.ProposalRejected {
		t.Fatalf("RejectSyncProposal=%+v err=%v", rejected, err)
	}
}

func TestRuleOrderEvaluateVersionsAndRollback(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	pool, sys, prf, src, _ := seedBasicInfra(t, h)

	r1, _, err := h.svc.CreateRule(ctx, MutateOptions{IdempotencyKey: "r1"}, domain.Rule{
		When: map[string]any{"a": 1}, Then: map[string]any{"tier": 1},
		PoolID: pool.ID, ApplyProfile: prf.ID, AllowedIsolation: []string{"moby-rootless"},
		Weights: map[string]float64{"fit": 1}, PsiThresholds: map[string]float64{},
	})
	if err != nil {
		t.Fatal(err)
	}
	r1.Preemption = true
	if r1, _, err = h.svc.PutRule(ctx, r1.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, r1); err != nil {
		t.Fatal(err)
	}

	// ListRuleVersions + RollbackRule
	vers, err := h.svc.ListRuleVersions(ctx, r1.ID, "", 10)
	if err != nil || len(vers.Items) != 2 {
		t.Fatalf("ListRuleVersions=%+v err=%v", vers, err)
	}
	rolled, newRev, err := h.svc.RollbackRule(ctx, MutateOptions{IdempotencyKey: "rb-1"}, r1.ID, 1)
	if err != nil || newRev != 3 || rolled.Preemption {
		t.Fatalf("RollbackRule rev=%d preemption=%v err=%v", newRev, rolled.Preemption, err)
	}

	// RuleOrder
	if err := h.store.CreateRuleOrder(ctx, json.RawMessage(`{"rule_ids":[]}`)); err != nil {
		t.Fatal(err)
	}
	ord, ordRev, err := h.svc.PutRuleOrder(ctx, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, RuleOrder{RuleIDs: []string{r1.ID}})
	if err != nil || ordRev != 2 || len(ord.RuleIDs) != 1 {
		t.Fatalf("PutRuleOrder=%+v rev=%d err=%v", ord, ordRev, err)
	}
	// Duplicate rule ID -> 422
	if _, _, err := h.svc.PutRuleOrder(ctx, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-2"`)}}, RuleOrder{RuleIDs: []string{r1.ID, r1.ID}}); err == nil {
		t.Fatal("expected 422 on duplicate rule ID")
	}

	// EvaluateRule (dry_run=true -> 0 writes, winner selected)
	evalJob := domain.Job{
		TenantID: "t1", PoolID: pool.ID, SourceID: src.ID, ProfileID: prf.ID,
		Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1, IdempotencyKey: "eval-1",
	}
	before := h.store.writes
	traceDry, err := h.svc.EvaluateRule(ctx, MutateOptions{IdempotencyKey: "ev-dry", DryRun: true}, evalJob)
	if err != nil || traceDry.ToSystemID == nil || *traceDry.ToSystemID != sys.ID || h.store.writes != before {
		t.Fatalf("DryRun EvaluateRule=%+v writes=%d/%d err=%v", traceDry, before, h.store.writes, err)
	}
	// Live EvaluateRule persists DecisionTrace
	traceLive, err := h.svc.EvaluateRule(ctx, MutateOptions{IdempotencyKey: "ev-live"}, evalJob)
	if err != nil || traceLive.ToSystemID == nil || *traceLive.ToSystemID != sys.ID {
		t.Fatalf("Live EvaluateRule=%+v err=%v", traceLive, err)
	}
	if _, _, err := h.store.Load(ctx, domain.KindDecisionTrace, traceLive.ID); err != nil {
		t.Fatalf("DecisionTrace not persisted: %v", err)
	}

	// DeadSelector path (pause system -> 0 eligible -> to_system_id == nil with candidates)
	if _, err := h.svc.PauseSystem(ctx, MutateOptions{IdempotencyKey: "p-dead"}, sys.ID); err != nil {
		t.Fatal(err)
	}
	traceDead, err := h.svc.EvaluateRule(ctx, MutateOptions{IdempotencyKey: "ev-dead", DryRun: true}, evalJob)
	if err != nil || traceDead.ToSystemID != nil || len(traceDead.Candidates) != 1 {
		t.Fatalf("DeadSelector EvaluateRule=%+v err=%v", traceDead, err)
	}
}

func TestJobIdempotencySagaDedupeDispatchAndWebhook(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	pol := seedPolicy(t, h, domain.DispatchShadow, domain.DedupeDropIfQueued)
	pool, _, prf, src, _ := seedBasicInfra(t, h)

	baseJob := domain.Job{
		TenantID: "t1", PoolID: pool.ID, SourceID: src.ID, ProfileID: prf.ID,
		Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1, IdempotencyKey: "logical-k1",
	}

	// CreateJob + Idempotent replay + Payload mismatch (422)
	j1, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-k1", TenantID: "t1"}, baseJob)
	if err != nil {
		t.Fatal(err)
	}
	jReplay, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-k1", TenantID: "t1"}, baseJob)
	if err != nil || jReplay.ID != j1.ID {
		t.Fatalf("Replay j=%+v want %s err=%v", jReplay, j1.ID, err)
	}
	diffJob := baseJob
	diffJob.Priority = 99
	if _, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-k1", TenantID: "t1"}, diffJob); err == nil {
		t.Fatal("expected 422 on idempotency mismatch")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 422 || ce.Code != ErrCodeIdempotencyMismatch {
		t.Fatalf("err=%v, want 422 ERR_IDEMPOTENCY_MISMATCH", err)
	}

	// DedupeDropIfQueued returns existing queued job under a new HTTP Idempotency-Key
	jDup, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-k2", TenantID: "t1"}, baseJob)
	if err != nil || jDup.ID != j1.ID {
		t.Fatalf("DropIfQueued=%+v want %s err=%v", jDup, j1.ID, err)
	}

	// Switch to DedupeSupersedeQueue + DispatchLive
	pol.DedupePolicy = domain.DedupeSupersedeQueue
	pol.DispatchMode = domain.DispatchLive
	if _, _, err := h.svc.PutPlatformPolicy(ctx, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, pol); err != nil {
		t.Fatal(err)
	}
	j2, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-k3", TenantID: "t1"}, baseJob)
	if err != nil || j2.ID == j1.ID {
		t.Fatalf("SupersedeQueue j2=%+v err=%v", j2, err)
	}
	oldJ1, _, err := h.svc.GetJob(ctx, j1.ID)
	if err != nil || oldJ1.State != domain.JobCancelled {
		t.Fatalf("superseded j1=%+v err=%v", oldJ1, err)
	}

	// Crash recovery after Phase 1 lock expires (>30s) when Phase 2 mark exists
	crashJob := baseJob
	crashJob.IdempotencyKey = "logical-crash"
	cID, _ := h.ids.NewEntityID(domain.KindJob)
	crashJob.ID = cID
	reqHash, _ := canonicalRequestHash("create:job", "", crashJob)
	scopedKey := "create:job::http-crash"
	if _, err := h.store.Begin(ctx, "t1", scopedKey, reqHash, cID, pool.ID, 30*time.Second); err != nil {
		t.Fatal(err)
	}
	now := h.clock.Now().UTC()
	crashJob.SchemaVersion, crashJob.Revision, crashJob.CreatedAt, crashJob.UpdatedAt, crashJob.State = domain.SchemaV1, 1, now, now, domain.JobQueued
	rawCrash, _ := json.Marshal(crashJob)
	if err := h.store.Create(ctx, domain.KindJob, rawCrash); err != nil {
		t.Fatal(err)
	}
	if err := h.store.MarkPoolJobMeta(ctx, pool.ID, cID); err != nil {
		t.Fatal(err)
	}
	h.clock.Advance(31 * time.Second)
	crashJobArg := baseJob
	crashJobArg.IdempotencyKey = "logical-crash"
	crashJobArg.ID = cID
	recovered, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-crash", TenantID: "t1"}, crashJobArg)
	if err != nil || recovered.ID != cID {
		t.Fatalf("recovered=%+v want %s err=%v", recovered, cID, err)
	}

	// ReceiveWebhook
	whRes, err := h.svc.ReceiveWebhook(ctx, MutateOptions{IdempotencyKey: "wh-1"}, src.ID, map[string]any{"event": "push", "priority": 2.0})
	if err != nil || whRes.State != "accepted" {
		t.Fatalf("ReceiveWebhook=%+v err=%v", whRes, err)
	}
	if _, err := h.svc.ReceiveWebhook(ctx, MutateOptions{IdempotencyKey: "wh-2"}, src.ID, map[string]any{"priority": 99.0}); err == nil {
		t.Fatal("expected 422 when webhook priority exceeds cron_priority_cap")
	}
}

func TestShadowAndCanaryDispatchOfferAttempts(t *testing.T) {
	for _, mode := range []domain.DispatchMode{domain.DispatchShadow, domain.DispatchCanary} {
		t.Run(string(mode), func(t *testing.T) {
			h := newTestControlHarness(t)
			ctx := context.Background()
			seedPolicy(t, h, mode, domain.DedupeNone)
			pool, sys, prf, src, _ := seedBasicInfra(t, h)

			job := domain.Job{
				TenantID: "t-shadow", PoolID: pool.ID, SourceID: src.ID, ProfileID: prf.ID,
				Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral,
				EstimatedUnits: 1, IdempotencyKey: "logical-" + string(mode),
			}
			created, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-" + string(mode), TenantID: "t-shadow"}, job)
			if err != nil {
				t.Fatal(err)
			}
			attempt, _, err := getEntity[domain.Attempt](ctx, h.svc, domain.KindAttempt, dispatchAttemptID(created.ID))
			if err != nil {
				t.Fatalf("%s dispatch did not create an attempt: %v", mode, err)
			}
			if attempt.SystemID != sys.ID || attempt.State != domain.AttemptOffered {
				t.Fatalf("attempt=%+v want offered on %s", attempt, sys.ID)
			}
			trace, _, err := getEntity[domain.DecisionTrace](ctx, h.svc, domain.KindDecisionTrace, dispatchTraceID(created.ID))
			if err != nil {
				t.Fatalf("%s dispatch did not persist placement trace: %v", mode, err)
			}
			if trace.ToSystemID == nil || *trace.ToSystemID != sys.ID || len(trace.Candidates) == 0 {
				t.Fatalf("trace=%+v want placement on %s", trace, sys.ID)
			}
			if reserved := h.store.poolReserved[pool.ID+":"+sys.ID]; reserved != 1 {
				t.Fatalf("poolReserved=%d want one reserved slot for %s", reserved, sys.ID)
			}
			offer, ok := h.store.poolOffers[pool.ID+":"+attempt.ID]
			if !ok || offer.jobID != created.ID || offer.systemID != sys.ID || offer.fenceToken < 1 || offer.leaseExpiresAtMs == 0 {
				t.Fatalf("pool offer=%+v ok=%v want reserved offered attempt %s on %s", offer, ok, attempt.ID, sys.ID)
			}
			if events := h.store.outboxEvents("attempt.offered"); len(events) != 1 {
				t.Fatalf("attempt.offered events=%+v want exactly one dispatch event", events)
			}
			if due, ok := h.store.poolActions[pool.ID+":"+attempt.ID]; !ok || due < 0 {
				t.Fatalf("pool lifecycle action due=%d ok=%v, want durable reconciliation obligation", due, ok)
			}
		})
	}
}

func TestUnknownDispatchModeDoesNotOffer(t *testing.T) {
	for name, mode := range map[string]domain.DispatchMode{"empty": "", "unknown": "future-mode"} {
		t.Run(name, func(t *testing.T) {
			h := newTestControlHarness(t)
			ctx := context.Background()
			seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
			pool, sys, prf, src, _ := seedBasicInfra(t, h)
			job := domain.Job{
				ID: deterministicEntityID(domain.KindJob, "unknown-mode", name), TenantID: "t-test", PoolID: pool.ID, SourceID: src.ID, ProfileID: prf.ID,
				Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1,
			}
			if err := h.svc.dispatchAcceptedJob(ctx, job, domain.PlatformPolicy{DispatchMode: mode}, nil); err != nil {
				t.Fatalf("unexpected dispatch error: %v", err)
			}
			if reserved := h.store.poolReserved[pool.ID+":"+sys.ID]; reserved != 0 || len(h.store.poolOffers) != 0 || len(h.store.outboxEvents("attempt.offered")) != 0 {
				t.Fatalf("unexpected dispatch: reserved=%d offers=%d", reserved, len(h.store.poolOffers))
			}
		})
	}
}

func TestShadowDoesNotDispatchPotentiallyMutatingHandoffModes(t *testing.T) {
	for _, handoff := range []domain.HandoffMode{domain.HandoffExternalCI, domain.HandoffHTTPBurst, domain.HandoffCD} {
		t.Run(string(handoff), func(t *testing.T) {
			h := newTestControlHarness(t)
			ctx := context.Background()
			seedPolicy(t, h, domain.DispatchShadow, domain.DedupeNone)
			pool, sys, prf, src, _ := seedBasicInfra(t, h)
			sys.HandoffModes = []domain.HandoffMode{domain.HandoffJITEphemeral, domain.HandoffExternalCI, domain.HandoffHTTPBurst, domain.HandoffCD}
			if _, _, err := h.svc.PutSystem(ctx, sys.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, sys); err != nil {
				t.Fatal(err)
			}

			job := domain.Job{
				TenantID: "t-shadow", PoolID: pool.ID, SourceID: src.ID, ProfileID: prf.ID,
				Priority: 1, TrustTier: "trusted", HandoffMode: handoff,
				EstimatedUnits: 1, IdempotencyKey: "logical-shadow-" + string(handoff),
			}
			if handoff == domain.HandoffCD {
				impact := controlTestImpact(h.clock.Now().UTC())
				impact.CurrentHeadSHA = impact.HeadSHA
				job.Impact = impact
			}
			created, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-shadow-" + string(handoff), TenantID: "t-shadow"}, job)
			if err != nil {
				t.Fatal(err)
			}
			if _, _, err := getEntity[domain.Attempt](ctx, h.svc, domain.KindAttempt, dispatchAttemptID(created.ID)); err == nil {
				t.Fatalf("shadow %s unexpectedly created attempt %s", handoff, dispatchAttemptID(created.ID))
			} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 404 {
				t.Fatalf("attempt lookup err=%v, want 404", err)
			}
		})
	}
}

func TestExpectedDispatchModeMismatchFailsBeforeAdmission(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchShadow, domain.DedupeNone)
	pool, _, prf, src, _ := seedBasicInfra(t, h)
	expected := domain.DispatchLive

	job := domain.Job{
		TenantID: "t-mode", PoolID: pool.ID, SourceID: src.ID, ProfileID: prf.ID,
		Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral,
		EstimatedUnits: 1, IdempotencyKey: "logical-mode-mismatch",
	}
	_, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-mode-mismatch", TenantID: "t-mode", ExpectedDispatchMode: &expected}, job)
	if err == nil {
		t.Fatal("mismatched expected dispatch mode was admitted")
	}
	if ce, ok := AsControlError(err); !ok || ce.StatusHint != 409 {
		t.Fatalf("err=%v, want 409 dispatch-mode conflict", err)
	}
	if len(h.store.entities[domain.KindJob]) != 0 {
		t.Fatalf("mismatched admission persisted jobs: %+v", h.store.entities[domain.KindJob])
	}

	expected = domain.DispatchShadow
	created, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-mode-mismatch", TenantID: "t-mode", ExpectedDispatchMode: &expected}, job)
	if err != nil {
		t.Fatalf("matching expected dispatch mode rejected after failed admission: %v", err)
	}
	if created.ID == "" {
		t.Fatalf("created job=%+v", created)
	}
}

func TestExpectedDispatchModeMismatchDuringRecoveryDoesNotDispatch(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	pol := seedPolicy(t, h, domain.DispatchShadow, domain.DedupeNone)
	pool, _, prf, src, _ := seedBasicInfra(t, h)
	clientJob := domain.Job{
		TenantID: "t-mode", PoolID: pool.ID, SourceID: src.ID, ProfileID: prf.ID,
		Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral,
		EstimatedUnits: 1, IdempotencyKey: "logical-mode-recovery",
	}
	assignedID, _ := h.ids.NewEntityID(domain.KindJob)
	reqHash, _ := canonicalRequestHash("create:job", "", clientJob)
	if _, err := h.store.Begin(ctx, "t-mode", "create:job::http-mode-recovery", reqHash, assignedID, pool.ID, 30*time.Second); err != nil {
		t.Fatal(err)
	}
	storedJob := clientJob
	storedJob.ID = assignedID
	now := h.clock.Now().UTC()
	storedJob.SchemaVersion, storedJob.Revision, storedJob.CreatedAt, storedJob.UpdatedAt, storedJob.State = domain.SchemaV1, 1, now, now, domain.JobQueued
	raw, _ := json.Marshal(storedJob)
	if err := h.store.Create(ctx, domain.KindJob, raw); err != nil {
		t.Fatal(err)
	}
	if err := h.store.MarkPoolJobMeta(ctx, pool.ID, assignedID); err != nil {
		t.Fatal(err)
	}
	h.clock.Advance(31 * time.Second)
	pol.DispatchMode = domain.DispatchLive
	if _, _, err := h.svc.PutPlatformPolicy(ctx, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, pol); err != nil {
		t.Fatal(err)
	}
	expected := domain.DispatchShadow
	_, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-mode-recovery", TenantID: "t-mode", ExpectedDispatchMode: &expected}, clientJob)
	if err == nil {
		t.Fatal("mismatched recovery was admitted")
	}
	if ce, ok := AsControlError(err); !ok || ce.StatusHint != 409 {
		t.Fatalf("err=%v, want 409 dispatch-mode conflict", err)
	}
	if len(h.store.poolOffers) != 0 || len(h.store.outboxEvents("attempt.offered")) != 0 {
		t.Fatalf("mismatched recovery dispatched offers=%d", len(h.store.poolOffers))
	}
	h.clock.Advance(31 * time.Second)
	expected = domain.DispatchLive
	recovered, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-mode-recovery", TenantID: "t-mode", ExpectedDispatchMode: &expected}, clientJob)
	if err != nil || recovered.ID != assignedID {
		t.Fatalf("recovered=%+v want %s err=%v", recovered, assignedID, err)
	}
}

func TestUnknownDispatchModeFailsClosedWithoutAttempt(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchMode("future-mode"), domain.DedupeNone)
	pool, _, prf, src, _ := seedBasicInfra(t, h)

	job := domain.Job{
		TenantID: "t-future", PoolID: pool.ID, SourceID: src.ID, ProfileID: prf.ID,
		Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral,
		EstimatedUnits: 1, IdempotencyKey: "logical-future-mode",
	}
	created, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-future-mode", TenantID: "t-future"}, job)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := getEntity[domain.Attempt](ctx, h.svc, domain.KindAttempt, dispatchAttemptID(created.ID)); err == nil {
		t.Fatalf("unknown dispatch mode unexpectedly created attempt %s", dispatchAttemptID(created.ID))
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 404 {
		t.Fatalf("attempt lookup err=%v, want 404", err)
	}
}

func TestApprovalPolicyAndConfigExportImport(t *testing.T) {
	h := newTestControlHarness(t, func(c *Config, _ *Dependencies) {
		c.ApprovalPolicy = ApprovalPolicy{
			ReviewerScopes:    []string{"control:approve"},
			DeployKeyPrefixes: []string{"deploy:prod:"},
			Required: map[domain.ApprovalAction]bool{
				domain.ApprovalSystemsDelete:   true,
				domain.ApprovalBudgetsIncrease: true,
				domain.ApprovalDeployProd:      true,
				domain.ApprovalDLQReplay:       true,
			},
		}
	})
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchShadow, domain.DedupeNone)
	pool, sys, prf, src, _ := seedBasicInfra(t, h)

	// 1. Guarded DeleteSystem -> ApprovalRequiredError (202)
	err := h.svc.DeleteSystem(ctx, sys.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}})
	var ar *ApprovalRequiredError
	if !errors.As(err, &ar) || ar.StatusCode() != 202 {
		t.Fatalf("DeleteSystem err=%v, want *ApprovalRequiredError", err)
	}
	// Calling again while pending returns the same pending approval
	err2 := h.svc.DeleteSystem(ctx, sys.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}})
	var ar2 *ApprovalRequiredError
	if !errors.As(err2, &ar2) || ar2.Approval.ID != ar.Approval.ID {
		t.Fatalf("second DeleteSystem err=%v", err2)
	}
	// Approve and retry DeleteSystem -> succeeds
	ap := ar.Approval
	ap.Status = domain.ApprovalApproved
	ap.Reviewer = ptrStr("admin")
	if _, _, err := h.svc.PutApproval(ctx, ap.ID, approvalDecisionOptions(`"rev-1"`), ap); err != nil {
		t.Fatal(err)
	}
	if err := h.svc.DeleteSystem(ctx, sys.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}); err != nil {
		t.Fatalf("approved DeleteSystem err=%v", err)
	}

	// 2. Guarded Budget increase -> 202 then approve -> 200
	bud, _, err := h.svc.CreateBudget(ctx, MutateOptions{IdempotencyKey: "b1"}, domain.Budget{
		Unit: domain.UnitCredits, Window: domain.WindowTotal, Limit: 50,
	})
	if err != nil {
		t.Fatal(err)
	}
	bud.Limit = 100
	_, _, err = h.svc.PutBudget(ctx, bud.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, bud)
	if !errors.As(err, &ar) {
		t.Fatalf("PutBudget increase err=%v, want ApprovalRequiredError", err)
	}
	ap = ar.Approval
	budgetApprovalID := ap.ID
	ap.Status = domain.ApprovalApproved
	if _, _, err := h.svc.PutApproval(ctx, ap.ID, approvalDecisionOptions(`"rev-1"`), ap); err != nil {
		t.Fatal(err)
	}
	budgetOpts := MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}
	if _, rev, err := h.svc.PutBudget(ctx, bud.ID, budgetOpts, bud); err != nil || rev != 2 {
		t.Fatalf("approved PutBudget rev=%d err=%v", rev, err)
	}
	consumed, _, err := h.svc.GetApproval(ctx, budgetApprovalID)
	if err != nil {
		t.Fatal(err)
	}
	if consumed.Consumption == nil || consumed.Consumption.Token == "" {
		t.Fatalf("approved mutation did not consume approval: %+v", consumed.Consumption)
	}
	// The exact same mutation may retry through the idempotent saga, but the
	// consumed approval must not authorize the next mutation on the resource.
	if _, rev, err := h.svc.PutBudget(ctx, bud.ID, budgetOpts, bud); err != nil || rev != 2 {
		t.Fatalf("exact PutBudget replay rev=%d err=%v", rev, err)
	}
	bud.Limit = 150
	_, _, err = h.svc.PutBudget(ctx, bud.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-2"`)}}, bud)
	var ar3 *ApprovalRequiredError
	if !errors.As(err, &ar3) || ar3.Approval.ID == budgetApprovalID {
		t.Fatalf("second PutBudget increase err=%v approval=%q, want fresh ApprovalRequiredError", err, budgetApprovalID)
	}

	// 3. Guarded deploy:prod ExclusiveLease -> 202
	_, _, err = h.svc.CreateExclusiveLease(ctx, MutateOptions{IdempotencyKey: "exl-prod"}, domain.ExclusiveLease{
		Key: "deploy:prod:api", HolderID: "deployer", FenceToken: 1, ExpiresAt: h.clock.Now().Add(time.Minute),
	})
	if !errors.As(err, &ar) {
		t.Fatalf("CreateExclusiveLease deploy:prod err=%v, want ApprovalRequiredError", err)
	}

	// 4. Guarded ReplayDLQ -> 202 then approve -> 202 accepted. The approval path
	// only needs an existing job; persist it directly so deleting the system above
	// cannot conflate dispatch placement with approval authorization.
	job := persistJobFixture(t, h, pool.ID, src.ID, prf.ID, "dlq-1")
	_, err = h.svc.ReplayDLQ(ctx, MutateOptions{IdempotencyKey: "dlq-op-1"}, job.ID)
	if !errors.As(err, &ar) {
		t.Fatalf("ReplayDLQ err=%v, want ApprovalRequiredError", err)
	}
	ap = ar.Approval
	ap.Status = domain.ApprovalApproved
	if _, _, err := h.svc.PutApproval(ctx, ap.ID, approvalDecisionOptions(`"rev-1"`), ap); err != nil {
		t.Fatal(err)
	}
	dlqRes, err := h.svc.ReplayDLQ(ctx, MutateOptions{IdempotencyKey: "dlq-op-2"}, job.ID)
	if err != nil || dlqRes.State != "accepted" {
		t.Fatalf("approved ReplayDLQ=%+v err=%v", dlqRes, err)
	}

	// 5. ExportConfig + ImportConfig (invalid bundle rejects all, dry_run writes 0, live bumps rev)
	bundle, err := h.svc.ExportConfig(ctx)
	if err != nil || len(bundle.Resources) == 0 {
		t.Fatalf("ExportConfig len=%d err=%v", len(bundle.Resources), err)
	}
	badBundle := ConfigBundle{Resources: append(append([]json.RawMessage(nil), bundle.Resources...), json.RawMessage(`{"id":"att_01ARZ3NDEKTSV4RRFFQ69G5FC0"}`))}
	if _, _, err := h.svc.ImportConfig(ctx, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, badBundle); err == nil {
		t.Fatal("expected 422 for Plane-2 Attempt in ConfigBundle")
	}
	// An imported approved Approval must not be able to bypass ApprovalPolicy gates.
	approvalBundle := ConfigBundle{Resources: append(append([]json.RawMessage(nil), bundle.Resources...), json.RawMessage(`{"id":"apr_01ARZ3NDEKTSV4RRFFQ69G5FAV","status":"approved","action":"deploy:prod:api","reviewer":"admin"}`))}
	if _, _, err := h.svc.ImportConfig(ctx, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, approvalBundle); err == nil {
		t.Fatal("expected 422 for Approval record in ConfigBundle")
	}

	beforeWrites := h.store.writes
	dryImport, dryRev, err := h.svc.ImportConfig(ctx, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}, DryRun: true}, bundle)
	if err != nil || dryImport.State != "validated" || dryRev != 2 || h.store.writes != beforeWrites {
		t.Fatalf("DryRun ImportConfig=%+v rev=%d writes=%d/%d err=%v", dryImport, dryRev, beforeWrites, h.store.writes, err)
	}

	liveImport, newRev, err := h.svc.ImportConfig(ctx, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, bundle)
	if err != nil || liveImport.State != "accepted" || newRev != 2 {
		t.Fatalf("Live ImportConfig=%+v rev=%d err=%v", liveImport, newRev, err)
	}
}
