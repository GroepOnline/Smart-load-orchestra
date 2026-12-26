package control

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func TestCreateJobRejectsClientOwnedNonQueuedInitialState(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	for _, state := range []domain.JobState{domain.JobRunning, domain.JobSucceeded} {
		_, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "job-state-" + string(state), TenantID: "t-state"}, domain.Job{
			TenantID: "t-state", PoolID: "polp_01KE5Q86002G7PT7N53C4F5A0S", SourceID: "src_01KE5Q8600YP1F1M7WM20HANKA", ProfileID: "prf_01KE5Q8600YP1F1M7WM20HANKA",
			Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1,
			IdempotencyKey: "job-idem-" + string(state), State: state,
		})
		if err == nil {
			t.Fatalf("state %s: expected rejection", state)
		}
		if ce, ok := AsControlError(err); !ok || ce.StatusHint != 422 {
			t.Fatalf("state %s err=%v, want 422", state, err)
		}
		_, _, retryErr := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "job-state-" + string(state), TenantID: "t-state"}, domain.Job{
			TenantID: "t-state", PoolID: "polp_01KE5Q86002G7PT7N53C4F5A0S", SourceID: "src_01KE5Q8600YP1F1M7WM20HANKA", ProfileID: "prf_01KE5Q8600YP1F1M7WM20HANKA",
			Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1,
			IdempotencyKey: "job-idem-" + string(state), State: state,
		})
		if ce, ok := AsControlError(retryErr); !ok || ce.StatusHint != 422 {
			t.Fatalf("state %s retry err=%v, want validation 422 rather than inflight conflict", state, retryErr)
		}
	}
}

func TestIdentityCapabilitiesAndPolicy(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()

	if _, err := h.svc.GetIdentity(ctx, nil); err == nil {
		t.Fatal("expected 401 on nil principal")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 401 || ce.Code != ErrCodeUnauthorized {
		t.Fatalf("err=%v, want 401 ERR_UNAUTHORIZED", err)
	}

	ident, err := h.svc.GetIdentity(ctx, &auth.Principal{Subject: "user-1", Scopes: []string{"control:write"}})
	if err != nil || ident.Subject != "user-1" || len(ident.Scopes) != 1 {
		t.Fatalf("GetIdentity=%+v err=%v", ident, err)
	}

	caps := h.svc.GetCapabilities(ctx)
	if caps.SchemaCount != 20 || len(caps.Planes) != 1 || caps.Planes[0] != domain.Control {
		t.Fatalf("GetCapabilities=%+v", caps)
	}

	if _, _, err := h.svc.GetPlatformPolicy(ctx); err == nil {
		t.Fatal("expected 404 before policy seeded")
	}
	pol := seedPolicy(t, h, domain.DispatchShadow, domain.DedupeNone)

	gotPol, rev, err := h.svc.GetPlatformPolicy(ctx)
	if err != nil || rev != 1 || gotPol.ID != pol.ID {
		t.Fatalf("GetPlatformPolicy rev=%d err=%v", rev, err)
	}

	// Dry-run policy update performs zero writes
	beforeWrites := h.store.writes
	pol.DispatchMode = domain.DispatchLive
	dryPol, dryRev, err := h.svc.PutPlatformPolicy(ctx, MutateOptions{
		Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)},
		DryRun:       true,
	}, pol)
	if err != nil || dryRev != 2 || dryPol.DispatchMode != domain.DispatchLive {
		t.Fatalf("DryRun PutPlatformPolicy rev=%d err=%v", dryRev, err)
	}
	if h.store.writes != beforeWrites {
		t.Fatalf("DryRun mutated store: writes %d -> %d", beforeWrites, h.store.writes)
	}

	// Invalid lease timing rejected with 422
	badPol := pol
	badPol.AcceptTTLMs = 100
	if _, _, err := h.svc.PutPlatformPolicy(ctx, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, badPol); err == nil {
		t.Fatal("expected lease timer violation")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 422 {
		t.Fatalf("bad timer err=%v, want 422", err)
	}

	// Live update increments revision
	h.clock.Advance(time.Minute)
	updated, newRev, err := h.svc.PutPlatformPolicy(ctx, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, pol)
	if err != nil || newRev != 2 || updated.DispatchMode != domain.DispatchLive {
		t.Fatalf("PutPlatformPolicy rev=%d err=%v", newRev, err)
	}
	// Stale revision -> 412
	if _, _, err := h.svc.PutPlatformPolicy(ctx, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, pol); err == nil {
		t.Fatal("expected 412 on stale If-Match")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 412 {
		t.Fatalf("stale err=%v, want 412", err)
	}
}

func TestSchemaDualPreconditionContract(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	doc := json.RawMessage(`{"type":"object","properties":{"x":{"type":"string"}}}`)

	// Neither header -> 428
	if _, err := h.svc.PutSchema(ctx, domain.KindPool, MutateOptions{}, doc); err == nil {
		t.Fatal("expected 428")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 428 {
		t.Fatalf("err=%v, want 428", err)
	}
	// Both headers -> 400
	if _, err := h.svc.PutSchema(ctx, domain.KindPool, MutateOptions{
		Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`), IfNoneMatch: ptrStr("*")},
	}, doc); err == nil {
		t.Fatal("expected 400")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 400 {
		t.Fatalf("err=%v, want 400", err)
	}

	// Dry-run create writes 0 times
	before := h.store.writes
	res, err := h.svc.PutSchema(ctx, domain.KindPool, MutateOptions{
		Precondition: Precondition{IfNoneMatch: ptrStr("*")},
		DryRun:       true,
	}, doc)
	if err != nil || !res.Created || res.Revision != 1 || h.store.writes != before {
		t.Fatalf("DryRun PutSchema=%+v writes=%d/%d err=%v", res, before, h.store.writes, err)
	}

	// Live create via If-None-Match: *
	res, err = h.svc.PutSchema(ctx, domain.KindPool, MutateOptions{
		Precondition: Precondition{IfNoneMatch: ptrStr("*")},
	}, doc)
	if err != nil || !res.Created || res.Revision != 1 {
		t.Fatalf("Create PutSchema=%+v err=%v", res, err)
	}
	// Second If-None-Match: * -> 412
	if _, err := h.svc.PutSchema(ctx, domain.KindPool, MutateOptions{
		Precondition: Precondition{IfNoneMatch: ptrStr("*")},
	}, doc); err == nil {
		t.Fatal("expected 412 on duplicate If-None-Match")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 412 {
		t.Fatalf("err=%v, want 412", err)
	}

	// GetSchema + Update via If-Match + DeleteSchema
	got, rev, err := h.svc.GetSchema(ctx, domain.KindPool)
	if err != nil || rev != 1 || string(got) != string(doc) {
		t.Fatalf("GetSchema rev=%d err=%v", rev, err)
	}
	res, err = h.svc.PutSchema(ctx, domain.KindPool, MutateOptions{
		Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)},
	}, doc)
	if err != nil || res.Created || res.Revision != 2 {
		t.Fatalf("Update PutSchema=%+v err=%v", res, err)
	}
	if err := h.svc.DeleteSchema(ctx, domain.KindPool, MutateOptions{
		Precondition: Precondition{IfMatch: ptrStr(`"rev-2"`)},
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := h.svc.GetSchema(ctx, domain.KindPool); err == nil {
		t.Fatal("expected 404 after DeleteSchema")
	}
}

func TestAllThirteenCRUDFamiliesAndAdapterType(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchShadow, domain.DedupeNone)
	now := h.clock.Now().UTC()

	// Seed an AdapterType (read-only via GetAdapterType)
	adtID, _ := h.ids.NewEntityID(domain.KindAdapterType)
	adt := domain.AdapterType{
		Envelope:     domain.Envelope{ID: adtID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Name:         domain.AdapterNodeDaemon,
		ConfigSchema: map[string]any{"type": "object"},
	}
	adtRaw, _ := json.Marshal(adt)
	if err := h.store.Create(ctx, domain.KindAdapterType, adtRaw); err != nil {
		t.Fatal(err)
	}
	if got, _, err := h.svc.GetAdapterType(ctx, adtID); err != nil || got.Name != domain.AdapterNodeDaemon {
		t.Fatalf("GetAdapterType by ID=%+v err=%v", got, err)
	}
	if got, _, err := h.svc.GetAdapterType(ctx, string(domain.AdapterNodeDaemon)); err != nil || got.ID != adtID {
		t.Fatalf("GetAdapterType by name=%+v err=%v", got, err)
	}

	// 1. Pool
	pool, rev, err := h.svc.CreatePool(ctx, MutateOptions{IdempotencyKey: "k-pool"}, domain.Pool{
		Name: "ci-amd64", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
	})
	if err != nil || rev != 1 {
		t.Fatalf("CreatePool rev=%d err=%v", rev, err)
	}
	if got, _, err := h.svc.GetPool(ctx, pool.ID); err != nil || got.Name != "ci-amd64" {
		t.Fatalf("GetPool=%+v err=%v", got, err)
	}
	pool.Name = "ci-amd64-v2"
	if pool, rev, err = h.svc.PutPool(ctx, pool.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, pool); err != nil || rev != 2 {
		t.Fatalf("PutPool rev=%d err=%v", rev, err)
	}
	if page, err := h.svc.ListPools(ctx, "", 10); err != nil || len(page.Items) != 1 {
		t.Fatalf("ListPools=%+v err=%v", page, err)
	}

	// 2. SecretRef
	sec, _, err := h.svc.CreateSecretRef(ctx, MutateOptions{IdempotencyKey: "k-sec"}, domain.SecretRef{
		Provider: domain.SecretEnv, ExternalURI: "env://TOKEN", RotationVersion: 1, AllowedBindings: []string{"cache"},
	})
	if err != nil {
		t.Fatal(err)
	}
	sec.RotationVersion = 2
	if sec, _, err = h.svc.PutSecretRef(ctx, sec.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, sec); err != nil {
		t.Fatal(err)
	}
	if _, _, err := h.svc.GetSecretRef(ctx, sec.ID); err != nil {
		t.Fatal(err)
	}
	if page, err := h.svc.ListSecretRefs(ctx, "", 10); err != nil || len(page.Items) != 1 {
		t.Fatalf("ListSecretRefs err=%v", err)
	}

	// 3. CacheStore
	csh, _, err := h.svc.CreateCacheStore(ctx, MutateOptions{IdempotencyKey: "k-csh"}, domain.CacheStore{
		Endpoint: "https://cache.invalid", Bucket: "b", SecretRef: sec.ID, PresignTTLSec: 60, PartSizeBytes: 5242880,
		NamespacePolicy: domain.NamespacePolicy{Trusted: "t/", Untrusted: "u/"},
	})
	if err != nil {
		t.Fatal(err)
	}
	csh.Bucket = "b2"
	if csh, _, err = h.svc.PutCacheStore(ctx, csh.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, csh); err != nil {
		t.Fatal(err)
	}
	if _, _, err := h.svc.GetCacheStore(ctx, csh.ID); err != nil {
		t.Fatal(err)
	}
	if page, err := h.svc.ListCacheStores(ctx, "", 10); err != nil || len(page.Items) != 1 {
		t.Fatalf("ListCacheStores err=%v", err)
	}

	// 4. ExecutionProfile
	prf, _, err := h.svc.CreateExecutionProfile(ctx, MutateOptions{IdempotencyKey: "k-prf"}, domain.ExecutionProfile{
		PreferredIsolationOrder: []string{"moby-rootless"},
		SpecsByIsolation:        map[string]map[string]any{"moby-rootless": {"image": "alpine"}},
		DefaultResources:        domain.Resources{CPUMillis: 1000, MemoryBytes: 1024},
		TimeoutSec:              300,
		CachePolicy:             "read-write",
		AllowedSecretRefs:       []string{sec.ID},
	})
	if err != nil {
		t.Fatal(err)
	}
	prf.TimeoutSec = 600
	if prf, _, err = h.svc.PutExecutionProfile(ctx, prf.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, prf); err != nil {
		t.Fatal(err)
	}
	if _, _, err := h.svc.GetExecutionProfile(ctx, prf.ID); err != nil {
		t.Fatal(err)
	}
	if page, err := h.svc.ListExecutionProfiles(ctx, "", 10); err != nil || len(page.Items) != 1 {
		t.Fatalf("ListExecutionProfiles err=%v", err)
	}

	// 5. Source
	src, _, err := h.svc.CreateSource(ctx, MutateOptions{IdempotencyKey: "k-src"}, domain.Source{
		TrustTier: "trusted", SecretRef: sec.ID, CronPriorityCap: 5, LabelMapping: map[string]string{"os": "linux"},
	})
	if err != nil {
		t.Fatal(err)
	}
	src.CronPriorityCap = 10
	if src, _, err = h.svc.PutSource(ctx, src.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, src); err != nil {
		t.Fatal(err)
	}
	if _, _, err := h.svc.GetSource(ctx, src.ID); err != nil {
		t.Fatal(err)
	}
	if page, err := h.svc.ListSources(ctx, "", 10); err != nil || len(page.Items) != 1 {
		t.Fatalf("ListSources err=%v", err)
	}

	// 6. Budget
	bud, _, err := h.svc.CreateBudget(ctx, MutateOptions{IdempotencyKey: "k-bud"}, domain.Budget{
		Unit: domain.UnitCredits, Window: domain.WindowRolling24h, Limit: 100,
	})
	if err != nil {
		t.Fatal(err)
	}
	if h.store.budLimits[bud.ID] != 100 {
		t.Fatalf("budget limit not projected: %d", h.store.budLimits[bud.ID])
	}
	bud.Limit = 200
	if bud, _, err = h.svc.PutBudget(ctx, bud.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, bud); err != nil {
		t.Fatal(err)
	}
	if _, _, err := h.svc.GetBudget(ctx, bud.ID); err != nil {
		t.Fatal(err)
	}
	if page, err := h.svc.ListBudgets(ctx, "", 10); err != nil || len(page.Items) != 1 {
		t.Fatalf("ListBudgets err=%v", err)
	}

	// 7. TenantQuota
	qta, _, err := h.svc.CreateTenantQuota(ctx, MutateOptions{IdempotencyKey: "k-qta"}, domain.TenantQuota{
		TenantID: "t1", MaxConcurrentJobs: 5, MaxQueuedJobs: 10, MaxBurstSpendUSD24h: 50, MaxAPIRPS: 100, MaxActiveWSStreams: 4,
	})
	if err != nil {
		t.Fatal(err)
	}
	qta.MaxQueuedJobs = 20
	if qta, _, err = h.svc.PutTenantQuota(ctx, qta.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, qta); err != nil {
		t.Fatal(err)
	}
	if _, _, err := h.svc.GetTenantQuota(ctx, qta.ID); err != nil {
		t.Fatal(err)
	}
	if page, err := h.svc.ListTenantQuotas(ctx, "", 10); err != nil || len(page.Items) != 1 {
		t.Fatalf("ListTenantQuotas err=%v", err)
	}

	// 8. System
	sys, _, err := h.svc.CreateSystem(ctx, MutateOptions{IdempotencyKey: "k-sys"}, domain.System{
		AdapterTypeID: adtID, PoolID: pool.ID, Tier: 1,
		Resources:          domain.Resources{CPUMillis: 4000, MemoryBytes: 4096},
		SupportedIsolation: []string{"moby-rootless"},
		HandoffModes:       []domain.HandoffMode{domain.HandoffJITEphemeral},
		Capabilities:       []string{"linux"},
		Labels:             []string{"amd64"},
		TrustPolicy:        "trusted",
		MaxConcurrency:     4,
		Status:             domain.SystemOnline,
	})
	if err != nil {
		t.Fatal(err)
	}
	if h.store.poolSys[pool.ID+":"+sys.ID] != "online" {
		t.Fatalf("pool system status not synced")
	}
	sys.MaxConcurrency = 8
	if sys, _, err = h.svc.PutSystem(ctx, sys.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, sys); err != nil {
		t.Fatal(err)
	}
	if _, _, err := h.svc.GetSystem(ctx, sys.ID); err != nil {
		t.Fatal(err)
	}
	if page, err := h.svc.ListSystems(ctx, "", 10); err != nil || len(page.Items) != 1 {
		t.Fatalf("ListSystems err=%v", err)
	}

	// 9. Rule
	rul, _, err := h.svc.CreateRule(ctx, MutateOptions{IdempotencyKey: "k-rul"}, domain.Rule{
		When: map[string]any{"branch": "main"}, Then: map[string]any{"tier": 1},
		PoolID: pool.ID, ApplyProfile: prf.ID, AllowedIsolation: []string{"moby-rootless"},
		Weights: map[string]float64{"fit": 1}, PsiThresholds: map[string]float64{},
	})
	if err != nil {
		t.Fatal(err)
	}
	rul.Preemption = true
	if rul, _, err = h.svc.PutRule(ctx, rul.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, rul); err != nil {
		t.Fatal(err)
	}
	if _, _, err := h.svc.GetRule(ctx, rul.ID); err != nil {
		t.Fatal(err)
	}
	if page, err := h.svc.ListRules(ctx, "", 10); err != nil || len(page.Items) != 1 {
		t.Fatalf("ListRules err=%v", err)
	}

	// 10. Job
	job, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-job", TenantID: "t1"}, domain.Job{
		TenantID: "t1", PoolID: pool.ID, SourceID: src.ID, ProfileID: prf.ID, Priority: 1,
		TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1, IdempotencyKey: "job-idem-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	job.Priority = 2
	putJobInput := job
	putJobOpts := MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}
	if job, _, err = h.svc.PutJob(ctx, job.ID, putJobOpts, job); err != nil {
		t.Fatal(err)
	}
	if replayed, replayRev, err := h.svc.PutJob(ctx, job.ID, putJobOpts, putJobInput); err != nil || replayRev != 2 || replayed.Priority != 2 {
		t.Fatalf("PutJob replay rev=%d value=%+v err=%v", replayRev, replayed, err)
	}
	if _, _, err := h.svc.GetJob(ctx, job.ID); err != nil {
		t.Fatal(err)
	}
	if page, err := h.svc.ListJobs(ctx, JobListFilter{}, "", 10); err != nil || len(page.Items) != 1 {
		t.Fatalf("ListJobs err=%v", err)
	}
	deleteJobOpts := MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-2"`)}}
	if err := h.svc.DeleteJob(ctx, job.ID, deleteJobOpts); err != nil {
		t.Fatal(err)
	}
	if err := h.svc.DeleteJob(ctx, job.ID, deleteJobOpts); err != nil {
		t.Fatalf("DeleteJob replay err=%v", err)
	}

	// 11. ExclusiveLease
	exl, _, err := h.svc.CreateExclusiveLease(ctx, MutateOptions{IdempotencyKey: "k-exl"}, domain.ExclusiveLease{
		Key: "deploy:staging:api", HolderID: "h1", FenceToken: 1, ExpiresAt: now.Add(time.Minute),
	})
	if err != nil {
		t.Fatal(err)
	}
	exl.ExpiresAt = now.Add(2 * time.Minute)
	if exl, _, err = h.svc.PutExclusiveLease(ctx, exl.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, exl); err != nil {
		t.Fatal(err)
	}
	if _, _, err := h.svc.GetExclusiveLease(ctx, exl.ID); err != nil {
		t.Fatal(err)
	}
	if page, err := h.svc.ListExclusiveLeases(ctx, "", 10); err != nil || len(page.Items) != 1 {
		t.Fatalf("ListExclusiveLeases err=%v", err)
	}

	// 12. Approval
	apr, _, err := h.svc.CreateApproval(ctx, MutateOptions{IdempotencyKey: "k-apr"}, domain.Approval{
		Action: domain.ApprovalSystemsDelete, ResourceID: sys.ID, Status: domain.ApprovalPending,
	})
	if err != nil {
		t.Fatal(err)
	}
	apr.Status = domain.ApprovalApproved
	apr.Reviewer = ptrStr("joep")
	if apr, _, err = h.svc.PutApproval(ctx, apr.ID, approvalDecisionOptions(`"rev-1"`), apr); err != nil {
		t.Fatal(err)
	}
	// Illegal terminal -> terminal transition rejected with 409
	aprBad := apr
	aprBad.Status = domain.ApprovalRejected
	if _, _, err := h.svc.PutApproval(ctx, apr.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-2"`)}}, aprBad); err == nil {
		t.Fatal("expected 409 on illegal approval transition")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 409 {
		t.Fatalf("err=%v, want 409", err)
	}
	if _, _, err := h.svc.GetApproval(ctx, apr.ID); err != nil {
		t.Fatal(err)
	}
	if page, err := h.svc.ListApprovals(ctx, ApprovalListFilter{}, "", 10); err != nil || len(page.Items) != 1 {
		t.Fatalf("ListApprovals err=%v", err)
	}

	// 13. WebhookDestination
	wh, _, err := h.svc.CreateWebhookDestination(ctx, MutateOptions{IdempotencyKey: "k-wh"}, domain.WebhookDestination{
		Endpoint: "https://hooks.invalid/ev", SecretRefs: []string{sec.ID}, EventTypes: []string{"job.queued"},
	})
	if err != nil {
		t.Fatal(err)
	}
	wh.EventTypes = []string{"job.queued", "system.paused"}
	if wh, _, err = h.svc.PutWebhookDestination(ctx, wh.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, wh); err != nil {
		t.Fatal(err)
	}
	if _, _, err := h.svc.GetWebhookDestination(ctx, wh.ID); err != nil {
		t.Fatal(err)
	}
	if page, err := h.svc.ListWebhookDestinations(ctx, "", 10); err != nil || len(page.Items) != 1 {
		t.Fatalf("ListWebhookDestinations err=%v", err)
	}

	// Deletes across all 13 families. The admitted job now creates live runtime
	// state in its own pool, so DeletePool is exercised on a separate empty pool;
	// rejecting a pool with active runtime state is covered by TestDeletePoolRejectsRuntimeState.
	deletablePool, _, err := h.svc.CreatePool(ctx, MutateOptions{IdempotencyKey: "k-pool-delete"}, domain.Pool{
		Name: "ci-amd64-delete", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
	})
	if err != nil {
		t.Fatal(err)
	}
	rev2 := Precondition{IfMatch: ptrStr(`"rev-2"`)}
	for _, fn := range []func() error{
		func() error { return h.svc.DeleteWebhookDestination(ctx, wh.ID, MutateOptions{Precondition: rev2}) },
		func() error { return h.svc.DeleteApproval(ctx, apr.ID, MutateOptions{Precondition: rev2}) },
		func() error { return h.svc.DeleteExclusiveLease(ctx, exl.ID, MutateOptions{Precondition: rev2}) },
		func() error { return h.svc.DeleteJob(ctx, job.ID, MutateOptions{Precondition: rev2}) },
		func() error { return h.svc.DeleteRule(ctx, rul.ID, MutateOptions{Precondition: rev2}) },
		func() error { return h.svc.DeleteSystem(ctx, sys.ID, MutateOptions{Precondition: rev2}) },
		func() error { return h.svc.DeleteTenantQuota(ctx, qta.ID, MutateOptions{Precondition: rev2}) },
		func() error { return h.svc.DeleteBudget(ctx, bud.ID, MutateOptions{Precondition: rev2}) },
		func() error { return h.svc.DeleteSource(ctx, src.ID, MutateOptions{Precondition: rev2}) },
		func() error { return h.svc.DeleteExecutionProfile(ctx, prf.ID, MutateOptions{Precondition: rev2}) },
		func() error { return h.svc.DeleteCacheStore(ctx, csh.ID, MutateOptions{Precondition: rev2}) },
		func() error { return h.svc.DeleteSecretRef(ctx, sec.ID, MutateOptions{Precondition: rev2}) },
		func() error {
			return h.svc.DeletePool(ctx, deletablePool.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}})
		},
	} {
		if err := fn(); err != nil {
			t.Fatalf("Delete failed: %v", err)
		}
	}
	var _ = errors.Is
}

func TestDeletePoolRejectsRuntimeState(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	pool, _, err := h.svc.CreatePool(ctx, MutateOptions{
		IdempotencyKey: "create-runtime-pool-delete-guard",
		Precondition:   Precondition{IfNoneMatch: ptrStr("*")},
	}, domain.Pool{Name: "runtime-delete-guard", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}}})
	if err != nil {
		t.Fatal(err)
	}
	sysID, err := h.ids.NewEntityID(domain.KindSystem)
	if err != nil {
		t.Fatal(err)
	}
	jobID, err := h.ids.NewEntityID(domain.KindJob)
	if err != nil {
		t.Fatal(err)
	}
	attemptID, err := h.ids.NewEntityID(domain.KindAttempt)
	if err != nil {
		t.Fatal(err)
	}
	sys := domain.System{
		Envelope:      domain.Envelope{ID: sysID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: h.clock.Now(), UpdatedAt: h.clock.Now()},
		AdapterTypeID: "adt_01ARZ3NDEKTSV4RRFFQ69G5FAA", PoolID: pool.ID, Tier: 1,
		Resources: domain.Resources{CPUMillis: 1000, MemoryBytes: 1024}, SupportedIsolation: []string{"moby-rootless"},
		HandoffModes: []domain.HandoffMode{domain.HandoffJITEphemeral}, MaxConcurrency: 1, Status: domain.SystemOnline,
	}
	if err := h.store.SyncPoolSystem(ctx, sys, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := h.store.OfferAttempt(ctx, redisstore.OfferAttemptInput{
		PoolID: pool.ID, SystemID: sysID, AttemptID: attemptID, JobID: jobID,
		HandoffMode: domain.HandoffJITEphemeral, Isolation: "moby-rootless", EstimatedUnits: 1,
		Resources: domain.Resources{CPUMillis: 100, MemoryBytes: 100}, AcceptTTL: time.Second,
	}, redisstore.Pin{}); err != nil {
		t.Fatal(err)
	}
	err = h.svc.DeletePool(ctx, pool.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}})
	ce, ok := AsControlError(err)
	if !ok || ce.Code != ErrCodeStateConflict {
		t.Fatalf("delete with runtime state err=%v, want state conflict", err)
	}
	if _, _, err := h.svc.GetPool(ctx, pool.ID); err != nil {
		t.Fatalf("guarded pool was deleted: %v", err)
	}
}

func TestPutDeleteMutationJournalReplay(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	pool := domain.Pool{Name: "journal-replay", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}}}
	created, _, err := h.svc.CreatePool(ctx, MutateOptions{
		IdempotencyKey: "create-journal-replay",
		Precondition:   Precondition{IfNoneMatch: ptrStr("*")},
	}, pool)
	if err != nil {
		t.Fatal(err)
	}
	created.Name = "journal-replay-updated"
	putOpts := MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}
	updated, rev, err := h.svc.PutPool(ctx, created.ID, putOpts, created)
	if err != nil || rev != 2 {
		t.Fatalf("initial put rev=%d err=%v", rev, err)
	}
	beforeEvents := len(h.store.outbox)
	replayed, replayRev, err := h.svc.PutPool(ctx, created.ID, putOpts, created)
	if err != nil || replayRev != 2 || replayed.Name != updated.Name {
		t.Fatalf("replay put rev=%d value=%+v err=%v", replayRev, replayed, err)
	}
	if len(h.store.outbox) != beforeEvents {
		t.Fatalf("replay duplicated outbox event: before=%d after=%d", beforeEvents, len(h.store.outbox))
	}

	deleteOpts := MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-2"`)}}
	if err := h.svc.DeletePool(ctx, created.ID, deleteOpts); err != nil {
		t.Fatal(err)
	}
	beforeEvents = len(h.store.outbox)
	if err := h.svc.DeletePool(ctx, created.ID, deleteOpts); err != nil {
		t.Fatalf("delete replay err=%v", err)
	}
	if len(h.store.outbox) != beforeEvents {
		t.Fatalf("delete replay duplicated outbox event: before=%d after=%d", beforeEvents, len(h.store.outbox))
	}
}

func TestCompletedDeleteReplayDoesNotDeleteRecreatedIncarnation(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolID := "polp_01ARZ3NDEKTSV4RRFFQ69G5FB4"
	pool := domain.Pool{
		Envelope: domain.Envelope{ID: poolID},
		Name:     "delete-recreate-original",
		Tiers:    []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
	}
	if _, _, err := h.svc.CreatePool(ctx, MutateOptions{
		IdempotencyKey: "create-delete-recreate-original",
		Precondition:   Precondition{IfNoneMatch: ptrStr("*")},
	}, pool); err != nil {
		t.Fatal(err)
	}
	deleteOpts := MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}
	if err := h.svc.DeletePool(ctx, poolID, deleteOpts); err != nil {
		t.Fatal(err)
	}
	pool.Name = "delete-recreate-recreated"
	if _, _, err := h.svc.CreatePool(ctx, MutateOptions{
		IdempotencyKey: "create-delete-recreate-recreated",
		Precondition:   Precondition{IfNoneMatch: ptrStr("*")},
	}, pool); err != nil {
		t.Fatal(err)
	}
	if err := h.svc.DeletePool(ctx, poolID, deleteOpts); err != nil {
		t.Fatalf("completed delete replay err=%v", err)
	}
	recreated, rev, err := h.svc.GetPool(ctx, poolID)
	if err != nil {
		t.Fatalf("recreated incarnation missing: %v", err)
	}
	if rev != 1 || recreated.Name != "delete-recreate-recreated" {
		t.Fatalf("recreated incarnation changed rev=%d value=%+v", rev, recreated)
	}
}

func TestCompletedPutReplayDoesNotUpdateRecreatedIncarnation(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolID := "polp_01ARZ3NDEKTSV4RRFFQ69G5FB5"
	pool := domain.Pool{
		Envelope: domain.Envelope{ID: poolID},
		Name:     "put-recreate-original",
		Tiers:    []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
	}
	created, _, err := h.svc.CreatePool(ctx, MutateOptions{
		IdempotencyKey: "create-put-recreate-original",
		Precondition:   Precondition{IfNoneMatch: ptrStr("*")},
	}, pool)
	if err != nil {
		t.Fatal(err)
	}
	created.Name = "put-recreate-updated"
	putOpts := MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}
	if _, rev, err := h.svc.PutPool(ctx, poolID, putOpts, created); err != nil || rev != 2 {
		t.Fatalf("initial put rev=%d err=%v", rev, err)
	}
	if err := h.svc.DeletePool(ctx, poolID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-2"`)}}); err != nil {
		t.Fatal(err)
	}
	pool.Name = "put-recreate-recreated"
	if _, _, err := h.svc.CreatePool(ctx, MutateOptions{
		IdempotencyKey: "create-put-recreate-recreated",
		Precondition:   Precondition{IfNoneMatch: ptrStr("*")},
	}, pool); err != nil {
		t.Fatal(err)
	}
	replayed, replayRev, err := h.svc.PutPool(ctx, poolID, putOpts, created)
	if err != nil || replayRev != 2 || replayed.Name != "put-recreate-updated" {
		t.Fatalf("completed put replay rev=%d value=%+v err=%v", replayRev, replayed, err)
	}
	recreated, rev, err := h.svc.GetPool(ctx, poolID)
	if err != nil {
		t.Fatalf("recreated incarnation missing: %v", err)
	}
	if rev != 1 || recreated.Name != "put-recreate-recreated" {
		t.Fatalf("recreated incarnation changed rev=%d value=%+v", rev, recreated)
	}
}

func TestDeleteJournalLifecycleDistinguishesRecreatedIncarnation(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolID := "polp_01ARZ3NDEKTSV4RRFFQ69G5FB6"
	pool := domain.Pool{
		Envelope: domain.Envelope{ID: poolID},
		Name:     "life-current",
		Tiers:    []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
	}
	createOpts := MutateOptions{IdempotencyKey: "create-life-current-explicit", Precondition: Precondition{IfNoneMatch: ptrStr("*")}}
	if _, _, err := h.svc.CreatePool(ctx, createOpts, pool); err != nil {
		t.Fatal(err)
	}
	firstLifecycle, err := h.store.LoadLifecycle(ctx, domain.KindPool, poolID)
	if err != nil || firstLifecycle != "1" {
		t.Fatalf("first lifecycle=%q err=%v", firstLifecycle, err)
	}
	deleteOpts := MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}
	if err := h.svc.DeletePool(ctx, poolID, deleteOpts); err != nil {
		t.Fatal(err)
	}
	pool.Name = "life-current-recreated"
	recreateOpts := MutateOptions{IdempotencyKey: "create-life-current-recreated-explicit", Precondition: Precondition{IfNoneMatch: ptrStr("*")}}
	if _, _, err := h.svc.CreatePool(ctx, recreateOpts, pool); err != nil {
		t.Fatal(err)
	}
	if err := h.store.Remove(ctx, domain.KindPool, poolID, 1); err != nil {
		t.Fatal(err)
	}
	current, err := journalProjectionIsCurrent(ctx, h.svc, domain.KindPool, poolID, "delete", 0, firstLifecycle)
	if err != nil {
		t.Fatal(err)
	}
	if current {
		t.Fatal("first-incarnation delete journal still current after recreation cycle")
	}
	secondLifecycle, err := h.store.LoadLifecycle(ctx, domain.KindPool, poolID)
	if err != nil || secondLifecycle != "2" {
		t.Fatalf("second lifecycle=%q err=%v", secondLifecycle, err)
	}
	current, err = journalProjectionIsCurrent(ctx, h.svc, domain.KindPool, poolID, "delete", 0, secondLifecycle)
	if err != nil || !current {
		t.Fatalf("second-incarnation delete journal current=%v err=%v", current, err)
	}
}

func TestPublishMutationJournalsRestoresLostEvent(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	pool, _, err := h.svc.CreatePool(ctx, MutateOptions{
		IdempotencyKey: "create-journal-publish",
		Precondition:   Precondition{IfNoneMatch: ptrStr("*")},
	}, domain.Pool{Name: "journal-publish", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}}})
	if err != nil {
		t.Fatal(err)
	}
	pool.Name = "journal-publish-updated"
	if _, _, err := h.svc.PutPool(ctx, pool.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, pool); err != nil {
		t.Fatal(err)
	}
	var updateIdx int
	var updateID string
	for i, ev := range h.store.outbox {
		if ev.Type == "pool.updated" {
			updateIdx = i
			updateID = ev.ID
		}
	}
	if updateID == "" {
		t.Fatal("missing pool.updated event")
	}
	h.store.outbox = append(h.store.outbox[:updateIdx], h.store.outbox[updateIdx+1:]...)
	var mutationID string
	for id := range h.store.journalPend[domain.KindPool] {
		mutationID = id
	}
	if mutationID == "" {
		t.Fatal("missing mutation journal")
	}
	h.store.journalPend[domain.KindPool][mutationID] = true
	published, err := h.svc.PublishMutationJournals(ctx, 10)
	if err != nil || published != 1 {
		t.Fatalf("published=%d err=%v", published, err)
	}
	found := false
	for _, ev := range h.store.outbox {
		if ev.ID == updateID {
			found = true
		}
	}
	if !found || h.store.journalPend[domain.KindPool][mutationID] {
		t.Fatalf("event restored=%v pending=%v", found, h.store.journalPend[domain.KindPool][updateID])
	}
}

func TestPublishMutationJournalsReplaysProjection(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	bud, _, err := h.svc.CreateBudget(ctx, MutateOptions{IdempotencyKey: "journal-projection"}, domain.Budget{
		Unit: domain.UnitCredits, Window: domain.WindowRolling24h, Limit: 100,
	})
	if err != nil {
		t.Fatal(err)
	}
	bud.Limit = 200
	if _, _, err := h.svc.PutBudget(ctx, bud.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, bud); err != nil {
		t.Fatal(err)
	}
	if h.store.budLimits[bud.ID] != 200 {
		t.Fatalf("initial projection limit=%d", h.store.budLimits[bud.ID])
	}

	// Simulate a crash after the atomic commit: the post-commit projection and
	// the event were lost while the journal stayed pending.
	h.store.budLimits[bud.ID] = 100
	var lostID string
	for i, ev := range h.store.outbox {
		if ev.Type == "budget.updated" {
			lostID = ev.ID
			h.store.outbox = append(h.store.outbox[:i], h.store.outbox[i+1:]...)
			break
		}
	}
	if lostID == "" {
		t.Fatal("missing budget.updated event")
	}
	var journalID string
	for id := range h.store.journalPend[domain.KindBudget] {
		journalID = id
	}
	if journalID == "" {
		t.Fatal("missing budget mutation journal")
	}
	h.store.journalPend[domain.KindBudget][journalID] = true
	published, err := h.svc.PublishMutationJournals(ctx, 10)
	if err != nil || published != 1 {
		t.Fatalf("published=%d err=%v", published, err)
	}
	if got := h.store.budLimits[bud.ID]; got != 200 {
		t.Fatalf("projection after replay limit=%d, want 200", got)
	}
	found := false
	for _, ev := range h.store.outbox {
		if ev.ID == lostID {
			found = true
		}
	}
	if !found {
		t.Fatal("journal replay did not restore lost event")
	}
}

func TestPublishMutationJournalsSkipsCorruptEntry(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	bud, _, err := h.svc.CreateBudget(ctx, MutateOptions{IdempotencyKey: "journal-corrupt"}, domain.Budget{
		Unit: domain.UnitCredits, Window: domain.WindowRolling24h, Limit: 100,
	})
	if err != nil {
		t.Fatal(err)
	}
	bud.Limit = 200
	if _, _, err := h.svc.PutBudget(ctx, bud.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, bud); err != nil {
		t.Fatal(err)
	}
	var journalID string
	for id := range h.store.journalPend[domain.KindBudget] {
		journalID = id
	}
	if journalID == "" {
		t.Fatal("missing budget mutation journal")
	}
	h.store.journalPend[domain.KindBudget][journalID] = true

	// A corrupt journal in an earlier kind must not abort replay of healthy
	// journals in later kinds.
	h.store.journals[domain.KindAdapterType] = map[string]json.RawMessage{
		"corrupt": json.RawMessage(`{"version":`),
	}
	h.store.journalPend[domain.KindAdapterType] = map[string]bool{"corrupt": true}
	published, err := h.svc.PublishMutationJournals(ctx, 10)
	if err != nil || published != 1 {
		t.Fatalf("published=%d err=%v", published, err)
	}
	if h.store.journalPend[domain.KindBudget][journalID] {
		t.Fatal("healthy journal stayed pending after corrupt entry")
	}
}

func TestStaleMutationRecoveryDoesNotRollBackProjection(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	bud, _, err := h.svc.CreateBudget(ctx, MutateOptions{IdempotencyKey: "journal-stale"}, domain.Budget{
		Unit: domain.UnitCredits, Window: domain.WindowRolling24h, Limit: 100,
	})
	if err != nil {
		t.Fatal(err)
	}
	first := bud
	first.Limit = 200
	if _, rev, err := h.svc.PutBudget(ctx, bud.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, first); err != nil || rev != 2 {
		t.Fatalf("first put rev=%d err=%v", rev, err)
	}
	second := first
	second.Limit = 300
	if _, rev, err := h.svc.PutBudget(ctx, bud.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-2"`)}}, second); err != nil || rev != 3 {
		t.Fatalf("second put rev=%d err=%v", rev, err)
	}
	if got := h.store.budLimits[bud.ID]; got != 300 {
		t.Fatalf("projection limit=%d, want 300", got)
	}

	// A delayed retry of the first put must not replay its post-commit
	// projection over the newer live state.
	if _, _, err := h.svc.PutBudget(ctx, bud.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, first); err != nil {
		t.Fatalf("stale retry err=%v", err)
	}
	if got := h.store.budLimits[bud.ID]; got != 300 {
		t.Fatalf("stale recovery rolled projection back to %d", got)
	}
}

func TestCompletedMutationRecoveryDoesNotRepublishAckedEvent(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	bud, _, err := h.svc.CreateBudget(ctx, MutateOptions{IdempotencyKey: "journal-complete-dup"}, domain.Budget{
		Unit: domain.UnitCredits, Window: domain.WindowRolling24h, Limit: 100,
	})
	if err != nil {
		t.Fatal(err)
	}
	first := bud
	first.Limit = 200
	if _, _, err := h.svc.PutBudget(ctx, bud.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, first); err != nil {
		t.Fatal(err)
	}

	// The outbox consumer acknowledged the published update. A retry of the
	// already-completed mutation must return the journaled response without
	// re-appending the acknowledged event or replaying post-commit projections.
	h.store.outbox = nil
	writes := h.store.writes
	if _, rev, err := h.svc.PutBudget(ctx, bud.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, first); err != nil || rev != 2 {
		t.Fatalf("completed retry rev=%d err=%v", rev, err)
	}
	if len(h.store.outbox) != 0 {
		t.Fatalf("completed retry re-appended %d events", len(h.store.outbox))
	}
	if h.store.writes != writes {
		t.Fatalf("completed retry replayed writes: before=%d after=%d", writes, h.store.writes)
	}
}

func TestDryRunDoesNotRecoverOrPublishMutationJournal(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	bud, _, err := h.svc.CreateBudget(ctx, MutateOptions{IdempotencyKey: "journal-dryrun"}, domain.Budget{
		Unit: domain.UnitCredits, Window: domain.WindowRolling24h, Limit: 100,
	})
	if err != nil {
		t.Fatal(err)
	}
	first := bud
	first.Limit = 200
	if _, _, err := h.svc.PutBudget(ctx, bud.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, first); err != nil {
		t.Fatal(err)
	}

	h.store.outbox = nil
	writes := h.store.writes
	_, _, err = h.svc.PutBudget(ctx, bud.ID, MutateOptions{
		Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)},
		DryRun:       true,
	}, first)
	if err == nil {
		t.Fatal("dry-run with stale revision unexpectedly succeeded")
	}
	if len(h.store.outbox) != 0 {
		t.Fatalf("dry-run published %d events", len(h.store.outbox))
	}
	if h.store.writes != writes {
		t.Fatalf("dry-run replayed writes: before=%d after=%d", writes, h.store.writes)
	}
}

func TestPublishMutationJournalsReplaysRuleVersionProjection(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	pool, _, prf, _, _ := seedBasicInfra(t, h)
	rule, _, err := h.svc.CreateRule(ctx, MutateOptions{IdempotencyKey: "journal-rule-projection"}, domain.Rule{
		When: map[string]any{}, Then: map[string]any{}, PoolID: pool.ID, ApplyProfile: prf.ID,
		AllowedIsolation: []string{"moby-rootless"}, Weights: map[string]float64{}, PsiThresholds: map[string]float64{},
	})
	if err != nil {
		t.Fatal(err)
	}
	rule.Preemption = true
	if _, _, err := h.svc.PutRule(ctx, rule.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, rule); err != nil {
		t.Fatal(err)
	}
	if _, ok := h.store.ruleVersions[rule.ID][2]; !ok {
		t.Fatal("missing initial revision-2 projection")
	}

	// Simulate a crash after the atomic commit but before the post-commit rule
	// history projection and event publication completed.
	delete(h.store.ruleVersions[rule.ID], 2)
	for i, ev := range h.store.outbox {
		if ev.Type == "rule.updated" {
			h.store.outbox = append(h.store.outbox[:i], h.store.outbox[i+1:]...)
			break
		}
	}
	var journalID string
	for id := range h.store.journalPend[domain.KindRule] {
		journalID = id
	}
	if journalID == "" {
		t.Fatal("missing rule mutation journal")
	}
	h.store.journalPend[domain.KindRule][journalID] = true

	published, err := h.svc.PublishMutationJournals(ctx, 10)
	if err != nil || published != 1 {
		t.Fatalf("published=%d err=%v", published, err)
	}
	if _, ok := h.store.ruleVersions[rule.ID][2]; !ok {
		t.Fatal("journal replay did not restore rule revision-2 projection")
	}
}

func TestDryRunDoesNotRecoverOrPublishJobMutationJournal(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchShadow, domain.DedupeNone)
	pool, _, prf, src, _ := seedBasicInfra(t, h)
	job, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "journal-job-dryrun-create", TenantID: "t1"}, domain.Job{
		TenantID: "t1", PoolID: pool.ID, SourceID: src.ID, ProfileID: prf.ID, Priority: 1,
		TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1, IdempotencyKey: "journal-job-dryrun-logical",
	})
	if err != nil {
		t.Fatal(err)
	}
	first := job
	first.Priority = 2
	if _, _, err := h.svc.PutJob(ctx, job.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, first); err != nil {
		t.Fatal(err)
	}

	h.store.outbox = nil
	writes := h.store.writes
	_, _, err = h.svc.PutJob(ctx, job.ID, MutateOptions{
		Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)},
		DryRun:       true,
	}, first)
	if err == nil {
		t.Fatal("job dry-run with stale revision unexpectedly succeeded")
	}
	if len(h.store.outbox) != 0 {
		t.Fatalf("job dry-run published %d events", len(h.store.outbox))
	}
	if h.store.writes != writes {
		t.Fatalf("job dry-run replayed writes: before=%d after=%d", writes, h.store.writes)
	}
}

func TestWorkerLeaseReleaseProjectionConvergesAfterFenceSuperseded(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	key := "worker:smart-ci-evidence:projection"
	first, _, err := h.svc.AcquireWorkerLease(ctx, key, "holder-a", 10_000)
	if err != nil {
		t.Fatalf("AcquireWorkerLease err=%v", err)
	}
	h.clock.Advance(11 * time.Second)
	second, _, err := h.svc.AcquireWorkerLease(ctx, key, "holder-b", 10_000)
	if err != nil || second.FenceToken != 2 {
		t.Fatalf("post-expiry AcquireWorkerLease lease=%+v err=%v", second, err)
	}
	if err := h.svc.ReleaseWorkerLease(ctx, first.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}); err != nil {
		t.Fatalf("stale worker lease release did not converge: %v", err)
	}
	h.store.mu.Lock()
	cur := h.store.leases[key]
	h.store.mu.Unlock()
	if cur.state != "held" || cur.holder != "holder-b" || cur.fence != 2 {
		t.Fatalf("stale release touched newer lease state=%+v", cur)
	}
}

func TestWorkerLeaseAcquireRenewUsesAtomicFenceAndServerTTL(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	key := "worker:smart-ci-evidence:projection"

	acquired, rev, err := h.svc.AcquireWorkerLease(ctx, key, "holder-a", 10_000)
	if err != nil || rev != 1 || acquired.Key != key || acquired.HolderID != "holder-a" || acquired.FenceToken != 1 {
		t.Fatalf("AcquireWorkerLease lease=%+v rev=%d err=%v", acquired, rev, err)
	}
	if !acquired.ExpiresAt.Equal(h.clock.Now().UTC().Add(10 * time.Second)) {
		t.Fatalf("server ttl expiry=%v", acquired.ExpiresAt)
	}
	if _, _, err := h.svc.AcquireWorkerLease(ctx, key, "holder-a", 10_000); err == nil {
		t.Fatal("same-holder reentry accepted")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 409 {
		t.Fatalf("same-holder reentry err=%v, want 409", err)
	}
	if _, _, err := h.svc.AcquireWorkerLease(ctx, "deploy:dev:api", "holder-b", 10_000); err == nil {
		t.Fatal("deploy key accepted by worker acquisition")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 422 {
		t.Fatalf("deploy acquisition err=%v, want 422", err)
	}

	h.clock.Advance(5 * time.Second)
	renewed, rev, err := h.svc.RenewWorkerLease(ctx, acquired.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, 10_000)
	if err != nil || rev != 2 || renewed.FenceToken != 1 || !renewed.ExpiresAt.Equal(h.clock.Now().UTC().Add(10*time.Second)) {
		t.Fatalf("RenewWorkerLease lease=%+v rev=%d err=%v", renewed, rev, err)
	}
	if _, _, err := h.svc.RenewWorkerLease(ctx, acquired.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, 10_000); err == nil {
		t.Fatal("stale renewal accepted")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 412 {
		t.Fatalf("stale renewal err=%v, want 412", err)
	}
	if err := h.svc.ReleaseWorkerLease(ctx, acquired.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-2"`)}}); err != nil {
		t.Fatalf("ReleaseWorkerLease err=%v", err)
	}
	if _, _, err := h.svc.GetExclusiveLease(ctx, acquired.ID); err == nil {
		t.Fatal("released worker lease entity remains as current state")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 404 {
		t.Fatalf("released lease read err=%v, want 404", err)
	}
	if err := h.svc.ReleaseWorkerLease(ctx, acquired.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-2"`)}}); err == nil {
		t.Fatal("second release accepted before client-side 404 convergence")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 404 {
		t.Fatalf("second release err=%v, want 404", err)
	}
	reacquired, _, err := h.svc.AcquireWorkerLease(ctx, key, "holder-b", 10_000)
	if err != nil || reacquired.FenceToken != 2 {
		t.Fatalf("post-release AcquireWorkerLease lease=%+v err=%v", reacquired, err)
	}
}
