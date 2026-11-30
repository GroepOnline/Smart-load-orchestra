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

func TestConfigAndDependenciesValidation(t *testing.T) {
	h := newTestControlHarness(t)
	validCfg := h.cfg
	validDeps := Dependencies{
		Entities: h.store, Aux: h.store, Leases: h.store, Outbox: h.store,
		Idempotency: h.store, Validator: newTestSchemaValidator(t), Clock: h.clock, IDs: h.ids,
	}

	badConfigs := []func(*Config){
		func(c *Config) { c.Planes = nil },
		func(c *Config) { c.SchemaCount = 0 },
		func(c *Config) { c.IdemInflightTTL = 0 },
		func(c *Config) { c.IdemDoneTTL = 0 },
		func(c *Config) { c.DefaultPageLimit = 0 },
		func(c *Config) { c.MaxPageLimit = 1 },
		func(c *Config) { c.EventShardCount = 0 },
		func(c *Config) { c.DefaultDispatchMode = "bad" },
		func(c *Config) { c.DefaultDedupePolicy = "bad" },
		func(c *Config) {
			c.ApprovalPolicy.Required = map[domain.ApprovalAction]bool{domain.ApprovalDeployProd: true}
		},
		func(c *Config) {
			c.ApprovalPolicy.Required = map[domain.ApprovalAction]bool{domain.ApprovalDeployProd: true}
			c.ApprovalPolicy.DeployKeyPrefixes = []string{"deploy:prod:", ""}
		},
		func(c *Config) {
			c.ApprovalPolicy.Required = map[domain.ApprovalAction]bool{domain.ApprovalDeployProd: true}
			c.ApprovalPolicy.DeployKeyPrefixes = []string{"deploy:secure:"}
		},
		func(c *Config) {
			c.ApprovalPolicy.DeployKeyPrefixes = []string{"deploy:prod:"}
		},
		func(c *Config) { c.ILBPolicy.EWMADecay = 0 },
	}
	for i, mutate := range badConfigs {
		cfg := validCfg
		mutate(&cfg)
		if _, err := NewService(cfg, validDeps); err == nil {
			t.Fatalf("badConfigs[%d] accepted", i)
		}
	}

	badDeps := []func(*Dependencies){
		func(d *Dependencies) { d.Entities = nil },
		func(d *Dependencies) { d.Aux = nil },
		func(d *Dependencies) { d.Leases = nil },
		func(d *Dependencies) { d.Outbox = nil },
		func(d *Dependencies) { d.Idempotency = nil },
		func(d *Dependencies) { d.Validator = nil },
		func(d *Dependencies) { d.Clock = nil },
		func(d *Dependencies) { d.IDs = nil },
	}
	for i, mutate := range badDeps {
		deps := validDeps
		mutate(&deps)
		if _, err := NewService(validCfg, deps); err == nil {
			t.Fatalf("badDeps[%d] accepted", i)
		}
	}
}

func TestTranslateErrorMappings(t *testing.T) {
	if translateError(nil) != nil {
		t.Fatal("nil translated to non-nil")
	}
	errRaw := errors.New("opaque")
	if got := translateError(errRaw); got != errRaw {
		t.Fatalf("unknown error rewritten: %v", got)
	}
	ce := badRequest("bad", nil)
	if translateError(ce) != ce {
		t.Fatal("ControlError rewritten")
	}
	ar := &ApprovalRequiredError{Approval: domain.Approval{Envelope: domain.Envelope{ID: "apr_1"}}}
	if translateError(ar) != ar || ar.StatusCode() != 202 || !strings.Contains(ar.Error(), "apr_1") {
		t.Fatal("ApprovalRequiredError mismatch")
	}
	_ = (&ControlError{Code: ErrCodeBadRequest, StatusHint: 400, Title: "Bad"}).Error()

	cases := []struct {
		in     error
		status int
		code   ErrorCode
	}{
		{redisstore.ErrNotFound, 404, ErrCodeNotFound},
		{redisstore.ErrAlreadyExists, 412, ErrCodePreconditionFailed},
		{redisstore.ErrRevisionMismatch, 412, ErrCodePreconditionFailed},
		{redisstore.ErrPreconditionRequired, 428, ErrCodePreconditionRequired},
		{redisstore.ErrIdempotencyInflight, 409, ErrCodeIdempotencyConflict},
		{redisstore.ErrIdempotencyMismatch, 422, ErrCodeIdempotencyMismatch},
		{redisstore.ErrLeaseHeld, 409, ErrCodeStateConflict},
		{redisstore.ErrNoLease, 409, ErrCodeStateConflict},
		{redisstore.ErrFenceMismatch, 409, ErrCodeFenceMismatch},
		{domain.ErrFenceMismatch, 409, ErrCodeFenceMismatch},
		{domain.ErrLeaseExpired, 409, ErrCodeLeaseExpired},
		{redisstore.ErrNotHolder, 403, ErrCodeForbidden},
		{domain.ErrIllegalTransition, 409, ErrCodeStateConflict},
		{domain.ErrValidation, 422, ErrCodeUnprocessable},
		{ilb.ErrAdmission, 422, ErrCodeUnprocessable},
		{ilb.ErrDeadSelector, 422, ErrCodeUnprocessable},
		{redisstore.ErrBudgetExceeded, 429, ErrCodeBudgetExceeded},
		{redisstore.ErrBadInput, 400, ErrCodeBadRequest},
	}
	for _, tc := range cases {
		got, ok := AsControlError(translateError(tc.in))
		if !ok || got.StatusHint != tc.status || got.Code != tc.code {
			t.Fatalf("translate(%v) = %+v, want status=%d code=%s", tc.in, got, tc.status, tc.code)
		}
	}
}

func TestJobQuotaBudgetAndInflightConflict(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchCanary, domain.DedupeNone)
	pool, _, prf, src, _ := seedBasicInfra(t, h)

	// Budget exhausted -> 429
	bud, _, err := h.svc.CreateBudget(ctx, MutateOptions{IdempotencyKey: "bud-ex"}, domain.Budget{
		Unit: domain.UnitCredits, Window: domain.WindowRolling24h, Limit: 10, Spent: 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	jBud := domain.Job{
		TenantID: "t-quota", PoolID: pool.ID, SourceID: src.ID, ProfileID: prf.ID,
		Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1, IdempotencyKey: "j-b1", BudgetID: &bud.ID,
	}
	if _, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-b1", TenantID: "t-quota"}, jBud); err == nil {
		t.Fatal("expected 429 on exhausted budget")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 429 || ce.Code != ErrCodeBudgetExceeded {
		t.Fatalf("err=%v, want 429 ERR_BUDGET_EXCEEDED", err)
	}

	// TenantQuota max_queued_jobs -> 429
	if _, _, err := h.svc.CreateTenantQuota(ctx, MutateOptions{IdempotencyKey: "q-1"}, domain.TenantQuota{
		TenantID: "t-quota", MaxConcurrentJobs: 1, MaxQueuedJobs: 1,
	}); err != nil {
		t.Fatal(err)
	}
	jOk := domain.Job{
		TenantID: "t-quota", PoolID: pool.ID, SourceID: src.ID, ProfileID: prf.ID,
		Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1, IdempotencyKey: "j-q1",
	}
	if _, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-q1", TenantID: "t-quota"}, jOk); err != nil {
		t.Fatal(err)
	}
	jOk2 := jOk
	jOk2.IdempotencyKey = "j-q2"
	if _, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-q2", TenantID: "t-quota"}, jOk2); err == nil {
		t.Fatal("expected 429 on TenantQuota max_queued_jobs")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 429 || ce.Code != ErrCodeQuotaExceeded {
		t.Fatalf("err=%v, want 429 ERR_QUOTA_EXCEEDED", err)
	}

	// Inflight Idempotency-Key -> 409 ERR_IDEMPOTENCY_CONFLICT
	reqHash, _ := canonicalRequestHash("create:job", "", jOk2)
	if _, err := h.store.Begin(ctx, "t-quota", "create:job::k-inflight", reqHash, "job_x", pool.ID, time.Minute); err != nil {
		t.Fatal(err)
	}
	if _, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-inflight", TenantID: "t-quota"}, jOk2); err == nil {
		t.Fatal("expected 409 on inflight key")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 409 || ce.Code != ErrCodeIdempotencyConflict {
		t.Fatalf("err=%v, want 409 ERR_IDEMPOTENCY_CONFLICT", err)
	}
}

func TestEdgeValidationAndErrors(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()

	// Invalid page limit -> 400
	if _, err := h.svc.ListPools(ctx, "", 9999); err == nil {
		t.Fatal("expected 400 on excessive limit")
	}
	// Missing Idempotency-Key -> 400
	if _, _, err := h.svc.CreatePool(ctx, MutateOptions{}, domain.Pool{Name: "x"}); err == nil {
		t.Fatal("expected 400 on empty Idempotency-Key")
	}
	// DryRun CreatePool performs zero writes and leaves key clean
	before := h.store.writes
	if _, _, err := h.svc.CreatePool(ctx, MutateOptions{IdempotencyKey: "dry-pool", DryRun: true}, domain.Pool{
		Name: "dry", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementBinpack}},
	}); err != nil {
		t.Fatal(err)
	}
	if h.store.writes != before {
		t.Fatalf("DryRun CreatePool mutated store: %d -> %d", before, h.store.writes)
	}
	// PutPool with mismatched ID -> 400
	p, _, err := h.svc.CreatePool(ctx, MutateOptions{IdempotencyKey: "p-live"}, domain.Pool{
		Name: "p1", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
	})
	if err != nil {
		t.Fatal(err)
	}
	pBad := p
	pBad.ID = "polp_01ARZ3NDEKTSV4RRFFQ69G5FZZ"
	if _, _, err := h.svc.PutPool(ctx, p.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, pBad); err == nil {
		t.Fatal("expected 400 on path/body ID mismatch")
	}
	// Bad ETag -> 400, missing ETag -> 428
	if _, _, err := h.svc.PutPool(ctx, p.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr("bad")}}, p); err == nil {
		t.Fatal("expected 400 on malformed ETag")
	}
	if _, _, err := h.svc.PutPool(ctx, p.ID, MutateOptions{}, p); err == nil {
		t.Fatal("expected 428 on missing ETag")
	}
	// PutSchema invalid kind / non-object JSON
	if _, err := h.svc.PutSchema(ctx, "unknown", MutateOptions{Precondition: Precondition{IfNoneMatch: ptrStr("*")}}, json.RawMessage(`{}`)); err == nil {
		t.Fatal("expected 400 on unknown schema kind")
	}
	if _, err := h.svc.PutSchema(ctx, domain.KindPool, MutateOptions{Precondition: Precondition{IfNoneMatch: ptrStr("*")}}, json.RawMessage(`[]`)); err == nil {
		t.Fatal("expected 422 on non-object schema")
	}
	if _, _, err := h.svc.GetAdapterType(ctx, "unknown"); err == nil {
		t.Fatal("expected 404 on unknown adapter type")
	}
	// SyncPricing without PricingSource or policy sync_proposal -> 422
	if _, err := h.svc.SyncPricing(ctx, MutateOptions{IdempotencyKey: "sp-none"}); err == nil {
		t.Fatal("expected 422 without pricing source")
	}
	// TestSystem prober error -> 422
	hErr := newTestControlHarness(t, func(_ *Config, d *Dependencies) {
		d.Prober = stubProber{err: errors.New("unreachable")}
	})
	_, sys, _, _, _ := seedBasicInfra(t, hErr)
	if _, err := hErr.svc.TestSystem(ctx, MutateOptions{IdempotencyKey: "probe-err"}, sys.ID); err == nil {
		t.Fatal("expected 422 when probe fails")
	}
	// GetSystemPricing when RateCardRef nil -> 404
	sysNoRC, _, err := hErr.svc.GetSystem(ctx, sys.ID)
	if err != nil {
		t.Fatal(err)
	}
	sysNoRC.RateCardRef = nil
	if _, _, err := hErr.svc.PutSystem(ctx, sys.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, sysNoRC); err != nil {
		t.Fatal(err)
	}
	if _, _, err := hErr.svc.GetSystemPricing(ctx, sys.ID); err == nil {
		t.Fatal("expected 404 when RateCardRef nil")
	}
}

func TestAdditionalBranchesCoverage(t *testing.T) {
	h := newTestControlHarness(t, func(c *Config, _ *Dependencies) {
		c.ILBPolicy.SourceClassCaps = map[string]int64{"blocked": 0}
	})
	ctx := context.Background()

	// ImportConfig without policy -> 404
	if _, _, err := h.svc.ImportConfig(ctx, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, ConfigBundle{Resources: []json.RawMessage{}}); err == nil {
		t.Fatal("expected 404 when no policy or config rev exists")
	}
	pol := seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	pol.Limits = append(pol.Limits, domain.Limit{
		Name: "gpu_quota", Value: 10, Unit: "gpus",
		SyncProposal: &domain.LimitSyncProposal{
			CurrentLimit: 10, ProposedLimit: 25, Source: "https://rates.invalid/gpu", ObservedAt: h.clock.Now().UTC(),
		},
	})
	pol, polRev, err := h.svc.PutPlatformPolicy(ctx, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, pol)
	if err != nil || polRev != 2 {
		t.Fatal(err)
	}

	// SyncPricing using inline PlatformPolicy SyncProposal (PricingSource == nil)
	prop, err := h.svc.SyncPricing(ctx, MutateOptions{IdempotencyKey: "sp-inline"})
	if err != nil || prop.ProposedLimit != 25 {
		t.Fatalf("inline SyncPricing=%+v err=%v", prop, err)
	}
	if _, err := h.svc.SyncPricing(ctx, MutateOptions{IdempotencyKey: "sp-inline-dry", DryRun: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.svc.GetSyncProposal(ctx, ""); err == nil {
		t.Fatal("expected 400 on empty proposal id")
	}
	if _, err := h.svc.GetSyncProposal(ctx, "missing"); err == nil {
		t.Fatal("expected 404 on missing proposal")
	}
	if _, err := h.svc.ApproveSyncProposal(ctx, MutateOptions{IdempotencyKey: "sp-dry-app", DryRun: true}, prop.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := h.svc.ApproveSyncProposal(ctx, MutateOptions{IdempotencyKey: "sp-app-2"}, prop.ID); err != nil {
		t.Fatal(err)
	}

	// Seed infra + Rule without RuleOrder -> matchRuleForPool scans KindRule
	pool, sys, prf, src, _ := seedBasicInfra(t, h)
	bud, _, err := h.svc.CreateBudget(ctx, MutateOptions{IdempotencyKey: "bud-cov"}, domain.Budget{
		Unit: domain.UnitCredits, Window: domain.WindowTotal, Limit: 100,
	})
	if err != nil {
		t.Fatal(err)
	}
	sys.BudgetRef = &bud.ID
	burst := int64(5)
	sys.MaxBurstStartsPerMinute = &burst
	if sys, _, err = h.svc.PutSystem(ctx, sys.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, sys); err != nil {
		t.Fatal(err)
	}
	if _, _, err := h.svc.CreateRule(ctx, MutateOptions{IdempotencyKey: "rul-scan"}, domain.Rule{
		When: map[string]any{}, Then: map[string]any{},
		PoolID: pool.ID, ApplyProfile: prf.ID, AllowedIsolation: []string{"moby-rootless"},
		Weights: map[string]float64{"fit": 1}, PsiThresholds: map[string]float64{},
	}); err != nil {
		t.Fatal(err)
	}
	disk := int64(1024)
	evalJob := domain.Job{
		TenantID: "t1", PoolID: pool.ID, SourceID: src.ID, ProfileID: prf.ID,
		Priority: 1, TrustTier: "blocked", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1, IdempotencyKey: "ev-cov",
		BudgetID:          &bud.ID,
		ResourcesOverride: &domain.Resources{CPUMillis: 100, MemoryBytes: 100, DiskBytes: &disk},
	}
	tr, err := h.svc.EvaluateRule(ctx, MutateOptions{IdempotencyKey: "ev-adm", DryRun: true}, evalJob)
	if err != nil || tr.ToSystemID != nil {
		t.Fatalf("Admission trace=%+v err=%v", tr, err)
	}

	// Rule versions & rollback error paths
	if _, err := h.svc.ListRuleVersions(ctx, "bad", "", 10); err == nil {
		t.Fatal("expected 400")
	}
	if _, err := h.svc.ListRuleVersions(ctx, "rul_01ARZ3NDEKTSV4RRFFQ69G5FZZ", "", 10); err == nil {
		t.Fatal("expected 404")
	}
	if _, _, err := h.svc.RollbackRule(ctx, MutateOptions{IdempotencyKey: "rb-bad"}, "bad", 1); err == nil {
		t.Fatal("expected 400")
	}
	if _, _, err := h.svc.RollbackRule(ctx, MutateOptions{IdempotencyKey: "rb-0"}, "rul_01ARZ3NDEKTSV4RRFFQ69G5FZZ", 0); err == nil {
		t.Fatal("expected 400")
	}
	if _, _, err := h.svc.PutRuleOrder(ctx, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, RuleOrder{RuleIDs: []string{}}); err == nil {
		t.Fatal("expected 404 when rule order uninitialized")
	}
	if _, _, err := h.svc.PutRuleOrder(ctx, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, RuleOrder{RuleIDs: []string{"rul_01ARZ3NDEKTSV4RRFFQ69G5FZZ"}}); err == nil {
		t.Fatal("expected 422 on unknown rule ID")
	}

	// Export + ImportConfig creating new pool + updating existing system + budget
	bundle, err := h.svc.ExportConfig(ctx)
	if err != nil {
		t.Fatal(err)
	}
	newPoolID, _ := h.ids.NewEntityID(domain.KindPool)
	now := h.clock.Now().UTC()
	newPoolRaw, _ := json.Marshal(domain.Pool{
		Envelope: domain.Envelope{ID: newPoolID, SchemaVersion: domain.SchemaV1, Revision: 99, CreatedAt: now, UpdatedAt: now},
		Name:     "imported-pool", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementBinpack}},
	})
	bundle.Resources = append(bundle.Resources, newPoolRaw)
	// Current policy revision is 3 (1 -> PutPlatformPolicy -> 2 -> ApproveSyncProposal -> 3)
	if _, newRev, err := h.svc.ImportConfig(ctx, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-3"`)}}, bundle); err != nil || newRev != 4 {
		t.Fatalf("ImportConfig newRev=%d err=%v", newRev, err)
	}
	if importedPool, importedRev, err := h.svc.GetPool(ctx, newPoolID); err != nil || importedRev != 1 || importedPool.Revision != 1 {
		t.Fatalf("imported pool revision=%d etag=%d err=%v", importedPool.Revision, importedRev, err)
	}
	// Second ImportConfig uses ConfigRevision (now 4)
	if _, newRev, err := h.svc.ImportConfig(ctx, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-4"`)}}, bundle); err != nil || newRev != 5 {
		t.Fatalf("second ImportConfig newRev=%d err=%v", newRev, err)
	}
	if importedPool, importedRev, err := h.svc.GetPool(ctx, newPoolID); err != nil || importedRev != 2 || importedPool.Revision != 2 {
		t.Fatalf("reimported pool revision=%d etag=%d err=%v", importedPool.Revision, importedRev, err)
	}
	if _, _, err := h.svc.ImportConfig(ctx, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, bundle); err == nil {
		t.Fatal("expected 412 on stale ImportConfig")
	}
	if _, _, err := h.svc.ImportConfig(ctx, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-5"`)}}, ConfigBundle{}); err == nil {
		t.Fatal("expected 422 on nil resources")
	}

	// Pagination + DryRun Put/Delete + ExclusiveLease expired Delete + CreateJob DryRun
	if _, _, err := h.svc.CreatePool(ctx, MutateOptions{IdempotencyKey: "p-pag-2"}, domain.Pool{
		Name: "p2", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
	}); err != nil {
		t.Fatal(err)
	}
	page1, err := h.svc.ListPools(ctx, "", 1)
	if err != nil || len(page1.Items) != 1 || page1.NextCursor == "" {
		t.Fatalf("ListPools page1=%+v err=%v", page1, err)
	}
	before := h.store.writes
	pool.Name = "dry-put"
	if _, _, err := h.svc.PutPool(ctx, pool.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-3"`)}, DryRun: true}, pool); err != nil {
		t.Fatal(err)
	}
	if err := h.svc.DeletePool(ctx, pool.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-3"`)}, DryRun: true}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "j-dry", DryRun: true}, domain.Job{
		TenantID: "t1", PoolID: pool.ID, SourceID: src.ID, ProfileID: prf.ID, Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1, IdempotencyKey: "j-dry-id",
	}); err != nil {
		t.Fatal(err)
	}
	if h.store.writes != before {
		t.Fatalf("DryRun mutated store: %d -> %d", before, h.store.writes)
	}

	exl, _, err := h.svc.CreateExclusiveLease(ctx, MutateOptions{IdempotencyKey: "exl-exp"}, domain.ExclusiveLease{
		Key: "deploy:qa:web", HolderID: "h1", FenceToken: 1, ExpiresAt: now.Add(5 * time.Second),
	})
	if err != nil {
		t.Fatal(err)
	}
	h.clock.Advance(10 * time.Second)
	if err := h.svc.DeleteExclusiveLease(ctx, exl.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}); err != nil {
		t.Fatalf("DeleteExclusiveLease after expiry err=%v", err)
	}
	if _, err := h.svc.ReceiveWebhook(ctx, MutateOptions{IdempotencyKey: "wh-dry", DryRun: true}, src.ID, map[string]any{"x": 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.svc.ReceiveWebhook(ctx, MutateOptions{IdempotencyKey: "wh-bad"}, "bad", map[string]any{}); err == nil {
		t.Fatal("expected 400")
	}
	if _, err := h.svc.ReceiveWebhook(ctx, MutateOptions{IdempotencyKey: "wh-nil"}, src.ID, nil); err == nil {
		t.Fatal("expected 400 on nil webhook payload")
	}
	if _, err := h.svc.ReplayDLQ(ctx, MutateOptions{IdempotencyKey: "dlq-bad"}, "bad"); err == nil {
		t.Fatal("expected 400")
	}
}

func TestMoreErrorAndEdgeCoverage(t *testing.T) {
	h := newTestControlHarness(t, func(c *Config, _ *Dependencies) {
		c.DefaultPageLimit = 1
		c.MaxPageLimit = 1
		c.ApprovalPolicy = ApprovalPolicy{
			ReviewerScopes:    []string{"control:approve"},
			DeployKeyPrefixes: []string{"deploy:prod:"},
			Required: map[domain.ApprovalAction]bool{
				domain.ApprovalDeployProd: true,
			},
		}
	})
	ctx := context.Background()
	now := h.clock.Now().UTC()

	// Schema error branches
	if _, _, err := h.svc.GetSchema(ctx, "invalid"); err == nil {
		t.Fatal("expected 400")
	}
	if _, err := h.svc.PutSchema(ctx, domain.KindPool, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, json.RawMessage(`{}`)); err == nil {
		t.Fatal("expected 404 on missing schema")
	}
	if _, err := h.svc.PutSchema(ctx, domain.KindPool, MutateOptions{Precondition: Precondition{IfNoneMatch: ptrStr("bad")}}, json.RawMessage(`{}`)); err == nil {
		t.Fatal("expected 400 on If-None-Match != *")
	}
	if _, err := h.svc.PutSchema(ctx, domain.KindPool, MutateOptions{Precondition: Precondition{IfNoneMatch: ptrStr("*")}}, json.RawMessage(`{}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := h.svc.PutSchema(ctx, domain.KindPool, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-9"`)}}, json.RawMessage(`{}`)); err == nil {
		t.Fatal("expected 412 on stale schema")
	}
	if err := h.svc.DeleteSchema(ctx, "invalid", MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}); err == nil {
		t.Fatal("expected 400")
	}
	if err := h.svc.DeleteSchema(ctx, domain.KindPool, MutateOptions{}); err == nil {
		t.Fatal("expected 428")
	}
	if err := h.svc.DeleteSchema(ctx, domain.KindRule, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}); err == nil {
		t.Fatal("expected 404")
	}
	if err := h.svc.DeleteSchema(ctx, domain.KindPool, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-9"`)}}); err == nil {
		t.Fatal("expected 412")
	}
	if err := h.svc.DeleteSchema(ctx, domain.KindPool, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}, DryRun: true}); err != nil {
		t.Fatal(err)
	}

	// GetAdapterType empty & valid-but-missing multi-page
	if _, _, err := h.svc.GetAdapterType(ctx, ""); err == nil {
		t.Fatal("expected 400")
	}
	for _, name := range []domain.AdapterName{domain.AdapterMobyRootless, domain.AdapterLinuxSandbox} {
		id, _ := h.ids.NewEntityID(domain.KindAdapterType)
		raw, _ := json.Marshal(domain.AdapterType{
			Envelope: domain.Envelope{ID: id, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
			Name:     name, ConfigSchema: map[string]any{},
		})
		if err := h.store.Create(ctx, domain.KindAdapterType, raw); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := h.svc.GetAdapterType(ctx, string(domain.AdapterHTTPBurst)); err == nil {
		t.Fatal("expected 404 when adapter not registered")
	}

	// PutPlatformPolicy mismatched ID & missing precondition
	pol := seedPolicy(t, h, domain.DispatchShadow, domain.DedupeNone)
	if _, _, err := h.svc.PutPlatformPolicy(ctx, MutateOptions{}, pol); err == nil {
		t.Fatal("expected 428")
	}
	polBad := pol
	polBad.ID = "pol_01ARZ3NDEKTSV4RRFFQ69G5FZZ"
	if _, _, err := h.svc.PutPlatformPolicy(ctx, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, polBad); err == nil {
		t.Fatal("expected 400 on mismatched policy ID")
	}

	// CRUD error branches (bad ID, missing, stale, validation, recovering non-job)
	if _, _, err := h.svc.GetPool(ctx, "bad"); err == nil {
		t.Fatal("expected 400")
	}
	if _, _, err := h.svc.CreatePool(ctx, MutateOptions{IdempotencyKey: "bad-id"}, domain.Pool{Envelope: domain.Envelope{ID: "bad"}}); err == nil {
		t.Fatal("expected 422 on bad ID")
	}
	if _, _, err := h.svc.PutPool(ctx, "bad", MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, domain.Pool{}); err == nil {
		t.Fatal("expected 400")
	}
	if _, _, err := h.svc.PutPool(ctx, "polp_01ARZ3NDEKTSV4RRFFQ69G5FZZ", MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, domain.Pool{}); err == nil {
		t.Fatal("expected 404")
	}
	if err := h.svc.DeletePool(ctx, "bad", MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}); err == nil {
		t.Fatal("expected 400")
	}
	if err := h.svc.DeletePool(ctx, "polp_01ARZ3NDEKTSV4RRFFQ69G5FZZ", MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}); err == nil {
		t.Fatal("expected 404")
	}
	pCreated, _, err := h.svc.CreatePool(ctx, MutateOptions{IdempotencyKey: "p-ok"}, domain.Pool{
		Name: "p1", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := h.svc.PutPool(ctx, pCreated.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-9"`)}}, pCreated); err == nil {
		t.Fatal("expected 412")
	}
	pInvalid := pCreated
	pInvalid.Name = ""
	if _, _, err := h.svc.PutPool(ctx, pCreated.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, pInvalid); err == nil {
		t.Fatal("expected 422")
	}
	if err := h.svc.DeletePool(ctx, pCreated.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-9"`)}}); err == nil {
		t.Fatal("expected 412")
	}
	// Recovering createEntity when entity was already persisted
	pRec := domain.Pool{Name: "prec", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}}}
	pRecID, _ := h.ids.NewEntityID(domain.KindPool)
	pRec.ID = pRecID
	pRecHash, _ := canonicalRequestHash("create:pool", "", pRec)
	if _, err := h.store.Begin(ctx, "default", "create:pool::k-prec", pRecHash, pRecID, "", 30*time.Second); err != nil {
		t.Fatal(err)
	}
	pRecFull := pRec
	pRecFull.SchemaVersion, pRecFull.Revision, pRecFull.CreatedAt, pRecFull.UpdatedAt = domain.SchemaV1, 1, now, now
	pRecRaw, _ := json.Marshal(pRecFull)
	if err := h.store.Create(ctx, domain.KindPool, pRecRaw); err != nil {
		t.Fatal(err)
	}
	h.clock.Advance(31 * time.Second)
	if got, _, err := h.svc.CreatePool(ctx, MutateOptions{IdempotencyKey: "k-prec"}, pRec); err != nil || got.ID != pRecID {
		t.Fatalf("recovering CreatePool=%+v err=%v", got, err)
	}

	// DeleteSystem error branches
	if err := h.svc.DeleteSystem(ctx, "bad", MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}); err == nil {
		t.Fatal("expected 400")
	}
	if err := h.svc.DeleteSystem(ctx, "sys_01ARZ3NDEKTSV4RRFFQ69G5FZZ", MutateOptions{}); err == nil {
		t.Fatal("expected 428")
	}
	if err := h.svc.DeleteSystem(ctx, "sys_01ARZ3NDEKTSV4RRFFQ69G5FZZ", MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}); err == nil {
		t.Fatal("expected 404")
	}
	pool, sys, prf, src, _ := seedBasicInfra(t, h)
	if err := h.svc.DeleteSystem(ctx, sys.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-9"`)}}); err == nil {
		t.Fatal("expected 412")
	}
	if err := h.svc.DeleteSystem(ctx, sys.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}, DryRun: true}); err != nil {
		t.Fatal(err)
	}

	// PutExclusiveLease deploy:prod approval gate + PutApproval invalid status
	exlStaging, _, err := h.svc.CreateExclusiveLease(ctx, MutateOptions{IdempotencyKey: "exl-stg"}, domain.ExclusiveLease{
		Key: "deploy:staging:web", HolderID: "h1", FenceToken: 1, ExpiresAt: h.clock.Now().Add(time.Minute),
	})
	if err != nil {
		t.Fatal(err)
	}
	exlProd := exlStaging
	exlProd.Key = "deploy:prod:web"
	exlProd.ExpiresAt = h.clock.Now().Add(2 * time.Minute)
	if _, _, err := h.svc.PutExclusiveLease(ctx, exlStaging.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, exlProd); err == nil {
		t.Fatal("expected ApprovalRequiredError on deploy:prod PutExclusiveLease")
	}
	apr, _, err := h.svc.CreateApproval(ctx, MutateOptions{IdempotencyKey: "apr-bad"}, domain.Approval{
		Action: domain.ApprovalDeployProd, ResourceID: "deploy:prod:web", Status: domain.ApprovalPending,
	})
	if err != nil {
		t.Fatal(err)
	}
	aprPending := apr
	aprPending.Status = "bogus"
	if _, _, err := h.svc.PutApproval(ctx, apr.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, aprPending); err == nil {
		t.Fatal("expected 409 on bogus approval status transition")
	}

	// Multi-page Rule, Job, TenantQuota, EvaluateRule missing refs, PutRuleOrder & RollbackRule branches
	rul, _, err := h.svc.CreateRule(ctx, MutateOptions{IdempotencyKey: "r-edge-1"}, domain.Rule{
		When: map[string]any{}, Then: map[string]any{}, PoolID: pool.ID, ApplyProfile: prf.ID,
		AllowedIsolation: []string{"moby-rootless"}, Weights: map[string]float64{}, PsiThresholds: map[string]float64{},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := h.store.CreateRuleOrder(ctx, json.RawMessage(`{"rule_ids":[]}`)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := h.svc.PutRuleOrder(ctx, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}, DryRun: true}, RuleOrder{RuleIDs: []string{rul.ID}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := h.svc.PutRuleOrder(ctx, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-9"`)}}, RuleOrder{RuleIDs: []string{rul.ID}}); err == nil {
		t.Fatal("expected 412")
	}
	if _, _, err := h.svc.PutRuleOrder(ctx, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, RuleOrder{RuleIDs: nil}); err == nil {
		t.Fatal("expected 422 on nil rule_ids")
	}
	if _, _, err := h.svc.PutRuleOrder(ctx, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, RuleOrder{RuleIDs: []string{"bad"}}); err == nil {
		t.Fatal("expected 422 on bad rule_id")
	}
	if _, _, err := h.svc.RollbackRule(ctx, MutateOptions{IdempotencyKey: "rb-dry", DryRun: true}, rul.ID, 1); err != nil {
		t.Fatal(err)
	}
	if _, _, err := h.svc.RollbackRule(ctx, MutateOptions{IdempotencyKey: "rb-miss-rev"}, rul.ID, 99); err == nil {
		t.Fatal("expected 404")
	}
	if _, _, err := h.svc.RollbackRule(ctx, MutateOptions{IdempotencyKey: "rb-miss-rul"}, "rul_01ARZ3NDEKTSV4RRFFQ69G5FZZ", 1); err == nil {
		t.Fatal("expected 404")
	}
	// EvaluateRule missing Pool / Profile / invalid Job
	if _, err := h.svc.EvaluateRule(ctx, MutateOptions{IdempotencyKey: "ev-bad"}, domain.Job{}); err == nil {
		t.Fatal("expected 422")
	}
	if _, err := h.svc.EvaluateRule(ctx, MutateOptions{IdempotencyKey: "ev-nopool"}, domain.Job{
		TenantID: "t1", PoolID: "polp_01ARZ3NDEKTSV4RRFFQ69G5FZZ", SourceID: src.ID, ProfileID: prf.ID,
		TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1, IdempotencyKey: "ev-1",
	}); err == nil {
		t.Fatal("expected 404 on missing pool")
	}
	if _, err := h.svc.EvaluateRule(ctx, MutateOptions{IdempotencyKey: "ev-noprf"}, domain.Job{
		TenantID: "t1", PoolID: pool.ID, SourceID: src.ID, ProfileID: "prf_01ARZ3NDEKTSV4RRFFQ69G5FZZ",
		TrustTier: "trusted", IdempotencyKey: "ev-2",
	}); err == nil {
		t.Fatal("expected 404 on missing profile")
	}

	// Job running quota (MaxConcurrentJobs = 1) + recoverPoolJob miss
	if _, _, err := h.svc.CreateTenantQuota(ctx, MutateOptions{IdempotencyKey: "q-other"}, domain.TenantQuota{
		TenantID: "other", MaxConcurrentJobs: 10, MaxQueuedJobs: 10,
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := h.svc.CreateTenantQuota(ctx, MutateOptions{IdempotencyKey: "q-run"}, domain.TenantQuota{
		TenantID: "t-run", MaxConcurrentJobs: 1, MaxQueuedJobs: 10,
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "j-run-1", TenantID: "t-run"}, domain.Job{
		TenantID: "t-run", PoolID: pool.ID, SourceID: src.ID, ProfileID: prf.ID,
		TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1, IdempotencyKey: "jr1", State: domain.JobRunning,
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "j-run-2", TenantID: "t-run"}, domain.Job{
		TenantID: "t-run", PoolID: pool.ID, SourceID: src.ID, ProfileID: prf.ID,
		TrustTier: "trusted", IdempotencyKey: "jr2",
	}); err == nil {
		t.Fatal("expected 429 on MaxConcurrentJobs")
	}

	// SyncProposal appending new limit when no matching limit exists
	if err := h.store.CreateSyncProposal(ctx, domain.SyncProposal{
		ID: "prop-new-limit", CurrentLimit: 777, ProposedLimit: 888, Source: "https://other.invalid/api",
		ObservedAt: now, State: domain.ProposalPending,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.svc.ApproveSyncProposal(ctx, MutateOptions{IdempotencyKey: "sp-append"}, "prop-new-limit"); err != nil {
		t.Fatal(err)
	}
	// ReplayDLQ missing job -> 404, dry_run -> 202
	if _, err := h.svc.ReplayDLQ(ctx, MutateOptions{IdempotencyKey: "dlq-miss"}, "job_01ARZ3NDEKTSV4RRFFQ69G5FZZ"); err == nil {
		t.Fatal("expected 404")
	}
}

type failOnceOutbox struct {
	domain.EventOutbox
	fail *bool
}

func (f failOnceOutbox) Append(ctx context.Context, event domain.Event) error {
	if *f.fail {
		*f.fail = false
		return errors.New("outbox append failed")
	}
	return f.EventOutbox.Append(ctx, event)
}

func TestCreateFailureAfterWriteKeepsIdempotencyRecovery(t *testing.T) {
	failAppend := true
	h := newTestControlHarness(t, func(_ *Config, d *Dependencies) {
		d.Outbox = failOnceOutbox{EventOutbox: d.Outbox, fail: &failAppend}
	})
	ctx := context.Background()
	opts := MutateOptions{IdempotencyKey: "pool-outbox-failure"}
	payload := domain.Pool{Name: "recoverable", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}}}

	if _, _, err := h.svc.CreatePool(ctx, opts, payload); err == nil {
		t.Fatal("expected outbox append failure")
	}
	if got := len(h.store.entities[domain.KindPool]); got != 1 {
		t.Fatalf("pool count after failed append = %d, want 1", got)
	}
	if _, _, err := h.svc.CreatePool(ctx, opts, payload); err == nil {
		t.Fatal("expected inflight conflict before recovery window")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 409 {
		t.Fatalf("retry before recovery err=%v, want 409 inflight", err)
	}
	if got := len(h.store.entities[domain.KindPool]); got != 1 {
		t.Fatalf("retry before recovery duplicated pools: %d", got)
	}

	h.clock.Advance(31 * time.Second)
	recovered, rev, err := h.svc.CreatePool(ctx, opts, payload)
	if err != nil {
		t.Fatalf("recovery after inflight TTL: %v", err)
	}
	if rev != 1 || recovered.Name != "recoverable" {
		t.Fatalf("recovered pool rev=%d value=%+v", rev, recovered)
	}
	if got := len(h.store.entities[domain.KindPool]); got != 1 {
		t.Fatalf("recovery duplicated pools: %d", got)
	}
	if got := len(h.store.outbox); got != 1 {
		t.Fatalf("recovery outbox events = %d, want exactly 1", got)
	}
}

func TestPutFailureAfterWriteRecoversWithoutReapply(t *testing.T) {
	failAppend := false
	h := newTestControlHarness(t, func(_ *Config, d *Dependencies) {
		d.Outbox = failOnceOutbox{EventOutbox: d.Outbox, fail: &failAppend}
	})
	ctx := context.Background()
	pool, _, err := h.svc.CreatePool(ctx, MutateOptions{IdempotencyKey: "put-recovery-seed"}, domain.Pool{
		Name: "put-recovery", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
	})
	if err != nil {
		t.Fatal(err)
	}
	pool.Name = "put-recovery-updated"
	opts := MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}

	failAppend = true
	if _, _, err := h.svc.PutPool(ctx, pool.ID, opts, pool); err == nil {
		t.Fatal("expected outbox append failure")
	}
	if _, rev, err := h.svc.GetPool(ctx, pool.ID); err != nil || rev != 2 {
		t.Fatalf("pool revision after failed append=%d err=%v, want 2", rev, err)
	}
	if got := len(h.store.outboxEvents("pool.updated")); got != 0 {
		t.Fatalf("failed append produced %d pool.updated events", got)
	}
	if _, _, err := h.svc.PutPool(ctx, pool.ID, opts, pool); err == nil {
		t.Fatal("expected inflight conflict before recovery window")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 409 {
		t.Fatalf("retry before recovery err=%v, want 409 inflight", err)
	}

	h.clock.Advance(31 * time.Second)
	recovered, rev, err := h.svc.PutPool(ctx, pool.ID, opts, pool)
	if err != nil {
		t.Fatalf("put recovery after inflight TTL: %v", err)
	}
	if rev != 2 || recovered.Name != "put-recovery-updated" {
		t.Fatalf("recovered put rev=%d value=%+v", rev, recovered)
	}
	if got := len(h.store.outboxEvents("pool.updated")); got != 1 {
		t.Fatalf("recovery pool.updated events = %d, want exactly 1", got)
	}
	if _, rev, err := h.svc.GetPool(ctx, pool.ID); err != nil || rev != 2 {
		t.Fatalf("pool revision after recovery=%d err=%v, want 2", rev, err)
	}

	replayed, rev, err := h.svc.PutPool(ctx, pool.ID, opts, pool)
	if err != nil {
		t.Fatalf("exact replay after recovery: %v", err)
	}
	if rev != 2 || replayed.Name != "put-recovery-updated" {
		t.Fatalf("replayed put rev=%d value=%+v", rev, replayed)
	}
	if got := len(h.store.outboxEvents("pool.updated")); got != 1 {
		t.Fatalf("replay pool.updated events = %d, want exactly 1", got)
	}
}

func TestDeleteFailureAfterWriteRecoversWithoutReapply(t *testing.T) {
	failAppend := false
	h := newTestControlHarness(t, func(_ *Config, d *Dependencies) {
		d.Outbox = failOnceOutbox{EventOutbox: d.Outbox, fail: &failAppend}
	})
	ctx := context.Background()
	pool, _, err := h.svc.CreatePool(ctx, MutateOptions{IdempotencyKey: "delete-recovery-seed"}, domain.Pool{
		Name: "delete-recovery", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
	})
	if err != nil {
		t.Fatal(err)
	}
	opts := MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}

	failAppend = true
	if err := h.svc.DeletePool(ctx, pool.ID, opts); err == nil {
		t.Fatal("expected outbox append failure")
	}
	if _, _, err := h.svc.GetPool(ctx, pool.ID); err == nil {
		t.Fatal("pool still exists after delete write")
	}
	if got := len(h.store.outboxEvents("pool.deleted")); got != 0 {
		t.Fatalf("failed append produced %d pool.deleted events", got)
	}
	if err := h.svc.DeletePool(ctx, pool.ID, opts); err == nil {
		t.Fatal("expected inflight conflict before recovery window")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 409 {
		t.Fatalf("retry before recovery err=%v, want 409 inflight", err)
	}

	h.clock.Advance(31 * time.Second)
	if err := h.svc.DeletePool(ctx, pool.ID, opts); err != nil {
		t.Fatalf("delete recovery after inflight TTL: %v", err)
	}
	if got := len(h.store.outboxEvents("pool.deleted")); got != 1 {
		t.Fatalf("recovery pool.deleted events = %d, want exactly 1", got)
	}
	if err := h.svc.DeletePool(ctx, pool.ID, opts); err != nil {
		t.Fatalf("exact replay after recovery: %v", err)
	}
	if got := len(h.store.outboxEvents("pool.deleted")); got != 1 {
		t.Fatalf("replay pool.deleted events = %d, want exactly 1", got)
	}
}

func TestGeneratedDeleteIdempotencyDoesNotReplayAcrossRecreatedIDs(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	id := "polp_01ARZ3NDEKTSV4RRFFQ69G5FB0"
	payload := domain.Pool{
		Envelope: domain.Envelope{ID: id},
		Name:     "lifecycle-delete-idempotency",
		Tiers:    []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
	}
	if _, _, err := h.svc.CreatePool(ctx, MutateOptions{IdempotencyKey: "lifecycle-delete-create-1"}, payload); err != nil {
		t.Fatal(err)
	}
	deleteOpts := MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}
	if err := h.svc.DeletePool(ctx, id, deleteOpts); err != nil {
		t.Fatalf("first generated-key delete: %v", err)
	}
	if _, _, err := h.svc.CreatePool(ctx, MutateOptions{IdempotencyKey: "lifecycle-delete-create-2"}, payload); err != nil {
		t.Fatalf("recreate same client id: %v", err)
	}
	if err := h.svc.DeletePool(ctx, id, deleteOpts); err != nil {
		t.Fatalf("second generated-key delete: %v", err)
	}
	if _, _, err := h.svc.GetPool(ctx, id); err == nil {
		t.Fatal("recreated entity survived a replayed delete")
	}
}

func TestCompletedDeleteReplaySurvivesRecreatedEntityState(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	id := "polp_01ARZ3NDEKTSV4RRFFQ69G5FB4"
	payload := domain.Pool{
		Envelope: domain.Envelope{ID: id},
		Name:     "delete-exact-replay-state",
		Tiers:    []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
	}
	if _, _, err := h.svc.CreatePool(ctx, MutateOptions{IdempotencyKey: "delete-replay-create-1"}, payload); err != nil {
		t.Fatal(err)
	}
	deleteOpts := MutateOptions{
		IdempotencyKey: "delete-exact-replay",
		Precondition:   Precondition{IfMatch: ptrStr(`"rev-1"`)},
	}
	if err := h.svc.DeletePool(ctx, id, deleteOpts); err != nil {
		t.Fatal(err)
	}
	recreated, _, err := h.svc.CreatePool(ctx, MutateOptions{IdempotencyKey: "delete-replay-create-2"}, payload)
	if err != nil {
		t.Fatal(err)
	}
	recreated.Name = "delete-exact-replay-state-updated"
	if _, rev, err := h.svc.PutPool(ctx, id, MutateOptions{
		IdempotencyKey: "delete-replay-advance",
		Precondition:   Precondition{IfMatch: ptrStr(`"rev-1"`)},
	}, recreated); err != nil || rev != 2 {
		t.Fatalf("advance recreated entity rev=%d err=%v", rev, err)
	}
	if err := h.svc.DeletePool(ctx, id, deleteOpts); err != nil {
		t.Fatalf("completed delete replay after recreation: %v", err)
	}
	if _, rev, err := h.svc.GetPool(ctx, id); err != nil || rev != 2 {
		t.Fatalf("recreated entity after replay rev=%d err=%v", rev, err)
	}
}

func TestGeneratedPutIdempotencyDoesNotReplayAcrossRecreatedIDs(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	id := "polp_01ARZ3NDEKTSV4RRFFQ69G5FB2"
	payload := domain.Pool{
		Envelope: domain.Envelope{ID: id},
		Name:     "lifecycle-put-idempotency",
		Tiers:    []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
	}
	created, _, err := h.svc.CreatePool(ctx, MutateOptions{IdempotencyKey: "lifecycle-put-create-1"}, payload)
	if err != nil {
		t.Fatal(err)
	}
	created.Name = "lifecycle-put-idempotency-updated"
	putOpts := MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}
	if _, rev, err := h.svc.PutPool(ctx, id, putOpts, created); err != nil || rev != 2 {
		t.Fatalf("first generated-key put rev=%d err=%v", rev, err)
	}
	if err := h.svc.DeletePool(ctx, id, MutateOptions{
		IdempotencyKey: "lifecycle-put-delete-1",
		Precondition:   Precondition{IfMatch: ptrStr(`"rev-2"`)},
	}); err != nil {
		t.Fatal(err)
	}
	recreated, _, err := h.svc.CreatePool(ctx, MutateOptions{IdempotencyKey: "lifecycle-put-create-2"}, payload)
	if err != nil {
		t.Fatal(err)
	}
	recreated.Name = created.Name
	if _, rev, err := h.svc.PutPool(ctx, id, putOpts, recreated); err != nil || rev != 2 {
		t.Fatalf("second generated-key put rev=%d err=%v", rev, err)
	}
	got, rev, err := h.svc.GetPool(ctx, id)
	if err != nil || rev != 2 || got.Name != recreated.Name {
		t.Fatalf("recreated entity after second put got=%+v rev=%d err=%v", got, rev, err)
	}
}

func TestDeleteRecoveryDoesNotDeleteRecreatedIncarnation(t *testing.T) {
	failAppend := false
	h := newTestControlHarness(t, func(_ *Config, d *Dependencies) {
		d.Outbox = failOnceOutbox{EventOutbox: d.Outbox, fail: &failAppend}
	})
	ctx := context.Background()
	id := "polp_01ARZ3NDEKTSV4RRFFQ69G5FB1"
	payload := domain.Pool{
		Envelope: domain.Envelope{ID: id},
		Name:     "lifecycle-delete-recovery",
		Tiers:    []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
	}
	if _, _, err := h.svc.CreatePool(ctx, MutateOptions{IdempotencyKey: "lifecycle-recovery-create-1"}, payload); err != nil {
		t.Fatal(err)
	}
	deleteOpts := MutateOptions{
		IdempotencyKey: "lifecycle-recovery-delete",
		Precondition:   Precondition{IfMatch: ptrStr(`"rev-1"`)},
	}
	failAppend = true
	if err := h.svc.DeletePool(ctx, id, deleteOpts); err == nil {
		t.Fatal("expected outbox append failure")
	}
	if _, _, err := h.svc.CreatePool(ctx, MutateOptions{IdempotencyKey: "lifecycle-recovery-create-2"}, payload); err != nil {
		t.Fatalf("recreate same client id before recovery: %v", err)
	}

	h.clock.Advance(31 * time.Second)
	err := h.svc.DeletePool(ctx, id, deleteOpts)
	if err == nil {
		t.Fatal("recovery deleted or completed against a recreated incarnation")
	}
	if ce, ok := AsControlError(err); !ok || ce.StatusHint != 412 {
		t.Fatalf("recovery err=%v, want 412 incarnation conflict", err)
	}
	if _, _, err := h.svc.GetPool(ctx, id); err != nil {
		t.Fatalf("recreated incarnation was deleted during foreign recovery: %v", err)
	}
}

func TestMutationEventIDsAreSagaScopedAcrossRecreatedIDs(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	id := "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	payload := domain.Pool{
		Envelope: domain.Envelope{ID: id},
		Name:     "lifecycle-event-ids",
		Tiers:    []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
	}
	created, _, err := h.svc.CreatePool(ctx, MutateOptions{IdempotencyKey: "lifecycle-create-1"}, payload)
	if err != nil {
		t.Fatal(err)
	}
	created.Name = "lifecycle-event-ids-updated"
	if _, rev, err := h.svc.PutPool(ctx, id, MutateOptions{
		IdempotencyKey: "lifecycle-update-1",
		Precondition:   Precondition{IfMatch: ptrStr(`"rev-1"`)},
	}, created); err != nil || rev != 2 {
		t.Fatalf("first incarnation update rev=%d err=%v", rev, err)
	}
	if err := h.svc.DeletePool(ctx, id, MutateOptions{
		IdempotencyKey: "lifecycle-delete-1",
		Precondition:   Precondition{IfMatch: ptrStr(`"rev-2"`)},
	}); err != nil {
		t.Fatalf("first incarnation delete: %v", err)
	}

	recreated, _, err := h.svc.CreatePool(ctx, MutateOptions{IdempotencyKey: "lifecycle-create-2"}, payload)
	if err != nil {
		t.Fatalf("recreate same client id: %v", err)
	}
	recreated.Name = "lifecycle-event-ids-updated"
	if _, rev, err := h.svc.PutPool(ctx, id, MutateOptions{
		IdempotencyKey: "lifecycle-update-2",
		Precondition:   Precondition{IfMatch: ptrStr(`"rev-1"`)},
	}, recreated); err != nil || rev != 2 {
		t.Fatalf("second incarnation update rev=%d err=%v", rev, err)
	}

	events := h.store.outboxEvents("pool.updated")
	if len(events) != 2 {
		t.Fatalf("pool.updated events across recreated id = %d, want 2", len(events))
	}
	if events[0].ID == events[1].ID {
		t.Fatalf("pool.updated event id %q reused across incarnations", events[0].ID)
	}
}

func TestLeaseDeleteRecoveryTreatsAdvancedFenceAsReleased(t *testing.T) {
	failAppend := false
	h := newTestControlHarness(t, func(_ *Config, d *Dependencies) {
		d.Outbox = failOnceOutbox{EventOutbox: d.Outbox, fail: &failAppend}
	})
	ctx := context.Background()
	lease, _, err := h.svc.CreateExclusiveLease(ctx, MutateOptions{IdempotencyKey: "lease-fence-recovery-seed"}, domain.ExclusiveLease{
		Key: "deploy:staging:fence-recovery", HolderID: "holder-1", FenceToken: 7, ExpiresAt: h.clock.Now().Add(time.Minute),
	})
	if err != nil {
		t.Fatal(err)
	}
	opts := MutateOptions{
		IdempotencyKey: "lease-fence-delete-recovery",
		Precondition:   Precondition{IfMatch: ptrStr(`"rev-1"`)},
	}

	failAppend = true
	if err := h.svc.DeleteExclusiveLease(ctx, lease.ID, opts); err == nil {
		t.Fatal("expected outbox append failure")
	}
	if _, _, err := h.svc.GetExclusiveLease(ctx, lease.ID); err == nil {
		t.Fatal("lease entity still exists after delete write")
	}

	replacement, _, err := h.svc.CreateExclusiveLease(ctx, MutateOptions{IdempotencyKey: "lease-fence-replacement"}, domain.ExclusiveLease{
		Key: lease.Key, HolderID: "holder-2", FenceToken: 8, ExpiresAt: h.clock.Now().Add(time.Minute),
	})
	if err != nil {
		t.Fatalf("replacement acquire after first release: %v", err)
	}

	h.clock.Advance(31 * time.Second)
	if err := h.svc.DeleteExclusiveLease(ctx, lease.ID, opts); err != nil {
		t.Fatalf("delete recovery with advanced redis fence: %v", err)
	}
	if got := len(h.store.outboxEvents("exclusive-lease.deleted")); got != 1 {
		t.Fatalf("recovery exclusive-lease.deleted events = %d, want exactly 1", got)
	}
	cur := h.store.leases[lease.Key]
	if cur.state != "held" || cur.holder != replacement.HolderID || cur.fence != replacement.FenceToken {
		t.Fatalf("replacement lease disturbed: %+v", cur)
	}
}

func TestLeaseDeleteRecoveryReleasesExactlyOnceSemantics(t *testing.T) {
	failAppend := false
	h := newTestControlHarness(t, func(_ *Config, d *Dependencies) {
		d.Outbox = failOnceOutbox{EventOutbox: d.Outbox, fail: &failAppend}
	})
	ctx := context.Background()
	lease, _, err := h.svc.CreateExclusiveLease(ctx, MutateOptions{IdempotencyKey: "lease-delete-recovery-seed"}, domain.ExclusiveLease{
		Key: "deploy:staging:recovery", HolderID: "holder-1", FenceToken: 7, ExpiresAt: h.clock.Now().Add(time.Minute),
	})
	if err != nil {
		t.Fatal(err)
	}
	opts := MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}

	failAppend = true
	if err := h.svc.DeleteExclusiveLease(ctx, lease.ID, opts); err == nil {
		t.Fatal("expected outbox append failure")
	}
	if _, _, err := h.svc.GetExclusiveLease(ctx, lease.ID); err == nil {
		t.Fatal("lease entity still exists after delete write")
	}
	if err := h.svc.DeleteExclusiveLease(ctx, lease.ID, opts); err == nil {
		t.Fatal("expected inflight conflict before recovery window")
	}

	h.clock.Advance(31 * time.Second)
	if err := h.svc.DeleteExclusiveLease(ctx, lease.ID, opts); err != nil {
		t.Fatalf("lease delete recovery after inflight TTL: %v", err)
	}
	if got := len(h.store.outboxEvents("exclusive-lease.deleted")); got != 1 {
		t.Fatalf("recovery exclusive-lease.deleted events = %d, want exactly 1", got)
	}
	if err := h.svc.DeleteExclusiveLease(ctx, lease.ID, opts); err != nil {
		t.Fatalf("exact replay after recovery: %v", err)
	}
	if got := len(h.store.outboxEvents("exclusive-lease.deleted")); got != 1 {
		t.Fatalf("replay exclusive-lease.deleted events = %d, want exactly 1", got)
	}
}

func TestPutExclusiveLeaseFailureAfterWriteRecoversWithoutReapply(t *testing.T) {
	failAppend := false
	h := newTestControlHarness(t, func(_ *Config, d *Dependencies) {
		d.Outbox = failOnceOutbox{EventOutbox: d.Outbox, fail: &failAppend}
	})
	ctx := context.Background()
	lease, _, err := h.svc.CreateExclusiveLease(ctx, MutateOptions{IdempotencyKey: "lease-put-recovery-seed"}, domain.ExclusiveLease{
		Key: "deploy:staging:lease-put-recovery", HolderID: "holder-1", FenceToken: 7, ExpiresAt: h.clock.Now().Add(time.Minute),
	})
	if err != nil {
		t.Fatal(err)
	}
	lease.ExpiresAt = h.clock.Now().Add(2 * time.Minute)
	opts := MutateOptions{
		IdempotencyKey: "lease-put-recovery",
		Precondition:   Precondition{IfMatch: ptrStr(`"rev-1"`)},
	}

	failAppend = true
	if _, _, err := h.svc.PutExclusiveLease(ctx, lease.ID, opts, lease); err == nil {
		t.Fatal("expected outbox append failure")
	}
	if _, rev, err := h.svc.GetExclusiveLease(ctx, lease.ID); err != nil || rev != 2 {
		t.Fatalf("lease revision after failed append=%d err=%v, want 2", rev, err)
	}
	if got := len(h.store.outboxEvents("exclusive-lease.updated")); got != 0 {
		t.Fatalf("failed append produced %d exclusive-lease.updated events", got)
	}
	if _, _, err := h.svc.PutExclusiveLease(ctx, lease.ID, opts, lease); err == nil {
		t.Fatal("expected inflight conflict before recovery window")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 409 {
		t.Fatalf("retry before recovery err=%v, want 409 inflight", err)
	}

	h.clock.Advance(31 * time.Second)
	recovered, rev, err := h.svc.PutExclusiveLease(ctx, lease.ID, opts, lease)
	if err != nil {
		t.Fatalf("lease put recovery after inflight TTL: %v", err)
	}
	if rev != 2 || !recovered.ExpiresAt.Equal(lease.ExpiresAt) {
		t.Fatalf("recovered lease rev=%d expires=%v, want rev=2 expires=%v", rev, recovered.ExpiresAt, lease.ExpiresAt)
	}
	if got := len(h.store.outboxEvents("exclusive-lease.updated")); got != 1 {
		t.Fatalf("recovery exclusive-lease.updated events = %d, want exactly 1", got)
	}

	replayed, rev, err := h.svc.PutExclusiveLease(ctx, lease.ID, opts, lease)
	if err != nil {
		t.Fatalf("exact replay after recovery: %v", err)
	}
	if rev != 2 || !replayed.ExpiresAt.Equal(lease.ExpiresAt) {
		t.Fatalf("replayed lease rev=%d expires=%v, want rev=2 expires=%v", rev, replayed.ExpiresAt, lease.ExpiresAt)
	}
	if got := len(h.store.outboxEvents("exclusive-lease.updated")); got != 1 {
		t.Fatalf("replay exclusive-lease.updated events = %d, want exactly 1", got)
	}
}

func TestSystemTransitionFailureAfterWriteRecoversExactlyOnce(t *testing.T) {
	failAppend := false
	h := newTestControlHarness(t, func(_ *Config, d *Dependencies) {
		d.Outbox = failOnceOutbox{EventOutbox: d.Outbox, fail: &failAppend}
	})
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	_, sys, _, _, _ := seedBasicInfra(t, h)

	failAppend = true
	opts := MutateOptions{IdempotencyKey: "pause-outbox-failure"}
	if _, err := h.svc.PauseSystem(ctx, opts, sys.ID); err == nil {
		t.Fatal("expected outbox append failure")
	}
	if got := len(h.store.outboxEvents("system.pause")); got != 0 {
		t.Fatalf("failed append produced %d system.pause events", got)
	}
	if _, err := h.svc.PauseSystem(ctx, opts, sys.ID); err == nil {
		t.Fatal("expected inflight conflict before recovery window")
	}

	h.clock.Advance(31 * time.Second)
	res, err := h.svc.PauseSystem(ctx, opts, sys.ID)
	if err != nil {
		t.Fatalf("recovery after inflight TTL: %v", err)
	}
	if res.State != string(domain.SystemPaused) {
		t.Fatalf("recovery state=%q, want paused", res.State)
	}
	if got := len(h.store.outboxEvents("system.pause")); got != 1 {
		t.Fatalf("recovery system.pause events = %d, want exactly 1", got)
	}
	stored, _, err := h.svc.GetSystem(ctx, sys.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.Status != domain.SystemPaused {
		t.Fatalf("stored status=%q, want paused", stored.Status)
	}
}

func TestImportConfigFailureAfterWriteRecoversWithoutReapply(t *testing.T) {
	failAppend := false
	h := newTestControlHarness(t, func(_ *Config, d *Dependencies) {
		d.Outbox = failOnceOutbox{EventOutbox: d.Outbox, fail: &failAppend}
	})
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchShadow, domain.DedupeNone)

	bundle, err := h.svc.ExportConfig(ctx)
	if err != nil {
		t.Fatal(err)
	}
	newPoolID, err := h.ids.NewEntityID(domain.KindPool)
	if err != nil {
		t.Fatal(err)
	}
	now := h.clock.Now().UTC()
	newPoolRaw, err := json.Marshal(domain.Pool{
		Envelope: domain.Envelope{ID: newPoolID, SchemaVersion: domain.SchemaV1, Revision: 99, CreatedAt: now, UpdatedAt: now},
		Name:     "import-recovery-pool",
		Tiers:    []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
	})
	if err != nil {
		t.Fatal(err)
	}
	bundle.Resources = append(bundle.Resources, newPoolRaw)
	opts := MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}

	failAppend = true
	if _, _, err := h.svc.ImportConfig(ctx, opts, bundle); err == nil {
		t.Fatal("expected outbox append failure")
	}
	if rev, _, err := h.store.LoadConfigRevision(ctx); err != nil || rev != 2 {
		t.Fatalf("ConfigRevision after failed import=%d err=%v, want 2", rev, err)
	}
	if _, rev, err := h.svc.GetPool(ctx, newPoolID); err != nil || rev != 1 {
		t.Fatalf("imported pool rev=%d err=%v, want 1", rev, err)
	}
	if _, _, err := h.svc.ImportConfig(ctx, opts, bundle); err == nil {
		t.Fatal("expected inflight conflict before recovery window")
	}

	h.clock.Advance(31 * time.Second)
	result, rev, err := h.svc.ImportConfig(ctx, opts, bundle)
	if err != nil {
		t.Fatalf("recovery after inflight TTL: %v", err)
	}
	if result.State != "accepted" || rev != 2 {
		t.Fatalf("recovered import=%+v rev=%d, want accepted rev 2", result, rev)
	}
	if _, rev, err := h.svc.GetPool(ctx, newPoolID); err != nil || rev != 1 {
		t.Fatalf("recovery re-applied imported pool: rev=%d err=%v, want 1", rev, err)
	}
	if got := len(h.store.outboxEvents("config.imported")); got != 1 {
		t.Fatalf("recovery config.imported events=%d, want exactly 1", got)
	}
	replayed, replayRev, err := h.svc.ImportConfig(ctx, opts, bundle)
	if err != nil || replayed.State != "accepted" || replayRev != 2 {
		t.Fatalf("replayed import=%+v rev=%d err=%v, want accepted rev 2", replayed, replayRev, err)
	}
	if _, rev, err := h.svc.GetPool(ctx, newPoolID); err != nil || rev != 1 {
		t.Fatalf("replay re-applied imported pool: rev=%d err=%v, want 1", rev, err)
	}
}

func TestStaleImportConfigPreconditionDoesNotRecover(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchShadow, domain.DedupeNone)

	bundle, err := h.svc.ExportConfig(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, rev, err := h.svc.ImportConfig(ctx, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, bundle); err != nil || rev != 2 {
		t.Fatalf("initial ImportConfig rev=%d err=%v, want 2", rev, err)
	}

	staleOpts := MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}
	staleBundle := ConfigBundle{Resources: []json.RawMessage{}}
	for i := range 3 {
		if i == 2 {
			h.clock.Advance(31 * time.Second)
		}
		_, _, err := h.svc.ImportConfig(ctx, staleOpts, staleBundle)
		if err == nil {
			t.Fatalf("stale import attempt %d succeeded", i+1)
		}
		ce, ok := AsControlError(err)
		if !ok || ce.StatusHint != 412 {
			t.Fatalf("stale import attempt %d err=%v, want 412", i+1, err)
		}
	}
	if rev, _, err := h.store.LoadConfigRevision(ctx); err != nil || rev != 2 {
		t.Fatalf("ConfigRevision after stale retries=%d err=%v, want 2", rev, err)
	}
}

type interleavingConfigStore struct {
	*memStore
	fired     bool
	interfere func()
}

func (s *interleavingConfigStore) LoadConfigRevision(ctx context.Context) (int64, string, error) {
	rev, token, err := s.memStore.LoadConfigRevision(ctx)
	if err == nil && !s.fired {
		s.fired = true
		s.interfere()
	}
	return rev, token, err
}

func TestConcurrentImportRecoveryRequiresRevisionOwnership(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchShadow, domain.DedupeNone)

	initial, err := h.svc.ExportConfig(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, rev, err := h.svc.ImportConfig(ctx, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, initial); err != nil || rev != 2 {
		t.Fatalf("initial ImportConfig rev=%d err=%v, want 2", rev, err)
	}
	winnerBundle, err := h.svc.ExportConfig(ctx)
	if err != nil {
		t.Fatal(err)
	}
	poolID, err := h.ids.NewEntityID(domain.KindPool)
	if err != nil {
		t.Fatal(err)
	}
	now := h.clock.Now().UTC()
	loserPool, err := json.Marshal(domain.Pool{
		Envelope: domain.Envelope{ID: poolID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Name:     "loser-import-pool",
		Tiers:    []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
	})
	if err != nil {
		t.Fatal(err)
	}
	loserBundle := ConfigBundle{Resources: []json.RawMessage{loserPool}}
	staleOpts := MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-2"`)}}

	racing := &interleavingConfigStore{memStore: h.store}
	racing.interfere = func() {
		if _, rev, err := h.svc.ImportConfig(ctx, staleOpts, winnerBundle); err != nil || rev != 3 {
			t.Errorf("concurrent winner ImportConfig rev=%d err=%v, want 3", rev, err)
		}
	}
	h.svc.deps.Aux = racing

	if _, _, err := h.svc.ImportConfig(ctx, staleOpts, loserBundle); err == nil {
		t.Fatal("expected loser import revision conflict")
	}
	if _, _, err := h.svc.ImportConfig(ctx, staleOpts, loserBundle); err == nil {
		t.Fatal("expected inflight conflict before recovery window")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 409 {
		t.Fatalf("retry before recovery err=%v, want 409 inflight", err)
	}

	h.clock.Advance(31 * time.Second)
	_, _, err = h.svc.ImportConfig(ctx, staleOpts, loserBundle)
	if err == nil {
		t.Fatal("loser import recovered through the winner's config revision")
	}
	if ce, ok := AsControlError(err); !ok || ce.StatusHint != 412 {
		t.Fatalf("loser recovery err=%v, want 412", err)
	}
	if _, _, err := h.svc.GetPool(ctx, poolID); err == nil {
		t.Fatal("loser import persisted its pool through a foreign revision")
	}
	if rev, _, err := h.store.LoadConfigRevision(ctx); err != nil || rev != 3 {
		t.Fatalf("ConfigRevision after foreign-recovery rejection=%d err=%v, want 3", rev, err)
	}
}

func TestEvaluateRuleRejectsCorruptRuleOrder(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	pool, _, prf, src, _ := seedBasicInfra(t, h)
	h.store.ruleOrder = &memEntry{rev: 1, payload: json.RawMessage(`{"rule_ids":`)}

	_, err := h.svc.EvaluateRule(ctx, MutateOptions{IdempotencyKey: "corrupt-rule-order", DryRun: true}, domain.Job{
		TenantID: "t1", PoolID: pool.ID, SourceID: src.ID, ProfileID: prf.ID,
		Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1, IdempotencyKey: "job-corrupt-rule-order",
	})
	if err == nil {
		t.Fatal("expected corrupt rule order decode error")
	}
	if !strings.Contains(err.Error(), "decode rule order") {
		t.Fatalf("err=%v, want decode rule order context", err)
	}
}

type failFirstEntityLoad struct {
	domain.EntityStore
	failed bool
}

func (s *failFirstEntityLoad) Load(ctx context.Context, kind domain.EntityKind, id string) (json.RawMessage, int64, error) {
	if !s.failed {
		s.failed = true
		return nil, 0, errors.New("transient entity load")
	}
	return s.EntityStore.Load(ctx, kind, id)
}

func TestPutRecoveryLoadFailurePreservesInflightRecord(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	created, _, err := h.svc.CreatePool(ctx, MutateOptions{IdempotencyKey: "put-load-recovery-seed"}, domain.Pool{
		Name: "put-load-recovery", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
	})
	if err != nil {
		t.Fatal(err)
	}
	desired := created
	desired.Name = "put-load-recovery-updated"
	key := "put-load-recovery"
	op := "put:pool"
	reqHash, err := canonicalRequestHash(op, created.ID, desired)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.store.Begin(ctx, "default", op+":"+created.ID+":"+key, reqHash, created.ID, "", 30*time.Second); err != nil {
		t.Fatal(err)
	}

	persisted := desired
	persisted.SchemaVersion = domain.SchemaV1
	persisted.Revision = 2
	persisted.CreatedAt = created.CreatedAt
	persisted.UpdatedAt = h.clock.Now().UTC()
	raw, err := json.Marshal(persisted)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.store.Save(ctx, domain.KindPool, raw, 1); err != nil {
		t.Fatal(err)
	}
	h.clock.Advance(31 * time.Second)

	original := h.svc.deps.Entities
	h.svc.deps.Entities = &failFirstEntityLoad{EntityStore: original}
	opts := MutateOptions{IdempotencyKey: key, Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}
	if _, _, err := h.svc.PutPool(ctx, created.ID, opts, desired); err == nil || !strings.Contains(err.Error(), "transient entity load") {
		t.Fatalf("first recovery err=%v, want transient load", err)
	}

	h.svc.deps.Entities = original
	h.clock.Advance(31 * time.Second)
	got, rev, err := h.svc.PutPool(ctx, created.ID, opts, desired)
	if err != nil || rev != 2 || got.Name != desired.Name {
		t.Fatalf("second recovery got=%+v rev=%d err=%v, want rev 2", got, rev, err)
	}
}

func TestDeployApprovalPolicyExtendsCanonicalKeyBoundary(t *testing.T) {
	h := newTestControlHarness(t, func(c *Config, _ *Dependencies) {
		c.ApprovalPolicy = ApprovalPolicy{
			ReviewerScopes:    []string{"control:approve"},
			DeployKeyPrefixes: []string{"deploy:prod:", "deploy:secure:"},
			Required: map[domain.ApprovalAction]bool{
				domain.ApprovalDeployProd: true,
			},
		}
	})
	ctx := context.Background()
	expires := h.clock.Now().Add(time.Minute)

	for i, key := range []string{"deploy:prod:api", "deploy:secure:api"} {
		_, _, err := h.svc.CreateExclusiveLease(ctx, MutateOptions{IdempotencyKey: "lease-guarded-prefix-" + key}, domain.ExclusiveLease{
			Key: key, HolderID: "deployer", FenceToken: 1, ExpiresAt: expires,
		})
		var approvalRequired *ApprovalRequiredError
		if !errors.As(err, &approvalRequired) {
			t.Fatalf("guarded prefix[%d] %q err=%v, want ApprovalRequiredError", i, key, err)
		}
	}
}
