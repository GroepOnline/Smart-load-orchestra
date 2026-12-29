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
		func(c *Config) { c.JobCancellationMaxAttempts = 0 },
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
		{redisstore.ErrConcurrencyConflict, 409, ErrCodeStateConflict},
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
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 404 || ce.Code != ErrCodeNotFound {
		t.Fatalf("delete of absent pool = %v, want 404 %s", err, ErrCodeNotFound)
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
	persistJobFixtureForTenant(t, h, pool.ID, src.ID, prf.ID, "jr1", "t-run", domain.JobRunning)
	if _, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "j-run-2", TenantID: "t-run"}, domain.Job{
		TenantID: "t-run", PoolID: pool.ID, SourceID: src.ID, ProfileID: prf.ID,
		TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1, IdempotencyKey: "jr2",
	}); err == nil {
		t.Fatal("expected 429 on MaxConcurrentJobs")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 429 || ce.Code != ErrCodeQuotaExceeded {
		t.Fatalf("err=%v, want 429 ERR_QUOTA_EXCEEDED", err)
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

func TestExecuteIdempotentRecoveryKeepsApprovalRecordInflight(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	tenant, scopedKey, reqHash := "tenant-a", "config:import:config-import:recover-key", "req-hash"

	if _, err := h.store.Begin(ctx, tenant, scopedKey, reqHash, "config-import", "", time.Second); err != nil {
		t.Fatalf("Begin: %v", err)
	}
	h.clock.Advance(2 * time.Second)
	rec, err := h.store.Begin(ctx, tenant, scopedKey, reqHash, "config-import", "", time.Minute)
	if err != nil || rec.Outcome != redisstore.IdemRecover {
		t.Fatalf("second Begin outcome=%v err=%v, want recover", rec.Outcome, err)
	}
	approvalErr := &ApprovalRequiredError{Approval: domain.Approval{Envelope: domain.Envelope{ID: "apr_recovery"}}}
	_, err = executeIdempotent[string](ctx, h.svc, tenant, scopedKey, reqHash, "config-import", true,
		func(context.Context, string, bool) (idemOutcome[string], error) {
			return idemOutcome[string]{}, approvalErr
		})
	if !errors.Is(err, approvalErr) {
		t.Fatalf("executeIdempotent err=%v, want approval error", err)
	}
	if _, err := h.store.Begin(ctx, tenant, scopedKey, reqHash, "config-import", "", time.Minute); !errors.Is(err, redisstore.ErrIdempotencyInflight) {
		t.Fatalf("recovery approval aborted the inflight record: Begin err=%v", err)
	}
}

func TestExecuteIdempotentInitialApprovalStillAborts(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	tenant, scopedKey, reqHash := "tenant-a", "config:import:config-import:initial-key", "req-hash"
	if _, err := h.store.Begin(ctx, tenant, scopedKey, reqHash, "config-import", "", time.Minute); err != nil {
		t.Fatalf("Begin: %v", err)
	}
	approvalErr := &ApprovalRequiredError{Approval: domain.Approval{Envelope: domain.Envelope{ID: "apr_initial"}}}
	_, err := executeIdempotent[string](ctx, h.svc, tenant, scopedKey, reqHash, "config-import", false,
		func(context.Context, string, bool) (idemOutcome[string], error) {
			return idemOutcome[string]{}, approvalErr
		})
	if !errors.Is(err, approvalErr) {
		t.Fatalf("executeIdempotent err=%v, want approval error", err)
	}
	rec, err := h.store.Begin(ctx, tenant, scopedKey, reqHash, "config-import", "", time.Minute)
	if err != nil || rec.Outcome != redisstore.IdemStarted {
		t.Fatalf("initial approval did not abort cleanly: outcome=%v err=%v", rec.Outcome, err)
	}
}

func TestLiveDispatchFallsBackWhenAtomicCapacityRejectsWinner(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	pool, first, prf, src, prc := seedBasicInfra(t, h)

	adtID, err := h.ids.NewEntityID(domain.KindAdapterType)
	if err != nil {
		t.Fatal(err)
	}
	second, _, err := h.svc.CreateSystem(ctx, MutateOptions{IdempotencyKey: "seed-sys-fallback"}, domain.System{
		AdapterTypeID: adtID, PoolID: pool.ID, Tier: 1,
		Resources:          domain.Resources{CPUMillis: 4000, MemoryBytes: 4096},
		SupportedIsolation: []string{"moby-rootless"},
		HandoffModes:       []domain.HandoffMode{domain.HandoffJITEphemeral},
		Capabilities:       []string{"linux"}, Labels: []string{"amd64"},
		TrustPolicy: "trusted", RateCardRef: &prc.ID, MaxConcurrency: 4, Status: domain.SystemOnline,
	})
	if err != nil {
		t.Fatal(err)
	}
	winner, fallback := first, second
	if second.ID < first.ID {
		winner, fallback = second, first
	}
	h.store.mu.Lock()
	h.store.beforeOfferAttempt = func(in redisstore.OfferAttemptInput) {
		if in.SystemID == winner.ID {
			h.store.poolReserved[pool.ID+":"+winner.ID] = winner.MaxConcurrency
		}
	}
	h.store.mu.Unlock()

	job, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "job-capacity-fallback", TenantID: "t-fallback"}, domain.Job{
		TenantID: "t-fallback", PoolID: pool.ID, SourceID: src.ID, ProfileID: prf.ID,
		Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1, IdempotencyKey: "logical-capacity-fallback",
	})
	if err != nil {
		t.Fatal(err)
	}
	attemptRaw, _, err := h.store.Load(ctx, domain.KindAttempt, dispatchAttemptID(job.ID))
	if err != nil {
		t.Fatal(err)
	}
	var attempt domain.Attempt
	if err := json.Unmarshal(attemptRaw, &attempt); err != nil {
		t.Fatal(err)
	}
	if attempt.SystemID != fallback.ID {
		t.Fatalf("attempt system=%q, want fallback %q (winner %q)", attempt.SystemID, fallback.ID, winner.ID)
	}
	traceRaw, _, err := h.store.Load(ctx, domain.KindDecisionTrace, dispatchTraceID(job.ID))
	if err != nil {
		t.Fatal(err)
	}
	var trace domain.DecisionTrace
	if err := json.Unmarshal(traceRaw, &trace); err != nil {
		t.Fatal(err)
	}
	if trace.ToSystemID == nil || *trace.ToSystemID != fallback.ID || trace.Revision != 2 {
		t.Fatalf("trace did not retarget to atomic winner: %+v", trace)
	}
}

func TestConcurrentDispatchUsesStoredTraceBeforeOffering(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := t.Context()
	policy := seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	pool, sys, profile, source, _ := seedBasicInfra(t, h)
	job := persistJobFixture(t, h, pool.ID, source.ID, profile.ID, "trace-race")
	first, err := h.svc.prepareDispatch(ctx, job, policy, nil)
	if err != nil {
		t.Fatal(err)
	}
	h.clock.Advance(time.Millisecond)
	retry, err := h.svc.prepareDispatch(ctx, job, policy, nil)
	if err != nil {
		t.Fatal(err)
	}
	// The overlapping request saw a different system. The first request
	// stores its trace before the retry can persist the competing plan.
	other, err := h.ids.NewEntityID(domain.KindSystem)
	if err != nil {
		t.Fatal(err)
	}
	retry.trace.ToSystemID = &other
	retry.trace.Candidates[0].SystemID = other
	retry.attempt.SystemID = other
	retry.traceRaw, err = json.Marshal(retry.trace)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.store.Create(ctx, domain.KindDecisionTrace, first.traceRaw); err != nil {
		t.Fatal(err)
	}
	if err := h.svc.persistDispatch(ctx, job, retry); err != nil {
		t.Fatal(err)
	}
	attempt, _, err := getEntity[domain.Attempt](ctx, h.svc, domain.KindAttempt, first.attempt.ID)
	if err != nil {
		t.Fatal(err)
	}
	if attempt.SystemID != sys.ID || attempt.LeaseExpiresAtMs != first.attempt.LeaseExpiresAtMs {
		t.Fatalf("offer did not follow durable trace: %+v", attempt)
	}
	if err := h.svc.dispatchAcceptedJob(ctx, job, policy, nil); err != nil {
		t.Fatal(err)
	}
}

func TestLiveDispatchAtomicAdmissionFailureReleasesBudgetReservation(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	pool, sys, prf, src, _ := seedBasicInfra(t, h)
	bud, _, err := h.svc.CreateBudget(ctx, MutateOptions{IdempotencyKey: "bud-dispatch-compensate"}, domain.Budget{Unit: domain.UnitCredits, Window: domain.WindowTotal, Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	h.store.mu.Lock()
	h.store.poolReserved[pool.ID+":"+sys.ID] = sys.MaxConcurrency
	h.store.mu.Unlock()

	_, _, err = h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "job-dispatch-compensate", TenantID: "t-compensate"}, domain.Job{
		TenantID: "t-compensate", PoolID: pool.ID, SourceID: src.ID, ProfileID: prf.ID, BudgetID: &bud.ID,
		Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1, IdempotencyKey: "logical-dispatch-compensate",
	})
	if err == nil {
		t.Fatal("dispatch unexpectedly succeeded with exhausted atomic capacity")
	}
	h.store.mu.Lock()
	account := h.store.budAccounts[bud.ID]
	reservations := 0
	reserved := int64(0)
	if account != nil {
		reservations = len(account.reservations)
		reserved = account.reserved
	}
	offerCount := len(h.store.poolOffers)
	h.store.mu.Unlock()
	if reservations != 0 || reserved != 0 || offerCount != 0 {
		t.Fatalf("half reservation left behind: reservations=%d reserved=%d offers=%d", reservations, reserved, offerCount)
	}
}

func TestCreateJobRecoveryDispatchesExactlyOnce(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	policy := seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	pool, sys, prf, src, _ := seedBasicInfra(t, h)
	budget, _, err := h.svc.CreateBudget(ctx, MutateOptions{IdempotencyKey: "budget-dispatch-recovery"}, domain.Budget{Unit: domain.UnitCredits, Window: domain.WindowTotal, Limit: 10})
	if err != nil {
		t.Fatal(err)
	}

	jobID, err := h.ids.NewEntityID(domain.KindJob)
	if err != nil {
		t.Fatal(err)
	}
	now := h.clock.Now().UTC()
	job := domain.Job{
		Envelope:       domain.Envelope{ID: jobID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		TenantID:       "t-recovery",
		PoolID:         pool.ID,
		SourceID:       src.ID,
		ProfileID:      prf.ID,
		Priority:       1,
		TrustTier:      "trusted",
		HandoffMode:    domain.HandoffJITEphemeral,
		EstimatedUnits: 1,
		BudgetID:       &budget.ID,
		IdempotencyKey: "logical-recovery",
		State:          domain.JobQueued,
	}
	raw, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.store.Create(ctx, domain.KindJob, raw); err != nil {
		t.Fatal(err)
	}
	eventID := sagaEventID(MutateOptions{IdempotencyKey: "http-recovery", TenantID: job.TenantID}, "create:job", "")
	for i := 0; i < 2; i++ {
		out, ok, err := h.svc.recoverCreatedJobOutcomeWithOverrides(ctx, eventID, pool.ID, jobID, true, policy, nil)
		if err != nil || !ok || out.Value.ID != jobID {
			t.Fatalf("recovery pass %d: out=%+v ok=%v err=%v", i+1, out, ok, err)
		}
		h.clock.Advance(time.Hour)
	}

	attemptID := dispatchAttemptID(jobID)
	attemptRaw, _, err := h.store.Load(ctx, domain.KindAttempt, attemptID)
	if err != nil {
		t.Fatalf("recovered deterministic attempt missing: %v", err)
	}
	var attempt domain.Attempt
	if err := json.Unmarshal(attemptRaw, &attempt); err != nil {
		t.Fatal(err)
	}
	if attempt.JobID != jobID || attempt.State != domain.AttemptOffered {
		t.Fatalf("recovered attempt=%+v", attempt)
	}
	h.store.mu.Lock()
	attemptCount := len(h.store.entities[domain.KindAttempt])
	traceCount := len(h.store.entities[domain.KindDecisionTrace])
	h.store.mu.Unlock()
	if attemptCount != 1 || traceCount != 1 {
		t.Fatalf("recovery duplicated dispatch entities: attempts=%d traces=%d", attemptCount, traceCount)
	}
	if got := len(h.store.outboxEvents("attempt.offered")); got != 1 {
		t.Fatalf("attempt.offered events=%d, want exactly 1", got)
	}
	h.store.mu.Lock()
	actionCount := len(h.store.poolActions)
	actionDue := h.store.poolActions[pool.ID+":"+attemptID]
	h.store.mu.Unlock()
	if actionCount != 1 || actionDue < 0 {
		t.Fatalf("lifecycle actions=%d due=%d, want one durable obligation", actionCount, actionDue)
	}
	h.store.mu.Lock()
	reservedSlots := h.store.poolReserved[pool.ID+":"+sys.ID]
	offerCount := len(h.store.poolOffers)
	h.store.mu.Unlock()
	if reservedSlots != 1 || offerCount != 1 {
		t.Fatalf("recovery duplicated capacity reservation: slots=%d offers=%d", reservedSlots, offerCount)
	}
	h.store.mu.Lock()
	account := h.store.budAccounts[budget.ID]
	reservations := 0
	reserved := int64(0)
	reservationUnits := int64(0)
	if account != nil {
		reservations = len(account.reservations)
		reserved = account.reserved
		reservationUnits = account.reservations[attemptID].est
	}
	h.store.mu.Unlock()
	if reservations != 1 || reserved != 1 || reservationUnits != job.EstimatedUnits {
		t.Fatalf("recovery budget reservation count=%d reserved=%d units=%d, want exactly one unit", reservations, reserved, reservationUnits)
	}
}

type dispatchProbe struct {
	*memStore
	offer              redisstore.OfferAttemptInput
	profiles, policies int
}

func (m *dispatchProbe) Load(ctx context.Context, kind domain.EntityKind, id string) (json.RawMessage, int64, error) {
	if kind == domain.KindExecutionProfile {
		m.profiles++
	}
	return m.memStore.Load(ctx, kind, id)
}

func (m *dispatchProbe) Scan(ctx context.Context, kind domain.EntityKind, cursor string, limit int) ([]json.RawMessage, string, error) {
	if kind == domain.KindPlatformPolicy {
		m.policies++
	}
	return m.memStore.Scan(ctx, kind, cursor, limit)
}

func (m *dispatchProbe) OfferAttempt(ctx context.Context, in redisstore.OfferAttemptInput, pin redisstore.Pin) (redisstore.OfferedAttempt, error) {
	m.offer = in
	return m.memStore.OfferAttempt(ctx, in, pin)
}

func TestLiveDispatchPassesSharedAcceptDeadlineToPoolOffer(t *testing.T) {
	var store *dispatchProbe
	h := newTestControlHarness(t, func(_ *Config, deps *Dependencies) {
		store = &dispatchProbe{memStore: deps.Attempts.(*memStore)}
		deps.Attempts = store
	})
	ctx := context.Background()
	policy := seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	wantDeadline := h.clock.Now().UnixMilli() + policy.AcceptTTLMs
	pool, _, prf, src, _ := seedBasicInfra(t, h)
	h.svc.deps.Entities = store
	override := domain.Resources{CPUMillis: 250, MemoryBytes: 256}
	job, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "job-shared-deadline", TenantID: "t-shared-deadline"}, domain.Job{
		TenantID: "t-shared-deadline", PoolID: pool.ID, SourceID: src.ID, ProfileID: prf.ID,
		Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1, IdempotencyKey: "logical-shared-deadline", ResourcesOverride: &override,
	})
	if err != nil {
		t.Fatal(err)
	}
	if store.profiles != 1 || store.policies != 1 {
		t.Fatalf("profile reads=%d policy reads=%d, want one each", store.profiles, store.policies)
	}
	if store.offer.Resources != override || store.offer.Isolation != prf.PreferredIsolationOrder[0] {
		t.Fatalf("unexpected offer %+v", store.offer)
	}
	if err := h.svc.dispatchAcceptedJob(ctx, job, policy, nil); err != nil {
		t.Fatal(err)
	}
	if store.profiles != 1 {
		t.Fatal("durable replay consulted a mutable profile")
	}
	if store.offer.AcceptDeadlineMs != wantDeadline {
		t.Fatalf("pool offer deadline = %d, want %d", store.offer.AcceptDeadlineMs, wantDeadline)
	}
}

type crashAttemptCreateStore struct {
	domain.EntityStore
	fail     bool
	errCrash error
}

func (s *crashAttemptCreateStore) Create(ctx context.Context, kind domain.EntityKind, payload json.RawMessage) error {
	if s.fail && kind == domain.KindAttempt {
		s.fail = false
		return s.errCrash
	}
	return s.EntityStore.Create(ctx, kind, payload)
}

func TestCreateJobRecoversReapedPoolOfferAfterAcceptExpiry(t *testing.T) {
	crashErr := errors.New("injected crash before attempt entity")
	var crashing *crashAttemptCreateStore
	h := newTestControlHarness(t, func(_ *Config, deps *Dependencies) {
		crashing = &crashAttemptCreateStore{EntityStore: deps.Entities, fail: true, errCrash: crashErr}
		deps.Entities = crashing
	})
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	pool, _, prf, src, _ := seedBasicInfra(t, h)
	job := domain.Job{
		TenantID: "t-offer-recovery", PoolID: pool.ID, SourceID: src.ID, ProfileID: prf.ID,
		Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1, IdempotencyKey: "logical-offer-recovery",
	}
	opts := MutateOptions{IdempotencyKey: "job-offer-recovery", TenantID: job.TenantID}
	if _, _, err := h.svc.CreateJob(ctx, opts, job); !errors.Is(err, crashErr) {
		t.Fatalf("first create err=%v, want injected crash", err)
	}
	h.store.mu.Lock()
	offerCount := len(h.store.poolOffers)
	h.store.mu.Unlock()
	if offerCount != 1 {
		t.Fatalf("pool offers after crash=%d, want 1", offerCount)
	}
	h.clock.Advance(31 * time.Second)
	h.store.mu.Lock()
	for key, offer := range h.store.poolOffers {
		offer.leaseExpiresAtMs = 0
		h.store.poolOffers[key] = offer
	}
	h.store.mu.Unlock()
	recovered, _, err := h.svc.CreateJob(ctx, opts, job)
	if err != nil {
		t.Fatalf("recovery after accept expiry: %v", err)
	}
	attemptRaw, _, err := h.store.Load(ctx, domain.KindAttempt, dispatchAttemptID(recovered.ID))
	if err != nil {
		t.Fatalf("recovered attempt entity missing: %v", err)
	}
	var attempt domain.Attempt
	if err := json.Unmarshal(attemptRaw, &attempt); err != nil {
		t.Fatal(err)
	}
	if attempt.ID == "" || attempt.SystemID == "" {
		t.Fatalf("bad recovered attempt %+v", attempt)
	}
	nowMs := h.clock.Now().UnixMilli()
	h.store.mu.Lock()
	storedOffer := h.store.poolOffers[pool.ID+":"+attempt.ID]
	offerCount = len(h.store.poolOffers)
	h.store.mu.Unlock()
	if storedOffer.leaseExpiresAtMs != 0 || storedOffer.acceptLeaseExpiresAtMs != attempt.LeaseExpiresAtMs || attempt.LeaseExpiresAtMs > nowMs {
		t.Fatalf("attempt lease=%d stored offer=%+v now=%d", attempt.LeaseExpiresAtMs, storedOffer, nowMs)
	}
	if offerCount != 1 {
		t.Fatalf("recovery duplicated pool offers: %d", offerCount)
	}
	h.store.mu.Lock()
	actionDue, actionOK := h.store.poolActions[pool.ID+":"+attempt.ID]
	h.store.mu.Unlock()
	if !actionOK || actionDue < 0 {
		t.Fatalf("lifecycle action due=%d ok=%v, want recovery obligation", actionDue, actionOK)
	}
}
