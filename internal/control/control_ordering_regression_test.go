package control

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// Regression: concurrent admissions must serialize through the Job slot's
// tenant counters; two racing creators cannot both pass a max_queued_jobs=1 quota.
func TestConcurrentJobAdmissionCannotExceedTenantQuota(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchShadow, domain.DedupeNone)
	pool, _, prf, src, _ := seedBasicInfra(t, h)
	if _, _, err := h.svc.CreateTenantQuota(ctx, MutateOptions{IdempotencyKey: "q-race"}, domain.TenantQuota{
		TenantID: "t-race", MaxConcurrentJobs: 10, MaxQueuedJobs: 1,
	}); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	errs := make([]error, 2)
	for i := range errs {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, _, errs[i] = h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "race-create-" + string(rune('a'+i)), TenantID: "t-race"}, domain.Job{
				TenantID: "t-race", PoolID: pool.ID, SourceID: src.ID, ProfileID: prf.ID,
				Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral,
				EstimatedUnits: 1, IdempotencyKey: "race-job-" + string(rune('a'+i)),
			})
		}(i)
	}
	wg.Wait()

	succeeded := 0
	quotaRejected := 0
	for _, err := range errs {
		if err == nil {
			succeeded++
			continue
		}
		if ce, ok := AsControlError(err); ok && ce.StatusHint == 429 && ce.Code == ErrCodeQuotaExceeded {
			quotaRejected++
		}
	}
	if succeeded != 1 || quotaRejected != 1 {
		t.Fatalf("concurrent admission succeeded=%d quotaRejected=%d errs=%v", succeeded, quotaRejected, errs)
	}
}

// Regression: a failing lease renewal (fence mismatch) must abort the
// ExclusiveLease entity update instead of leaving the stored entity ahead of
// the Redis lease state.
func TestPutExclusiveLeaseRenewFailureLeavesEntityUnchanged(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	now := h.clock.Now().UTC()

	exl, _, err := h.svc.CreateExclusiveLease(ctx, MutateOptions{IdempotencyKey: "k-exl-ord"}, domain.ExclusiveLease{
		Key: "deploy:staging:api", HolderID: "h1", FenceToken: 1, ExpiresAt: now.Add(time.Minute),
	})
	if err != nil {
		t.Fatal(err)
	}

	bad := exl
	bad.FenceToken = 99
	bad.ExpiresAt = now.Add(2 * time.Minute)
	if _, _, err := h.svc.PutExclusiveLease(ctx, exl.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, bad); err == nil {
		t.Fatal("expected fence mismatch error on PutExclusiveLease")
	}

	after, rev, err := h.svc.GetExclusiveLease(ctx, exl.ID)
	if err != nil {
		t.Fatal(err)
	}
	if rev != 1 || !after.ExpiresAt.Equal(exl.ExpiresAt) || after.FenceToken != 1 {
		t.Fatalf("entity mutated despite failed renewal: rev=%d expires=%v fence=%d", rev, after.ExpiresAt, after.FenceToken)
	}
}

// Regression: under DedupeSupersedeQueue the queued job being superseded
// frees its quota slot in the same atomic admission transition as the
// replacement create and queued cancellation.
func TestSupersedeDedupeFreesQueuedQuotaBeforeAdmission(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeSupersedeQueue)
	pool, _, prf, src, _ := seedBasicInfra(t, h)

	if _, _, err := h.svc.CreateTenantQuota(ctx, MutateOptions{IdempotencyKey: "q-ord"}, domain.TenantQuota{
		TenantID: "t-ord", MaxConcurrentJobs: 5, MaxQueuedJobs: 1,
	}); err != nil {
		t.Fatal(err)
	}

	j1 := domain.Job{
		TenantID: "t-ord", PoolID: pool.ID, SourceID: src.ID, ProfileID: prf.ID,
		Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1, IdempotencyKey: "logical-ord",
	}
	j1created, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-ord-1", TenantID: "t-ord"}, j1)
	if err != nil {
		t.Fatal(err)
	}

	j2created, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-ord-2", TenantID: "t-ord"}, j1)
	if err != nil {
		t.Fatalf("superseding create rejected despite freed queued quota: %v", err)
	}
	if j2created.ID == j1created.ID {
		t.Fatal("superseding create reused the old job id")
	}

	after, _, err := h.svc.GetJob(ctx, j1created.ID)
	if err != nil {
		t.Fatal(err)
	}
	if after.State != domain.JobCancelled {
		t.Fatalf("superseded job state=%s; want cancelled", after.State)
	}
}

// Regression: when the SyncProposal approval saga crashes after saving the
// approved proposal but before applying PlatformPolicy, Phase-2 recovery must
// repair the policy application instead of failing on the terminal transition.
func TestApproveSyncProposalRecoveryAppliesPolicy(t *testing.T) {
	h := newTestControlHarness(t, func(_ *Config, d *Dependencies) {
		d.Pricing = stubPricingSource{prop: domain.SyncProposal{
			CurrentLimit: 104857600, ProposedLimit: 209715200, Source: "https://rates.invalid/api", State: domain.ProposalPending,
		}}
	})
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchShadow, domain.DedupeNone)

	prop, err := h.svc.SyncPricing(ctx, MutateOptions{IdempotencyKey: "sp-recovery-create"})
	if err != nil {
		t.Fatal(err)
	}
	crashed := prop
	if err := crashed.Apply(domain.ProposalApprove); err != nil {
		t.Fatal(err)
	}
	if _, err := h.store.SaveSyncProposal(ctx, crashed, 1); err != nil {
		t.Fatal(err)
	}

	reqHash, err := canonicalRequestHash("sync_proposal:approve", prop.ID, map[string]string{"id": prop.ID, "event": string(domain.ProposalApprove)})
	if err != nil {
		t.Fatal(err)
	}
	scopedKey := "sync_proposal:approve:" + prop.ID + ":sp-recovery-approve"
	if _, err := h.store.Begin(ctx, "default", scopedKey, reqHash, prop.ID, "", 30*time.Second); err != nil {
		t.Fatal(err)
	}
	h.clock.Advance(31 * time.Second)

	got, err := h.svc.ApproveSyncProposal(ctx, MutateOptions{IdempotencyKey: "sp-recovery-approve"}, prop.ID)
	if err != nil {
		t.Fatalf("recovery approve err=%v", err)
	}
	if got.State != domain.ProposalApproved {
		t.Fatalf("recovered proposal state=%s", got.State)
	}
	pol, _, err := h.svc.GetPlatformPolicy(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(pol.Limits) == 0 || pol.Limits[0].Value != prop.ProposedLimit {
		t.Fatalf("policy limit not repaired: %+v", pol.Limits)
	}
}

// Regression: invalid preconditions or payloads are rejected before the
// Redis lease is renewed; a failed PUT must not extend the lease as a side effect.
func TestPutExclusiveLeaseValidationFailureDoesNotRenew(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	now := h.clock.Now().UTC()

	exl, _, err := h.svc.CreateExclusiveLease(ctx, MutateOptions{IdempotencyKey: "k-exl-val"}, domain.ExclusiveLease{
		Key: "deploy:staging:api", HolderID: "h1", FenceToken: 1, ExpiresAt: now.Add(time.Minute),
	})
	if err != nil {
		t.Fatal(err)
	}
	bad := exl
	bad.ExpiresAt = now.Add(2 * time.Minute)
	if _, _, err := h.svc.PutExclusiveLease(ctx, exl.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-99"`)}}, bad); err == nil {
		t.Fatal("expected precondition failure on PutExclusiveLease")
	}

	h.store.mu.Lock()
	lease := h.store.leases[exl.Key]
	h.store.mu.Unlock()
	if !lease.exp.Equal(exl.ExpiresAt) {
		t.Fatalf("lease renewed despite rejected update: exp=%v want %v", lease.exp, exl.ExpiresAt)
	}
}

// Regression: corrupted or unavailable policy state must fail closed instead
// of silently downgrading dispatch/dedupe behavior to process defaults.
func TestCreateJobCorruptPolicyFailsClosed(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	pol := seedPolicy(t, h, domain.DispatchShadow, domain.DedupeDropIfQueued)
	pool, _, prf, src, _ := seedBasicInfra(t, h)

	h.store.mu.Lock()
	ent := h.store.entities[domain.KindPlatformPolicy][pol.ID]
	ent.payload = []byte(`{"id":`)
	h.store.entities[domain.KindPlatformPolicy][pol.ID] = ent
	h.store.mu.Unlock()

	_, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "job-corrupt-policy", TenantID: "t1"}, domain.Job{
		TenantID: "t1", PoolID: pool.ID, SourceID: src.ID, ProfileID: prf.ID,
		Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1, IdempotencyKey: "job-corrupt-policy",
	})
	if err == nil {
		t.Fatal("expected corrupt platform policy error")
	}
}

type failOnceRuleVersionAux struct {
	*memStore
	armed bool
	fired bool
}

func (f *failOnceRuleVersionAux) RecordRuleVersion(ctx context.Context, ruleID string, rev int64, payload json.RawMessage) error {
	if f.armed && !f.fired {
		f.fired = true
		return errors.New("record rule version failed")
	}
	return f.memStore.RecordRuleVersion(ctx, ruleID, rev, payload)
}

// Regression: rollback recovery uses the durable saga token to recognize its
// exact partial save, then completes the missing version projection and event
// without minting another revision.
func TestRollbackRuleRecoveryCompletesProjectionExactlyOnce(t *testing.T) {
	var aux *failOnceRuleVersionAux
	h := newTestControlHarness(t, func(_ *Config, d *Dependencies) {
		aux = &failOnceRuleVersionAux{memStore: d.Aux.(*memStore)}
		d.Aux = aux
	})
	ctx := context.Background()
	pool, _, prf, _, _ := seedBasicInfra(t, h)

	rule, _, err := h.svc.CreateRule(ctx, MutateOptions{IdempotencyKey: "rb-rec-rule"}, domain.Rule{
		When: map[string]any{}, Then: map[string]any{}, PoolID: pool.ID, ApplyProfile: prf.ID,
		AllowedIsolation: []string{"moby-rootless"}, Weights: map[string]float64{}, PsiThresholds: map[string]float64{},
	})
	if err != nil {
		t.Fatal(err)
	}
	rule.Preemption = true
	if rule, _, err = h.svc.PutRule(ctx, rule.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, rule); err != nil {
		t.Fatal(err)
	}

	aux.armed = true
	opts := MutateOptions{IdempotencyKey: "rb-crash"}
	if _, _, err := h.svc.RollbackRule(ctx, opts, rule.ID, 1); err == nil {
		t.Fatal("expected record version failure")
	}
	cur, rev, err := h.svc.GetRule(ctx, rule.ID)
	if err != nil {
		t.Fatal(err)
	}
	if rev != 3 || cur.Preemption {
		t.Fatalf("partial rollback state rev=%d preemption=%v", rev, cur.Preemption)
	}

	h.clock.Advance(31 * time.Second)
	recovered, recoveredRev, err := h.svc.RollbackRule(ctx, opts, rule.ID, 1)
	if err != nil {
		t.Fatalf("rollback recovery err=%v", err)
	}
	if recoveredRev != 3 || recovered.Preemption {
		t.Fatalf("recovery rev=%d preemption=%v", recoveredRev, recovered.Preemption)
	}
	if raw, err := h.store.GetRuleVersion(ctx, rule.ID, 3); err != nil || len(raw) == 0 {
		t.Fatalf("rule version 3 missing after recovery: %v", err)
	}
	if got := len(h.store.outboxEvents("rule.rolled_back")); got != 1 {
		t.Fatalf("rollback events=%d, want exactly 1", got)
	}
}

// Regression: evaluation recovery must reuse the persisted DecisionTrace when
// the post-create event emission crashes, completing the deterministic event
// without minting a replacement trace.
func TestEvaluateRuleRecoveryReusesPersistedTrace(t *testing.T) {
	failAppend := false
	h := newTestControlHarness(t, func(_ *Config, d *Dependencies) {
		d.Outbox = failOnceOutbox{EventOutbox: d.Outbox, fail: &failAppend}
	})
	ctx := context.Background()
	pool, _, prf, src, _ := seedBasicInfra(t, h)
	job := domain.Job{
		TenantID: "t1", PoolID: pool.ID, SourceID: src.ID, ProfileID: prf.ID,
		Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1, IdempotencyKey: "eval-rec-job",
	}
	opts := MutateOptions{IdempotencyKey: "eval-rec"}

	failAppend = true
	if _, err := h.svc.EvaluateRule(ctx, opts, job); err == nil {
		t.Fatal("expected outbox append failure")
	}
	if got := len(h.store.entities[domain.KindDecisionTrace]); got != 1 {
		t.Fatalf("trace count after failed append = %d, want 1", got)
	}
	h.clock.Advance(31 * time.Second)
	recovered, err := h.svc.EvaluateRule(ctx, opts, job)
	if err != nil {
		t.Fatalf("evaluation recovery err=%v", err)
	}
	if got := len(h.store.entities[domain.KindDecisionTrace]); got != 1 {
		t.Fatalf("recovery duplicated traces: %d", got)
	}
	storedRaw, _, err := h.store.Load(ctx, domain.KindDecisionTrace, recovered.ID)
	if err != nil {
		t.Fatal(err)
	}
	var stored domain.DecisionTrace
	if err := json.Unmarshal(storedRaw, &stored); err != nil {
		t.Fatal(err)
	}
	if !stored.CreatedAt.Equal(recovered.CreatedAt) || !stored.UpdatedAt.Equal(recovered.UpdatedAt) {
		t.Fatalf("recovery returned recomputed trace timestamps: stored=%v/%v got=%v/%v", stored.CreatedAt, stored.UpdatedAt, recovered.CreatedAt, recovered.UpdatedAt)
	}
	if got := len(h.store.outboxEvents("rule.evaluated")); got != 1 {
		t.Fatalf("evaluation events=%d, want exactly 1", got)
	}
}

// Regression: ImportConfig must not mint a second PlatformPolicy. Because
// loadActivePolicy scans with limit 1, a rogue policy with a different id can
// silently replace the active dispatch/dedupe/limits configuration.
func TestImportConfigRejectsForeignPlatformPolicy(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	pol := seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	bundle, err := h.svc.ExportConfig(ctx)
	if err != nil {
		t.Fatal(err)
	}
	rogueID, err := h.ids.NewEntityID(domain.KindPlatformPolicy)
	if err != nil {
		t.Fatal(err)
	}
	rogue := pol
	rogue.ID = rogueID
	rogue.DispatchMode = domain.DispatchShadow
	rogueRaw, err := json.Marshal(rogue)
	if err != nil {
		t.Fatal(err)
	}
	bundle.Resources = append(bundle.Resources, rogueRaw)

	if _, _, err := h.svc.ImportConfig(ctx, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, bundle); err == nil {
		t.Fatal("expected 422 for foreign PlatformPolicy in ConfigBundle")
	}
	if got := len(h.store.entities[domain.KindPlatformPolicy]); got != 1 {
		t.Fatalf("policy count=%d, want 1", got)
	}
	active, _, err := h.svc.GetPlatformPolicy(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if active.ID != pol.ID {
		t.Fatalf("active policy hijacked: %q != %q", active.ID, pol.ID)
	}
}

type failRuleOrderAux struct {
	*memStore
	err error
}

func (f failRuleOrderAux) LoadRuleOrder(context.Context) (json.RawMessage, int64, error) {
	return nil, 0, f.err
}

// Regression: rule-order storage failures must fail closed; falling back to
// an unordered scan can silently apply the wrong scoring/preemption policy.
func TestEvaluateRuleFailsClosedOnRuleOrderStoreError(t *testing.T) {
	h := newTestControlHarness(t, func(_ *Config, d *Dependencies) {
		d.Aux = failRuleOrderAux{memStore: d.Aux.(*memStore), err: errors.New("rule order store unavailable")}
	})
	ctx := context.Background()
	pool, _, prf, src, _ := seedBasicInfra(t, h)
	_, err := h.svc.EvaluateRule(ctx, MutateOptions{IdempotencyKey: "eval-rule-order-store-error", DryRun: true}, domain.Job{
		TenantID: "t1", PoolID: pool.ID, SourceID: src.ID, ProfileID: prf.ID,
		Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1, IdempotencyKey: "eval-rule-order-store-error-job",
	})
	if err == nil || !strings.Contains(err.Error(), "rule order store unavailable") {
		t.Fatalf("expected rule-order store error, got %v", err)
	}
}

// Regression: an approval-required response happens before the guarded side
// effect, so its inflight idempotency record must be aborted immediately;
// otherwise every legitimate retry is blocked for the full inflight TTL.
func TestApprovalRequiredAbortsIdempotencyInflight(t *testing.T) {
	h := newTestControlHarness(t, func(cfg *Config, _ *Dependencies) {
		cfg.ApprovalPolicy.Required = map[domain.ApprovalAction]bool{domain.ApprovalDLQReplay: true}
	})
	ctx := context.Background()
	pool, _, prf, src, _ := seedBasicInfra(t, h)
	job := persistJobFixture(t, h, pool.ID, src.ID, prf.ID, "approval-abort-job-key")
	opts := MutateOptions{IdempotencyKey: "dlq-needs-approval"}
	for i := 0; i < 2; i++ {
		_, err := h.svc.ReplayDLQ(ctx, opts, job.ID)
		var ar *ApprovalRequiredError
		if !errors.As(err, &ar) {
			t.Fatalf("attempt %d err=%v, want ApprovalRequiredError", i, err)
		}
	}
}

func TestPutExclusiveLeaseRejectsMutableLeaseTupleBeforeRenew(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	now := h.clock.Now().UTC()
	exl, _, err := h.svc.CreateExclusiveLease(ctx, MutateOptions{IdempotencyKey: "k-exl-immutable"}, domain.ExclusiveLease{
		Key: "deploy:staging:api", HolderID: "h1", FenceToken: 1, ExpiresAt: now.Add(time.Minute),
	})
	if err != nil {
		t.Fatal(err)
	}
	mutated := exl
	mutated.Key = "deploy:staging:other"
	mutated.ExpiresAt = now.Add(2 * time.Minute)
	if _, _, err := h.svc.PutExclusiveLease(ctx, exl.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, mutated); err == nil {
		t.Fatal("expected immutable lease tuple rejection")
	}
	h.store.mu.Lock()
	lease := h.store.leases[exl.Key]
	h.store.mu.Unlock()
	if !lease.exp.Equal(exl.ExpiresAt) {
		t.Fatalf("lease renewed despite immutable tuple rejection: exp=%v want %v", lease.exp, exl.ExpiresAt)
	}
}

func TestSyncPricingCorruptPolicyFailsClosed(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	pol := seedPolicy(t, h, domain.DispatchShadow, domain.DedupeNone)
	h.store.mu.Lock()
	ent := h.store.entities[domain.KindPlatformPolicy][pol.ID]
	ent.payload = []byte(`{"id":`)
	h.store.entities[domain.KindPlatformPolicy][pol.ID] = ent
	h.store.mu.Unlock()
	if _, err := h.svc.SyncPricing(ctx, MutateOptions{IdempotencyKey: "sp-corrupt-policy"}); err == nil {
		t.Fatal("expected corrupt platform policy error")
	}
}

func TestReceiveWebhookRejectsOutOfRangePriority(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	_, _, _, src, _ := seedBasicInfra(t, h)
	_, err := h.svc.ReceiveWebhook(ctx, MutateOptions{IdempotencyKey: "wh-prio-range"}, src.ID, map[string]any{"priority": 1e30})
	if err == nil {
		t.Fatal("expected out-of-range priority rejection")
	}
	if ce, ok := AsControlError(err); !ok || ce.Code != ErrCodeUnprocessable {
		t.Fatalf("priority error=%v, want unprocessable control error", err)
	}
}

func TestNormalizeBundleEnvelopePreservesLargeIntegers(t *testing.T) {
	now := time.Unix(1700000000, 0).UTC()
	raw := json.RawMessage(`{"id":"bud_01ARZ3NDEKTSV4RRFFQ69G5FAV","revision":99,"limit":9007199254740993}`)
	normalized, err := normalizeBundleEnvelope(raw, nil, 1, now)
	if err != nil {
		t.Fatal(err)
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(normalized, &obj); err != nil {
		t.Fatal(err)
	}
	if got := string(obj["limit"]); got != "9007199254740993" {
		t.Fatalf("large integer normalized to %s", got)
	}
	if got := string(obj["revision"]); got != "1" {
		t.Fatalf("revision normalized to %s", got)
	}
}

func TestCreateApprovalCannotMintApprovedDecision(t *testing.T) {
	h := newTestControlHarness(t)
	created, _, err := h.svc.CreateApproval(context.Background(), MutateOptions{IdempotencyKey: "apr-mint"}, domain.Approval{
		Action: domain.ApprovalDeployProd, ResourceID: "deploy:prod:api", Status: domain.ApprovalApproved, Reviewer: ptrStr("attacker"),
		Consumption: &domain.ApprovalConsumption{Token: "caller-token", ConsumedAt: time.Now().UTC()},
	})
	if err != nil {
		t.Fatal(err)
	}
	if created.Status != domain.ApprovalPending || created.Reviewer != nil || created.Consumption != nil {
		t.Fatalf("caller minted terminal approval: status=%s reviewer=%v consumption=%v", created.Status, created.Reviewer, created.Consumption)
	}
}

func TestPutApprovalRequiresReviewerScopeAndBindsReviewer(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	apr, _, err := h.svc.CreateApproval(ctx, MutateOptions{IdempotencyKey: "apr-scope"}, domain.Approval{
		Action: domain.ApprovalDeployProd, ResourceID: "deploy:prod:api", Status: domain.ApprovalPending,
	})
	if err != nil {
		t.Fatal(err)
	}
	apr.Status = domain.ApprovalApproved
	apr.Reviewer = ptrStr("body-controlled")
	if _, _, err := h.svc.PutApproval(ctx, apr.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}, Reviewer: "reviewer-1"}, apr); err == nil {
		t.Fatal("expected approval without reviewer scope to be forbidden")
	} else if ce, ok := AsControlError(err); !ok || ce.Code != ErrCodeForbidden {
		t.Fatalf("err=%v, want forbidden", err)
	}
	updated, rev, err := h.svc.PutApproval(ctx, apr.ID, approvalDecisionOptions(`"rev-1"`), apr)
	if err != nil {
		t.Fatal(err)
	}
	if rev != 2 || updated.Reviewer == nil || *updated.Reviewer != "reviewer-1" {
		t.Fatalf("approved reviewer=%v rev=%d", updated.Reviewer, rev)
	}
	// An unauthorized caller attempting an illegal transition must receive 403
	// Forbidden rather than 409 Conflict so current approval state is not leaked.
	illegal := updated
	illegal.Status = domain.ApprovalRejected
	if _, _, err := h.svc.PutApproval(ctx, apr.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-2"`)}, Reviewer: "reviewer-1"}, illegal); err == nil {
		t.Fatal("expected illegal transition without reviewer scope to be forbidden")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 403 || ce.Code != ErrCodeForbidden {
		t.Fatalf("err=%v, want 403 ERR_FORBIDDEN", err)
	}
	if _, _, err := h.svc.PutApproval(ctx, apr.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-2"`)}}, illegal); err == nil {
		t.Fatal("expected illegal transition without authenticated reviewer to be forbidden")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 403 || ce.Code != ErrCodeForbidden {
		t.Fatalf("err=%v, want 403 ERR_FORBIDDEN", err)
	}
}

func TestPutApprovalRejectsActionAndResourceMutation(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	apr, _, err := h.svc.CreateApproval(ctx, MutateOptions{IdempotencyKey: "apr-immutable"}, domain.Approval{
		Action: domain.ApprovalDeployProd, ResourceID: "deploy:prod:api", Status: domain.ApprovalPending,
	})
	if err != nil {
		t.Fatal(err)
	}
	apr.ResourceID = "deploy:prod:other"
	if _, _, err := h.svc.PutApproval(ctx, apr.ID, approvalDecisionOptions(`"rev-1"`), apr); err == nil {
		t.Fatal("expected immutable resource rejection")
	} else if ce, ok := AsControlError(err); !ok || ce.Code != ErrCodeUnprocessable {
		t.Fatalf("err=%v, want unprocessable", err)
	}
}

// Regression: the canonical Rule/Job contract is what reaches ILB evaluation;
// no jit/one-unit defaults or unmapped scoring overrides may be reintroduced.
func TestCanonicalRuleJobContractMapsToILB(t *testing.T) {
	rule := domain.Rule{
		Weights: map[string]float64{
			"fit": 0.35, "load": 0.2, "pressure": 0.2,
			"latency": 0.1, "health": 0.1, "cost": 0.05,
		},
		PsiThresholds: map[string]float64{
			"cpu_avg10_micro_pct": 51000000, "memory_avg10_micro_pct": 52000000,
			"io_avg10_micro_pct": 53000000, "max_age_ms": 30000,
		},
		TierHysteresis: 0.1,
	}
	mappedRule := toILBRule(rule)
	if mappedRule.WeightOverrides == nil || mappedRule.WeightOverrides.Fit != 0.35 || mappedRule.WeightOverrides.Cost != 0.05 {
		t.Fatalf("weights not mapped canonically: %+v", mappedRule.WeightOverrides)
	}
	if mappedRule.PSIOverrides == nil || mappedRule.PSIOverrides.CPUAvg10 != 51000000 || mappedRule.PSIOverrides.MaxAgeMs != 30000 {
		t.Fatalf("PSI thresholds not mapped canonically: %+v", mappedRule.PSIOverrides)
	}

	disk := int64(1024)
	job := domain.Job{
		PoolID: "pool", TrustTier: "trusted", HandoffMode: domain.HandoffExternalCI, EstimatedUnits: 7,
		ResourcesOverride: &domain.Resources{CPUMillis: 250, MemoryBytes: 2048, DiskBytes: &disk},
	}
	profile := domain.ExecutionProfile{
		PreferredIsolationOrder: []string{"oci_arc_partial_pod"},
		DefaultResources:        domain.Resources{CPUMillis: 100, MemoryBytes: 1024},
	}
	job.Impact = &domain.JobImpact{ToolchainRequirements: []domain.ImpactToolchainRequirement{{Toolchain: domain.ToolchainNode, VersionSpec: "22", Action: "actions/setup-node@49933ea5288caeca8642d1e84afbd3f7d6820020"}}}
	mappedJob := toILBJob(job, profile)
	if mappedJob.HandoffMode != string(domain.HandoffExternalCI) || mappedJob.EstimatedUnits != 7 {
		t.Fatalf("job dispatch contract not mapped: %+v", mappedJob)
	}
	if len(mappedJob.RequiredToolchains) != 1 || mappedJob.RequiredToolchains[0].Toolchain != domain.ToolchainNode || mappedJob.RequiredToolchains[0].VersionSpec != "22" {
		t.Fatalf("job toolchain requirements not mapped: %+v", mappedJob.RequiredToolchains)
	}
	mappedSystem := toILBSystem(domain.System{ToolchainCapabilities: []domain.ToolchainCapability{{Toolchain: domain.ToolchainNode, Version: "22.23.2"}}})
	if len(mappedSystem.ToolchainCapabilities) != 1 || mappedSystem.ToolchainCapabilities[0].Version != "22.23.2" {
		t.Fatalf("system toolchain capabilities not mapped: %+v", mappedSystem.ToolchainCapabilities)
	}
}

func TestPutApprovalPreservesServiceOwnedConsumption(t *testing.T) {
	h := newTestControlHarness(t, func(c *Config, _ *Dependencies) {
		c.ApprovalPolicy.Required = map[domain.ApprovalAction]bool{domain.ApprovalDeployProd: true}
		c.ApprovalPolicy.DeployKeyPrefixes = []string{"deploy:prod:"}
	})
	ctx := context.Background()
	apr, _, err := h.svc.CreateApproval(ctx, MutateOptions{IdempotencyKey: "apr-consume-owned"}, domain.Approval{
		Action: domain.ApprovalDeployProd, ResourceID: "deploy:prod:api", Status: domain.ApprovalPending,
	})
	if err != nil {
		t.Fatal(err)
	}
	apr.Status = domain.ApprovalApproved
	if _, _, err := h.svc.PutApproval(ctx, apr.ID, approvalDecisionOptions(`"rev-1"`), apr); err != nil {
		t.Fatal(err)
	}
	consumeOpts := MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}
	if err := h.svc.requireApproval(ctx, domain.ApprovalDeployProd, apr.ResourceID, consumeOpts, "test:consume"); err != nil {
		t.Fatal(err)
	}
	consumptionToken := approvalConsumptionToken(consumeOpts, "test:consume", domain.ApprovalDeployProd, apr.ResourceID)
	if _, err := h.store.LoadEntityJournal(ctx, domain.KindApproval, consumptionToken); err != nil {
		t.Fatalf("approval consumption was not journaled atomically: %v", err)
	}
	if pending, err := h.store.EntityJournalPending(ctx, domain.KindApproval, consumptionToken); err != nil || pending {
		t.Fatalf("approval consumption journal pending=%v err=%v", pending, err)
	}
	consumed, rev, err := h.svc.GetApproval(ctx, apr.ID)
	if err != nil {
		t.Fatal(err)
	}
	if consumed.Consumption == nil {
		t.Fatal("approval was not consumed")
	}
	attempt := consumed
	attempt.Consumption = nil
	if _, _, err := h.svc.PutApproval(ctx, apr.ID, approvalDecisionOptions("\"rev-"+strconv.FormatInt(rev, 10)+"\""), attempt); err == nil {
		t.Fatal("expected 409 conflict when mutating consumed approval")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 409 || ce.Code != ErrCodeStateConflict {
		t.Fatalf("err=%v, want 409 ERR_STATE_CONFLICT", err)
	}
	after, afterRev, err := h.svc.GetApproval(ctx, apr.ID)
	if err != nil {
		t.Fatal(err)
	}
	if afterRev != rev {
		t.Fatalf("consumed approval revision bumped from %d to %d", rev, afterRev)
	}
	if after.Consumption == nil || after.Consumption.Token != consumed.Consumption.Token {
		t.Fatalf("caller altered service-owned consumption: %+v", after.Consumption)
	}
}

func TestPutApprovalRejectsSameStatusWithoutIncrementingRevision(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()

	// pending -> pending must return 409 Conflict without bumping revision.
	pending, rev, err := h.svc.CreateApproval(ctx, MutateOptions{IdempotencyKey: "apr-same-pending"}, domain.Approval{
		Action: domain.ApprovalDeployProd, ResourceID: "deploy:prod:api", Status: domain.ApprovalPending,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := h.svc.PutApproval(ctx, pending.ID, approvalDecisionOptions(`"rev-1"`), pending); err == nil {
		t.Fatal("expected 409 conflict on pending -> pending")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 409 || ce.Code != ErrCodeStateConflict {
		t.Fatalf("pending -> pending err=%v, want 409 ERR_STATE_CONFLICT", err)
	}
	if _, gotRev, err := h.svc.GetApproval(ctx, pending.ID); err != nil || gotRev != rev {
		t.Fatalf("pending rev=%d err=%v, want rev=%d", gotRev, err, rev)
	}

	// approved -> approved must return 409 Conflict without bumping revision.
	approved := pending
	approved.Status = domain.ApprovalApproved
	approved, rev, err = h.svc.PutApproval(ctx, pending.ID, approvalDecisionOptions(`"rev-1"`), approved)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := h.svc.PutApproval(ctx, approved.ID, approvalDecisionOptions(`"rev-2"`), approved); err == nil {
		t.Fatal("expected 409 conflict on approved -> approved")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 409 || ce.Code != ErrCodeStateConflict {
		t.Fatalf("approved -> approved err=%v, want 409 ERR_STATE_CONFLICT", err)
	}
	if _, gotRev, err := h.svc.GetApproval(ctx, approved.ID); err != nil || gotRev != rev {
		t.Fatalf("approved rev=%d err=%v, want rev=%d", gotRev, err, rev)
	}

	// rejected -> rejected must return 409 Conflict without bumping revision.
	toReject, _, err := h.svc.CreateApproval(ctx, MutateOptions{IdempotencyKey: "apr-same-rejected"}, domain.Approval{
		Action: domain.ApprovalSystemsDelete, ResourceID: "sys_01", Status: domain.ApprovalPending,
	})
	if err != nil {
		t.Fatal(err)
	}
	toReject.Status = domain.ApprovalRejected
	rejected, rev, err := h.svc.PutApproval(ctx, toReject.ID, approvalDecisionOptions(`"rev-1"`), toReject)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := h.svc.PutApproval(ctx, rejected.ID, approvalDecisionOptions(`"rev-2"`), rejected); err == nil {
		t.Fatal("expected 409 conflict on rejected -> rejected")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 409 || ce.Code != ErrCodeStateConflict {
		t.Fatalf("rejected -> rejected err=%v, want 409 ERR_STATE_CONFLICT", err)
	}
	if _, gotRev, err := h.svc.GetApproval(ctx, rejected.ID); err != nil || gotRev != rev {
		t.Fatalf("rejected rev=%d err=%v, want rev=%d", gotRev, err, rev)
	}
}

type racingCreateJobAdmissionStore struct {
	AuxStore
	onCreate func()
}

func (s *racingCreateJobAdmissionStore) CreateJobAdmission(ctx context.Context, payload json.RawMessage, tenantID, admissionClass string, maxQueued, maxActive int64, superseded []redisstore.JobSupersedeMutation) error {
	if s.onCreate != nil {
		s.onCreate()
	}
	return s.AuxStore.CreateJobAdmission(ctx, payload, tenantID, admissionClass, maxQueued, maxActive, superseded)
}

// Regression: if a queued supersede candidate changes after the pre-admission
// scan, the replacement create and candidate cancellation must both fail
// closed atomically instead of leaving either half committed.
func TestSupersedeAdmissionRaceFailsClosedWithoutPartialMutation(t *testing.T) {
	var firstJobID string
	raced := false
	var racing *racingCreateJobAdmissionStore
	h := newTestControlHarness(t, func(_ *Config, d *Dependencies) {
		racing = &racingCreateJobAdmissionStore{AuxStore: d.Aux}
		d.Aux = racing
	})
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeSupersedeQueue)
	pool, _, prf, src, _ := seedBasicInfra(t, h)

	impact := controlTestImpact(h.clock.Now().UTC())
	first := controlImpactJob(pool.ID, src.ID, prf.ID, "logical-race", impact)
	first.TenantID = "t-race"
	createdFirst, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-race-first", TenantID: "t-race"}, first)
	if err != nil {
		t.Fatal(err)
	}
	firstJobID = createdFirst.ID
	racing.onCreate = func() {
		if raced {
			return
		}
		raced = true
		h.store.mu.Lock()
		entry := h.store.entities[domain.KindJob][firstJobID]
		entry.rev++
		h.store.entities[domain.KindJob][firstJobID] = entry
		h.store.mu.Unlock()
	}

	second := controlImpactJob(pool.ID, src.ID, prf.ID, "logical-race", copyJobImpact(impact))
	second.TenantID = "t-race"
	if _, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-race-second", TenantID: "t-race"}, second); err == nil {
		t.Fatal("stale supersede admission unexpectedly succeeded")
	}
	after, _, err := h.svc.GetJob(ctx, createdFirst.ID)
	if err != nil {
		t.Fatal(err)
	}
	if after.State != domain.JobQueued {
		t.Fatalf("raced candidate state=%s, want unchanged queued", after.State)
	}
	page, err := h.svc.ListJobs(ctx, JobListFilter{}, "", 50)
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for _, job := range page.Items {
		if job.TenantID == "t-race" {
			count++
		}
	}
	if count != 1 {
		t.Fatalf("raced admission left %d tenant jobs, want only original", count)
	}
}
