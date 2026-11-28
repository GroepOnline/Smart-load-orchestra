package control

import (
	"context"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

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
// frees its quota slot before admission, while cancellation still happens only
// after admission succeeds.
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
		Priority: 1, TrustTier: "trusted", IdempotencyKey: "logical-ord",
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
