package control

import (
	"context"
	"errors"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func TestJobSecondaryIndexLazyPruningInControlService(t *testing.T) {
	h := newTestControlHarness(t, func(cfg *Config, _ *Dependencies) {
		cfg.DefaultPageLimit = 1
		cfg.MaxPageLimit = 1
	})
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchShadow, domain.DedupeDropIfQueued)
	pool, _, prf, src, _ := seedBasicInfra(t, h)

	// 1. ReconcileWorkflowConcurrency lazily prunes stale empty group and active-only group.
	staleMember, err := redisstore.JobConcurrencyQueuedMember(1001, "stale-empty")
	if err != nil {
		t.Fatal(err)
	}
	h.store.mu.Lock()
	h.store.jobConcQueued[staleMember] = struct{}{}
	h.store.mu.Unlock()

	if _, err := h.svc.ReconcileWorkflowConcurrency(ctx, 5); err != nil {
		t.Fatal(err)
	}
	if refs, _, err := h.store.ScanQueuedJobConcurrencyGroups(ctx, "", 10); err != nil || len(refs) != 0 {
		t.Fatalf("stale concurrency group not pruned: refs=%+v, err=%v", refs, err)
	}

	// 2. CancelPullRequestJobs lazily prunes missing and terminal job IDs from PR index.
	prJob := controlImpactJob(pool.ID, src.ID, prf.ID, "logical-pr-prune", controlPullRequestImpact(h.clock.Now().UTC(), 1001, 17))
	created, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-pr-prune", TenantID: "t-impact"}, prJob)
	if err != nil {
		t.Fatal(err)
	}
	// Inject a missing job ID alongside the real job in the PR index to exercise multi-page + stale pruning.
	prKey, err := redisstore.JobPullRequestIndexKey(1001, 17)
	if err != nil {
		t.Fatal(err)
	}
	h.store.mu.Lock()
	h.store.addSetMemberLocked(h.store.jobPRIdx, prKey, "job_01J00000000000000000009991")
	h.store.mu.Unlock()

	report, err := h.svc.CancelPullRequestJobs(ctx, 1001, 17)
	if err != nil {
		t.Fatal(err)
	}
	if report.Scanned != 2 || report.Matched != 1 || report.Cancelled != 1 || len(report.JobIDs) != 1 || report.JobIDs[0] != created.ID {
		t.Fatalf("unexpected report with stale PR entry: %+v", report)
	}
	if ids, _, err := h.store.ListPullRequestJobIDs(ctx, 1001, 17, "", 10); err != nil || len(ids) != 0 {
		t.Fatalf("stale PR entries not pruned: %v, err=%v", ids, err)
	}

	// 3. scanJobDedupe lazily prunes missing and non-queued job IDs (both drop and supersede).
	dedupeKey, err := redisstore.JobDedupeIdempotencyIndexKey("t-impact", "logical-dedupe-prune")
	if err != nil {
		t.Fatal(err)
	}
	h.store.mu.Lock()
	h.store.addSetMemberLocked(h.store.jobDedupeIdx, dedupeKey, "job_01J00000000000000000009992")
	h.store.addSetMemberLocked(h.store.jobDedupeIdx, dedupeKey, created.ID) // terminal job
	h.store.mu.Unlock()

	candidate := domain.Job{
		TenantID:       "t-impact",
		PoolID:         pool.ID,
		SourceID:       src.ID,
		ProfileID:      prf.ID,
		Priority:       1,
		TrustTier:      "trusted",
		HandoffMode:    domain.HandoffJITEphemeral,
		EstimatedUnits: 1,
		IdempotencyKey: "logical-dedupe-prune",
	}
	if _, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-dedupe-preview", TenantID: "t-impact", DryRun: true}, candidate); err != nil {
		t.Fatal(err)
	}
	if ids, _, err := h.store.ListJobDedupeIDs(ctx, "t-impact", "", "logical-dedupe-prune", false, "", 10); err != nil || len(ids) != 2 {
		t.Fatalf("dry-run changed stale dedupe entries: ids=%v err=%v", ids, err)
	}

	admitted, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-dedupe-prune", TenantID: "t-impact"}, candidate)
	if err != nil {
		t.Fatal(err)
	}
	if ids, _, err := h.store.ListJobDedupeIDs(ctx, "t-impact", "", "logical-dedupe-prune", false, "", 10); err != nil || len(ids) != 1 || ids[0] != admitted.ID {
		t.Fatalf("dedupe index after stale pruning=%v, err=%v, want [%s]", ids, err, admitted.ID)
	}

	// 4. Dry-run admission checks tenant counts via LoadTenantJobCounts.
	if _, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-dedupe-dry", TenantID: "t-impact", DryRun: true}, candidate); err != nil {
		t.Fatal(err)
	}
}

func TestReconcileWorkflowConcurrencyContinuesAfterBrokenGroup(t *testing.T) {
	h := newTestControlHarness(t, func(cfg *Config, _ *Dependencies) {
		cfg.DefaultPageLimit = 1
		cfg.MaxPageLimit = 1
	})
	ctx := context.Background()
	broken, err := redisstore.JobConcurrencyQueuedMember(1001, "a-broken")
	if err != nil {
		t.Fatal(err)
	}
	empty, err := redisstore.JobConcurrencyQueuedMember(1001, "z-empty")
	if err != nil {
		t.Fatal(err)
	}
	h.store.mu.Lock()
	h.store.jobConcQueued[broken] = struct{}{}
	h.store.jobConcQueued[empty] = struct{}{}
	h.store.jobConcurrency["1001\x00a-broken"] = redisstore.JobConcurrencyState{
		Holder: "job_01J00000000000000000009991",
	}
	h.store.mu.Unlock()

	if dispatched, err := h.svc.ReconcileWorkflowConcurrency(ctx, 10); dispatched != 0 || !errors.Is(err, redisstore.ErrConcurrencyConflict) {
		t.Fatalf("reconcile dispatched=%d err=%v, want the broken group error", dispatched, err)
	}
	refs, _, err := h.store.ScanQueuedJobConcurrencyGroups(ctx, "", 10)
	if err != nil || len(refs) != 1 || refs[0].Group != "a-broken" {
		t.Fatalf("later empty group not pruned: refs=%+v err=%v", refs, err)
	}
}
