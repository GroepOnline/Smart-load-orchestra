package control

import (
	"context"
	"encoding/json"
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
	seedPolicy(t, h, domain.DispatchShadow, domain.DedupeNone)
	pool, _, prf, src, _ := seedBasicInfra(t, h)

	// Create a real queued job and corrupt its concurrency state so it is both
	// holder and pending (a genuine ErrConcurrencyConflict).
	corruptJob := createControlConcurrencyJob(t, h, pool.ID, src.ID, prf.ID, "broken-holder", "a-broken", false)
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
		Holder:  corruptJob.ID,
		Pending: []redisstore.JobConcurrencyPendingEntry{{ID: corruptJob.ID, SinceMS: 1000}},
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

func TestReconcileWorkflowConcurrencyRepairsMissingAndTerminalHolders(t *testing.T) {
	h := newTestControlHarness(t, func(cfg *Config, _ *Dependencies) {
		cfg.DefaultPageLimit = 1
		cfg.MaxPageLimit = 1
	})
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	pool, _, prf, src, _ := seedBasicInfra(t, h)

	// 1. Missing holder with no pending jobs is repaired and pruned cleanly.
	missingEmptyMember, err := redisstore.JobConcurrencyQueuedMember(1001, "missing-empty")
	if err != nil {
		t.Fatal(err)
	}
	h.store.mu.Lock()
	h.store.jobConcQueued[missingEmptyMember] = struct{}{}
	h.store.jobConcurrency["1001\x00missing-empty"] = redisstore.JobConcurrencyState{
		Holder: "job_01J00000000000000000009991",
	}
	h.store.mu.Unlock()

	if dispatched, err := h.svc.ReconcileWorkflowConcurrency(ctx, 10); err != nil || dispatched != 0 {
		t.Fatalf("missing-empty reconcile=(%d, %v), want (0, nil)", dispatched, err)
	}
	if state, err := h.store.LoadJobConcurrencyState(ctx, 1001, "missing-empty"); err != nil || state.Holder != "" || len(state.Pending) != 0 {
		t.Fatalf("missing-empty state=%+v err=%v, want empty", state, err)
	}
	if refs, _, err := h.store.ScanQueuedJobConcurrencyGroups(ctx, "", 10); err != nil || len(refs) != 0 {
		t.Fatalf("missing-empty not pruned: refs=%+v err=%v", refs, err)
	}

	// 2. Missing holder with a queued pending job repairs the holder, promotes, and dispatches.
	first := createControlConcurrencyJob(t, h, pool.ID, src.ID, prf.ID, "missing-first", "missing-promote", false)
	second := createControlConcurrencyJob(t, h, pool.ID, src.ID, prf.ID, "missing-second", "missing-promote", false)
	missingPromoteMember, err := redisstore.JobConcurrencyQueuedMember(1001, "missing-promote")
	if err != nil {
		t.Fatal(err)
	}
	h.store.mu.Lock()
	delete(h.store.entities[domain.KindJob], first.ID)
	h.store.jobConcQueued[missingPromoteMember] = struct{}{}
	h.store.mu.Unlock()

	if dispatched, err := h.svc.ReconcileWorkflowConcurrency(ctx, 10); err != nil || dispatched != 1 {
		t.Fatalf("missing-promote reconcile=(%d, %v), want (1, nil)", dispatched, err)
	}
	if state, err := h.store.LoadJobConcurrencyState(ctx, 1001, "missing-promote"); err != nil || state.Holder != second.ID || len(state.Pending) != 0 {
		t.Fatalf("missing-promote state=%+v err=%v, want holder=%s", state, err, second.ID)
	}

	// 3. Terminal holder with no pending jobs is repaired and pruned cleanly.
	termOnly := createControlConcurrencyJob(t, h, pool.ID, src.ID, prf.ID, "term-only", "terminal-empty", false)
	termOnlyMember, err := redisstore.JobConcurrencyQueuedMember(1001, "terminal-empty")
	if err != nil {
		t.Fatal(err)
	}
	h.store.mu.Lock()
	termEntry := h.store.entities[domain.KindJob][termOnly.ID]
	var termJob domain.Job
	if err := json.Unmarshal(termEntry.payload, &termJob); err != nil {
		h.store.mu.Unlock()
		t.Fatal(err)
	}
	termJob.State = domain.JobFailed
	rawTerm, err := json.Marshal(termJob)
	if err != nil {
		h.store.mu.Unlock()
		t.Fatal(err)
	}
	termEntry.payload = rawTerm
	h.store.entities[domain.KindJob][termOnly.ID] = termEntry
	h.store.jobConcQueued[termOnlyMember] = struct{}{}
	h.store.jobConcurrency["1001\x00terminal-empty"] = redisstore.JobConcurrencyState{Holder: termOnly.ID}
	h.store.mu.Unlock()

	if dispatched, err := h.svc.ReconcileWorkflowConcurrency(ctx, 10); err != nil || dispatched != 0 {
		t.Fatalf("terminal-empty reconcile=(%d, %v), want (0, nil)", dispatched, err)
	}
	if state, err := h.store.LoadJobConcurrencyState(ctx, 1001, "terminal-empty"); err != nil || state.Holder != "" {
		t.Fatalf("terminal-empty state=%+v err=%v, want empty", state, err)
	}

	// 4. Terminal holder with a queued pending job repairs the holder, promotes, and dispatches.
	t.Run("terminal-holder-promotes-pending", func(t *testing.T) {
		h2 := newTestControlHarness(t, func(cfg *Config, _ *Dependencies) {
			cfg.DefaultPageLimit = 1
			cfg.MaxPageLimit = 1
		})
		seedPolicy(t, h2, domain.DispatchLive, domain.DedupeNone)
		pool2, _, prf2, src2, _ := seedBasicInfra(t, h2)
		termFirst := createControlConcurrencyJob(t, h2, pool2.ID, src2.ID, prf2.ID, "term-first", "terminal-promote", false)
		termSecond := createControlConcurrencyJob(t, h2, pool2.ID, src2.ID, prf2.ID, "term-second", "terminal-promote", false)
		termPromoteMember, err := redisstore.JobConcurrencyQueuedMember(1001, "terminal-promote")
		if err != nil {
			t.Fatal(err)
		}
		h2.store.mu.Lock()
		tfEntry := h2.store.entities[domain.KindJob][termFirst.ID]
		var tf domain.Job
		if err := json.Unmarshal(tfEntry.payload, &tf); err != nil {
			h2.store.mu.Unlock()
			t.Fatal(err)
		}
		tf.State = domain.JobSucceeded
		rawTF, err := json.Marshal(tf)
		if err != nil {
			h2.store.mu.Unlock()
			t.Fatal(err)
		}
		tfEntry.payload = rawTF
		h2.store.entities[domain.KindJob][termFirst.ID] = tfEntry
		h2.store.jobConcQueued[termPromoteMember] = struct{}{}
		h2.store.mu.Unlock()

		if dispatched, err := h2.svc.ReconcileWorkflowConcurrency(ctx, 10); err != nil || dispatched != 1 {
			t.Fatalf("terminal-promote reconcile=(%d, %v), want (1, nil)", dispatched, err)
		}
		if state, err := h2.store.LoadJobConcurrencyState(ctx, 1001, "terminal-promote"); err != nil || state.Holder != termSecond.ID || len(state.Pending) != 0 {
			t.Fatalf("terminal-promote state=%+v err=%v, want holder=%s", state, err, termSecond.ID)
		}
	})
}

func TestScanJobDedupeDropIfQueuedTrailingStaleAndNonFatalPruneError(t *testing.T) {
	h := newTestControlHarness(t, func(cfg *Config, _ *Dependencies) {
		cfg.DefaultPageLimit = 2
		cfg.MaxPageLimit = 2
	})
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchShadow, domain.DedupeDropIfQueued)
	pool, _, prf, src, _ := seedBasicInfra(t, h)

	candidate := domain.Job{
		TenantID:       "t-dedupe",
		PoolID:         pool.ID,
		SourceID:       src.ID,
		ProfileID:      prf.ID,
		Priority:       1,
		TrustTier:      "trusted",
		HandoffMode:    domain.HandoffJITEphemeral,
		EstimatedUnits: 1,
		IdempotencyKey: "logical-drop-trailing",
	}
	existing, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-drop-1", TenantID: "t-dedupe"}, candidate)
	if err != nil {
		t.Fatal(err)
	}
	dedupeKey, err := redisstore.JobDedupeIdempotencyIndexKey("t-dedupe", "logical-drop-trailing")
	if err != nil {
		t.Fatal(err)
	}
	// Inject one stale job ID on the same page AFTER existing.ID and another on
	// the following page to verify page-local pruning and early exit.
	pageLocalStaleID := "job_7ZZZZZZZZZZZZZZZZZZZZZZZZX"
	nextPageStaleID := "job_7ZZZZZZZZZZZZZZZZZZZZZZZZZ"
	h.store.mu.Lock()
	h.store.addSetMemberLocked(h.store.jobDedupeIdx, dedupeKey, pageLocalStaleID)
	h.store.addSetMemberLocked(h.store.jobDedupeIdx, dedupeKey, nextPageStaleID)
	h.store.mu.Unlock()

	// 1. Dry-run returns the existing duplicate without pruning any stale entries.
	preview, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-drop-preview", TenantID: "t-dedupe", DryRun: true}, candidate)
	if err != nil || preview.ID != existing.ID {
		t.Fatalf("dry-run drop=(%s, %v), want %s", preview.ID, err, existing.ID)
	}
	if ids, _, err := h.store.ListJobDedupeIDs(ctx, "t-dedupe", "", "logical-drop-trailing", false, "", 10); err != nil || len(ids) != 3 {
		t.Fatalf("dry-run mutated dedupe index: ids=%v err=%v, want 3", ids, err)
	}

	// 2. Real drop-if-queued call prunes page-local stale entries on the matching
	// page and exits early without fetching or pruning subsequent pages.
	dropped, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-drop-2", TenantID: "t-dedupe"}, candidate)
	if err != nil || dropped.ID != existing.ID {
		t.Fatalf("drop=(%s, %v), want %s", dropped.ID, err, existing.ID)
	}
	if ids, _, err := h.store.ListJobDedupeIDs(ctx, "t-dedupe", "", "logical-drop-trailing", false, "", 10); err != nil || len(ids) != 2 || ids[0] != existing.ID || ids[1] != nextPageStaleID {
		t.Fatalf("expected page-local prune and early exit: ids=%v err=%v, want [%s %s]", ids, err, existing.ID, nextPageStaleID)
	}

	// 3. Prune failure on drop-if-queued is non-fatal: duplicate is still dropped.
	h.store.mu.Lock()
	h.store.addSetMemberLocked(h.store.jobDedupeIdx, dedupeKey, pageLocalStaleID)
	h.store.pruneDedupeErr = errors.New("transient prune error")
	h.store.mu.Unlock()
	t.Cleanup(func() {
		h.store.mu.Lock()
		h.store.pruneDedupeErr = nil
		h.store.mu.Unlock()
	})
	droppedAgain, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-drop-3", TenantID: "t-dedupe"}, candidate)
	if err != nil || droppedAgain.ID != existing.ID {
		t.Fatalf("drop with prune failure=(%s, %v), want (%s, nil)", droppedAgain.ID, err, existing.ID)
	}

	// 4. Prune failure on no-duplicate path is also non-fatal: a valid new job is still admitted.
	freshCandidate := candidate
	freshCandidate.IdempotencyKey = "logical-fresh-stale-only"
	freshDedupeKey, err := redisstore.JobDedupeIdempotencyIndexKey("t-dedupe", freshCandidate.IdempotencyKey)
	if err != nil {
		t.Fatal(err)
	}
	h.store.mu.Lock()
	h.store.addSetMemberLocked(h.store.jobDedupeIdx, freshDedupeKey, "job_7ZZZZZZZZZZZZZZZZZZZZZZZZY")
	h.store.mu.Unlock()
	admitted, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-fresh-1", TenantID: "t-dedupe"}, freshCandidate)
	if err != nil || admitted.ID == "" {
		t.Fatalf("valid submission with stale-dedupe prune failure=(%s, %v), want admitted job", admitted.ID, err)
	}
}
