package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func TestPrepareWorkflowConcurrencySupersededBatchesJobLoads(t *testing.T) {
	svc, spy, clock, ids := newBatchBenchService(t)
	ctx := context.Background()
	now := clock.Now().UTC()
	poolID, _ := ids.NewEntityID(domain.KindPool)
	srcID, _ := ids.NewEntityID(domain.KindSource)
	prfID, _ := ids.NewEntityID(domain.KindExecutionProfile)
	mkJob := func(tenant string, state domain.JobState, key string) domain.Job {
		jid, err := ids.NewEntityID(domain.KindJob)
		if err != nil {
			t.Fatal(err)
		}
		j := domain.Job{
			Envelope: domain.Envelope{ID: jid, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
			TenantID: tenant, PoolID: poolID, SourceID: srcID, ProfileID: prfID,
			Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral,
			EstimatedUnits: 1, IdempotencyKey: key, State: state,
		}
		seedBatchEntity(t, spy, domain.KindJob, j)
		return j
	}
	dedupeJob := mkJob("t1", domain.JobQueued, "dedupe")
	p1 := mkJob("t1", domain.JobQueued, "p1")
	p2 := mkJob("t1", domain.JobQueued, "p2")
	holder := mkJob("t1", domain.JobRunning, "holder")
	admittedID, _ := ids.NewEntityID(domain.KindJob)
	admitted := domain.Job{
		Envelope: domain.Envelope{ID: admittedID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		TenantID: "t1", PoolID: poolID, Impact: controlConcurrencyImpact(now, "grp", true),
	}

	spy.concurrencyHook = func(_ context.Context, _ int64, _ string) (redisstore.JobConcurrencyState, error) {
		return redisstore.JobConcurrencyState{
			Holder:  holder.ID,
			Pending: []redisstore.JobConcurrencyPendingEntry{{ID: dedupeJob.ID}, {ID: p1.ID}, {ID: p2.ID}},
		}, nil
	}
	spy.resetCounts()
	got, err := svc.prepareWorkflowConcurrencySuperseded(ctx, admitted, []domain.Job{dedupeJob})
	if err != nil {
		t.Fatalf("prepareWorkflowConcurrencySuperseded: %v", err)
	}
	if spy.jobsBatchCalls != 1 || spy.loadCalls[domain.KindJob] != 0 {
		t.Fatalf("batch=%d serial=%d, want batch=1 serial=0", spy.jobsBatchCalls, spy.loadCalls[domain.KindJob])
	}
	wantIDs := []string{dedupeJob.ID, p1.ID, p2.ID, holder.ID}
	if len(got) != len(wantIDs) {
		t.Fatalf("got %d jobs, want %d", len(got), len(wantIDs))
	}
	for i, want := range wantIDs {
		if got[i].ID != want {
			t.Fatalf("got[%d]=%s, want %s", i, got[i].ID, want)
		}
	}

	// Empty pending + no holder should not call LoadJobsBatch.
	spy.concurrencyHook = func(_ context.Context, _ int64, _ string) (redisstore.JobConcurrencyState, error) {
		return redisstore.JobConcurrencyState{}, nil
	}
	spy.resetCounts()
	if _, err := svc.prepareWorkflowConcurrencySuperseded(ctx, admitted, nil); err != nil {
		t.Fatalf("empty occupancy: %v", err)
	}
	if spy.jobsBatchCalls != 0 {
		t.Fatalf("empty occupancy called LoadJobsBatch %d times, want 0", spy.jobsBatchCalls)
	}

	// Missing occupant, wrong tenant/terminal, self-pointing, and !CancelInProgress collision.
	missingID, _ := ids.NewEntityID(domain.KindJob)
	wrongTenant := mkJob("other", domain.JobQueued, "wrong-tenant")
	termJob := mkJob("t1", domain.JobSucceeded, "term")
	for _, tc := range []struct {
		name   string
		cancel bool
		state  redisstore.JobConcurrencyState
		dedupe []domain.Job
	}{
		{"missing", true, redisstore.JobConcurrencyState{Pending: []redisstore.JobConcurrencyPendingEntry{{ID: missingID}}}, nil},
		{"wrong-tenant", true, redisstore.JobConcurrencyState{Pending: []redisstore.JobConcurrencyPendingEntry{{ID: wrongTenant.ID}}}, nil},
		{"terminal", true, redisstore.JobConcurrencyState{Pending: []redisstore.JobConcurrencyPendingEntry{{ID: termJob.ID}}}, nil},
		{"self", true, redisstore.JobConcurrencyState{Pending: []redisstore.JobConcurrencyPendingEntry{{ID: admitted.ID}}}, nil},
		{"holder-collision", false, redisstore.JobConcurrencyState{Holder: holder.ID}, []domain.Job{holder}},
	} {
		admitted.Impact.SourceEvent.Concurrency.CancelInProgress = tc.cancel
		spy.concurrencyHook = func(_ context.Context, _ int64, _ string) (redisstore.JobConcurrencyState, error) {
			return tc.state, nil
		}
		if _, err := svc.prepareWorkflowConcurrencySuperseded(ctx, admitted, tc.dedupe); !errors.Is(err, redisstore.ErrConcurrencyConflict) {
			t.Fatalf("%s: err=%v, want ErrConcurrencyConflict", tc.name, err)
		}
	}

	// Unexpected batch length returns an error.
	admitted.Impact.SourceEvent.Concurrency.CancelInProgress = true
	spy.concurrencyHook = func(_ context.Context, _ int64, _ string) (redisstore.JobConcurrencyState, error) {
		return redisstore.JobConcurrencyState{Holder: holder.ID}, nil
	}
	spy.jobsBatchHook = func(_ context.Context, _ []string) ([]redisstore.LoadedEntity, error) {
		return []redisstore.LoadedEntity{}, nil
	}
	if _, err := svc.prepareWorkflowConcurrencySuperseded(ctx, admitted, nil); err == nil {
		t.Fatal("expected error for mismatched LoadJobsBatch length")
	}
}

func TestOfferDispatchCandidatesBatchesSystemLoads(t *testing.T) {
	svc, spy, clock, ids := newBatchBenchService(t)
	ctx := context.Background()
	now := clock.Now().UTC()
	poolID, _ := ids.NewEntityID(domain.KindPool)
	jobID, _ := ids.NewEntityID(domain.KindJob)
	mkSys := func() string {
		sid, err := ids.NewEntityID(domain.KindSystem)
		if err != nil {
			t.Fatal(err)
		}
		seedBatchEntity(t, spy, domain.KindSystem, domain.System{
			Envelope: domain.Envelope{ID: sid, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
			PoolID:   poolID, Tier: 1, Status: domain.SystemOnline,
			Resources: domain.Resources{CPUMillis: 4000, MemoryBytes: 4 << 30}, MaxConcurrency: 4,
			SupportedIsolation: []string{"container"}, HandoffModes: []domain.HandoffMode{domain.HandoffJITEphemeral},
		})
		return sid
	}
	s1, s2, s3 := mkSys(), mkSys(), mkSys()
	job := domain.Job{
		Envelope: domain.Envelope{ID: jobID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		PoolID:   poolID, HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1,
	}
	mkPlan := func(sysIDs ...string) dispatchPlan {
		cands := make([]domain.TraceCandidate, len(sysIDs))
		for i, sid := range sysIDs {
			cands[i] = domain.TraceCandidate{SystemID: sid, ScoreMicro: int64(1_000_000 - i)}
		}
		return dispatchPlan{
			trace: domain.DecisionTrace{
				Envelope:   domain.Envelope{ID: dispatchTraceID(jobID), SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
				JobID:      jobID,
				Candidates: cands,
			},
			attempt: domain.Attempt{
				Envelope:         domain.Envelope{ID: dispatchAttemptID(jobID), SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
				JobID:            jobID,
				IsolationClass:   "container",
				LeaseExpiresAtMs: now.Add(30 * time.Second).UnixMilli(),
			},
			resources: domain.Resources{CPUMillis: 1000, MemoryBytes: 1 << 30},
			acceptTTL: 30 * time.Second,
		}
	}

	// Failover across 3 candidates: 1 LoadSystemsBatch, 0 serial Load(KindSystem), exact order.
	spy.recordOrders = true
	spy.failOfferBefore = s3
	spy.failOfferErr = redisstore.ErrSystemAtCapacity
	spy.resetCounts()
	offer, err := svc.offerDispatchCandidates(ctx, job, mkPlan(s1, s2, s3))
	if err != nil || offer.SystemID != s3 {
		t.Fatalf("offer=%+v err=%v, want %s", offer, err, s3)
	}
	if spy.sysBatchCalls != 1 || spy.loadCalls[domain.KindSystem] != 0 {
		t.Fatalf("batch=%d serial=%d, want batch=1 serial=0", spy.sysBatchCalls, spy.loadCalls[domain.KindSystem])
	}
	wantOrder := []string{s1, s2, s3}
	if len(spy.syncOrder) != 3 || len(spy.offerOrder) != 3 {
		t.Fatalf("syncOrder=%v offerOrder=%v, want %v", spy.syncOrder, spy.offerOrder, wantOrder)
	}
	for i, w := range wantOrder {
		if spy.syncOrder[i] != w || spy.offerOrder[i] != w {
			t.Fatalf("order[%d] sync=%s offer=%s, want %s", i, spy.syncOrder[i], spy.offerOrder[i], w)
		}
	}

	// Missing candidate on failover returns ErrNotFound.
	missingSys, _ := ids.NewEntityID(domain.KindSystem)
	spy.failOfferBefore = missingSys
	if _, err := svc.offerDispatchCandidates(ctx, job, mkPlan(s1, missingSys)); !errors.Is(err, redisstore.ErrNotFound) {
		t.Fatalf("missing failover candidate err=%v, want ErrNotFound", err)
	}

	// Single candidate uses direct Load fast path.
	spy.failOfferBefore = ""
	spy.resetCounts()
	if _, err := svc.offerDispatchCandidates(ctx, job, mkPlan(s1)); err != nil {
		t.Fatalf("single candidate: %v", err)
	}
	if spy.sysBatchCalls != 0 || spy.loadCalls[domain.KindSystem] != 1 {
		t.Fatalf("single candidate batch=%d serial=%d, want batch=0 serial=1", spy.sysBatchCalls, spy.loadCalls[domain.KindSystem])
	}
}

func TestValidateRuleOrderIDsBatchesRuleLoads(t *testing.T) {
	svc, spy, clock, ids := newBatchBenchService(t)
	ctx := context.Background()
	now := clock.Now().UTC()
	poolID, _ := ids.NewEntityID(domain.KindPool)
	ruleIDs := make([]string, 8)
	for i := range ruleIDs {
		rid, err := ids.NewEntityID(domain.KindRule)
		if err != nil {
			t.Fatal(err)
		}
		ruleIDs[i] = rid
		seedBatchEntity(t, spy, domain.KindRule, domain.Rule{
			Envelope:         domain.Envelope{ID: rid, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
			PoolID:           poolID,
			AllowedIsolation: []string{"container"},
		})
	}

	spy.resetCounts()
	if err := svc.validateRuleOrderIDs(ctx, ruleIDs); err != nil {
		t.Fatalf("validateRuleOrderIDs: %v", err)
	}
	if spy.rulesBatchCalls != 1 || spy.loadCalls[domain.KindRule] != 0 {
		t.Fatalf("batch=%d serial=%d, want batch=1 serial=0", spy.rulesBatchCalls, spy.loadCalls[domain.KindRule])
	}

	// Empty slice makes 0 store calls.
	spy.resetCounts()
	if err := svc.validateRuleOrderIDs(ctx, []string{}); err != nil {
		t.Fatalf("empty validateRuleOrderIDs: %v", err)
	}
	if spy.rulesBatchCalls != 0 || spy.loadCalls[domain.KindRule] != 0 {
		t.Fatalf("empty batch=%d serial=%d, want 0/0", spy.rulesBatchCalls, spy.loadCalls[domain.KindRule])
	}

	// Duplicate short-circuits before LoadRulesBatch.
	spy.resetCounts()
	if err := svc.validateRuleOrderIDs(ctx, []string{ruleIDs[0], ruleIDs[0]}); err == nil {
		t.Fatal("expected duplicate error")
	}
	if spy.rulesBatchCalls != 0 {
		t.Fatalf("duplicate called LoadRulesBatch %d times, want 0", spy.rulesBatchCalls)
	}

	// Unknown rule reports first missing ID with exact error message.
	missing1, _ := ids.NewEntityID(domain.KindRule)
	missing2, _ := ids.NewEntityID(domain.KindRule)
	err := svc.validateRuleOrderIDs(ctx, []string{ruleIDs[0], missing1, missing2})
	if ce, ok := AsControlError(err); !ok || ce.Code != ErrCodeUnprocessable || ce.Detail != fmt.Sprintf("unknown rule_id %q", missing1) {
		t.Fatalf("unknown rule err=%v, want unknown rule_id %q", err, missing1)
	}
}

func TestScanJobDedupeBatchesJobLoads(t *testing.T) {
	svc, spy, clock, ids := newBatchBenchService(t)
	svc.cfg.DefaultPageLimit = 2
	svc.cfg.MaxPageLimit = 2
	ctx := context.Background()
	now := clock.Now().UTC()
	poolID, _ := ids.NewEntityID(domain.KindPool)
	srcID, _ := ids.NewEntityID(domain.KindSource)
	prfID, _ := ids.NewEntityID(domain.KindExecutionProfile)
	const tenantID = "t-batch-dedupe"
	const logicalKey = "logical-batch-supersede"
	dedupeKey, err := redisstore.JobDedupeIdempotencyIndexKey(tenantID, logicalKey)
	if err != nil {
		t.Fatal(err)
	}

	seedDedupeJob := func(id string, state domain.JobState) domain.Job {
		j := domain.Job{
			Envelope:       domain.Envelope{ID: id, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
			TenantID:       tenantID,
			PoolID:         poolID,
			SourceID:       srcID,
			ProfileID:      prfID,
			Priority:       1,
			TrustTier:      "trusted",
			HandoffMode:    domain.HandoffJITEphemeral,
			EstimatedUnits: 1,
			IdempotencyKey: logicalKey,
			State:          state,
		}
		seedBatchEntity(t, spy, domain.KindJob, j)
		spy.mu.Lock()
		spy.addSetMemberLocked(spy.jobDedupeIdx, dedupeKey, id)
		spy.mu.Unlock()
		return j
	}

	j1 := seedDedupeJob("job_01000000000000000000000001", domain.JobQueued)
	termJob := seedDedupeJob("job_01000000000000000000000002", domain.JobSucceeded)
	j2 := seedDedupeJob("job_01000000000000000000000003", domain.JobQueued)
	missingID := "job_01000000000000000000000004"
	spy.mu.Lock()
	spy.addSetMemberLocked(spy.jobDedupeIdx, dedupeKey, missingID)
	spy.mu.Unlock()
	j3 := seedDedupeJob("job_01000000000000000000000005", domain.JobQueued)
	admitted := domain.Job{
		Envelope:       domain.Envelope{ID: "job_01000000000000000000000006", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		TenantID:       tenantID,
		PoolID:         poolID,
		SourceID:       srcID,
		ProfileID:      prfID,
		Priority:       1,
		TrustTier:      "trusted",
		HandoffMode:    domain.HandoffJITEphemeral,
		EstimatedUnits: 1,
		IdempotencyKey: logicalKey,
		State:          domain.JobQueued,
	}
	spy.mu.Lock()
	spy.addSetMemberLocked(spy.jobDedupeIdx, dedupeKey, admitted.ID)
	spy.mu.Unlock()

	// Dry-run scans all 3 pages via LoadJobsBatch with 0 serial Load calls and no pruning.
	spy.resetCounts()
	_, drop, superseded, err := svc.scanJobDedupe(ctx, admitted, domain.DedupeSupersedeQueue, nil, false)
	if err != nil || drop {
		t.Fatalf("dry-run supersede drop=%v err=%v", drop, err)
	}
	if spy.dedupeListCalls != 3 || spy.jobsBatchCalls != 3 || spy.loadCalls[domain.KindJob] != 0 || spy.pruneDedupeCalls != 0 {
		t.Fatalf("dry-run list=%d batch=%d serial=%d prune=%d, want 3/3/0/0", spy.dedupeListCalls, spy.jobsBatchCalls, spy.loadCalls[domain.KindJob], spy.pruneDedupeCalls)
	}
	wantIDs := []string{j1.ID, j2.ID, j3.ID}
	if len(superseded) != len(wantIDs) {
		t.Fatalf("superseded=%d, want %d", len(superseded), len(wantIDs))
	}
	for i, want := range wantIDs {
		if superseded[i].ID != want {
			t.Fatalf("superseded[%d]=%s, want %s", i, superseded[i].ID, want)
		}
	}

	// Non-dry-run scans all 3 pages via LoadJobsBatch, preserves order, and prunes stale entries.
	spy.resetCounts()
	_, drop, superseded, err = svc.scanJobDedupe(ctx, admitted, domain.DedupeSupersedeQueue, nil, true)
	if err != nil || drop || len(superseded) != 3 {
		t.Fatalf("non-dry-run supersede len=%d drop=%v err=%v", len(superseded), drop, err)
	}
	if spy.dedupeListCalls != 3 || spy.jobsBatchCalls != 3 || spy.loadCalls[domain.KindJob] != 0 || spy.pruneDedupeCalls != 1 {
		t.Fatalf("non-dry-run list=%d batch=%d serial=%d prune=%d, want 3/3/0/1", spy.dedupeListCalls, spy.jobsBatchCalls, spy.loadCalls[domain.KindJob], spy.pruneDedupeCalls)
	}
	remaining, _, err := spy.ListJobDedupeIDs(ctx, tenantID, "", logicalKey, false, "", 10)
	if err != nil {
		t.Fatal(err)
	}
	wantRemaining := []string{j1.ID, j2.ID, j3.ID, admitted.ID}
	if len(remaining) != len(wantRemaining) {
		t.Fatalf("remaining=%v, want %v (stale %s and %s should be pruned)", remaining, wantRemaining, termJob.ID, missingID)
	}

	// Self-only index skips LoadJobsBatch completely.
	selfOnlyKey := "logical-self-only"
	selfIdxKey, err := redisstore.JobDedupeIdempotencyIndexKey(tenantID, selfOnlyKey)
	if err != nil {
		t.Fatal(err)
	}
	spy.mu.Lock()
	spy.addSetMemberLocked(spy.jobDedupeIdx, selfIdxKey, admitted.ID)
	spy.mu.Unlock()
	selfJob := admitted
	selfJob.IdempotencyKey = selfOnlyKey
	spy.resetCounts()
	if _, drop, superseded, err := svc.scanJobDedupe(ctx, selfJob, domain.DedupeSupersedeQueue, nil, true); err != nil || drop || len(superseded) != 0 {
		t.Fatalf("self-only scan=(%v, %d, %v)", drop, len(superseded), err)
	}
	if spy.jobsBatchCalls != 0 || spy.loadCalls[domain.KindJob] != 0 {
		t.Fatalf("self-only batch=%d serial=%d, want 0/0", spy.jobsBatchCalls, spy.loadCalls[domain.KindJob])
	}

	// Invalid candidate ID fails validation before calling LoadJobsBatch.
	invalidKey := "logical-invalid-id"
	invalidIdxKey, err := redisstore.JobDedupeIdempotencyIndexKey(tenantID, invalidKey)
	if err != nil {
		t.Fatal(err)
	}
	spy.mu.Lock()
	spy.addSetMemberLocked(spy.jobDedupeIdx, invalidIdxKey, "not-a-valid-job-id")
	spy.mu.Unlock()
	invalidJob := admitted
	invalidJob.IdempotencyKey = invalidKey
	spy.resetCounts()
	if _, _, _, err := svc.scanJobDedupe(ctx, invalidJob, domain.DedupeDropIfQueued, nil, true); controlErrorCode(err) != ErrCodeBadRequest {
		t.Fatalf("invalid id err=%v, want %s", err, ErrCodeBadRequest)
	}
	if spy.jobsBatchCalls != 0 {
		t.Fatalf("invalid id called LoadJobsBatch %d times, want 0", spy.jobsBatchCalls)
	}

	// Unexpected LoadJobsBatch response length returns an error.
	spy.jobsBatchHook = func(_ context.Context, _ []string) ([]redisstore.LoadedEntity, error) {
		return []redisstore.LoadedEntity{}, nil
	}
	if _, _, _, err := svc.scanJobDedupe(ctx, admitted, domain.DedupeSupersedeQueue, nil, false); err == nil {
		t.Fatal("expected error for mismatched LoadJobsBatch length")
	}
}

func TestScanJobDedupeDropIfQueuedEarlyExitAndPageLocalPrune(t *testing.T) {
	svc, spy, clock, ids := newBatchBenchService(t)
	svc.cfg.DefaultPageLimit = 3
	svc.cfg.MaxPageLimit = 3
	ctx := context.Background()
	now := clock.Now().UTC()
	poolID, _ := ids.NewEntityID(domain.KindPool)
	srcID, _ := ids.NewEntityID(domain.KindSource)
	prfID, _ := ids.NewEntityID(domain.KindExecutionProfile)
	const tenantID = "t-drop-early"

	seedQueued := func(key, id string) domain.Job {
		j := domain.Job{
			Envelope:       domain.Envelope{ID: id, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
			TenantID:       tenantID,
			PoolID:         poolID,
			SourceID:       srcID,
			ProfileID:      prfID,
			Priority:       1,
			TrustTier:      "trusted",
			HandoffMode:    domain.HandoffJITEphemeral,
			EstimatedUnits: 1,
			IdempotencyKey: key,
			State:          domain.JobQueued,
		}
		seedBatchEntity(t, spy, domain.KindJob, j)
		return j
	}

	// Page 1: [stale1, match1, stale2]; Page 2: [stale3, match2]; Page 3: [stale4]
	const key1 = "logical-drop-p1"
	idx1, err := redisstore.JobDedupeIdempotencyIndexKey(tenantID, key1)
	if err != nil {
		t.Fatal(err)
	}
	stale1 := "job_01000000000000000000000010"
	match1 := seedQueued(key1, "job_01000000000000000000000011")
	stale2 := "job_01000000000000000000000012"
	stale3 := "job_01000000000000000000000013"
	match2 := seedQueued(key1, "job_01000000000000000000000014")
	stale4 := "job_01000000000000000000000015"
	spy.mu.Lock()
	for _, id := range []string{stale1, match1.ID, stale2, stale3, match2.ID, stale4} {
		spy.addSetMemberLocked(spy.jobDedupeIdx, idx1, id)
	}
	spy.mu.Unlock()
	admitted1 := domain.Job{
		Envelope:       domain.Envelope{ID: "job_01000000000000000000000099", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		TenantID:       tenantID,
		PoolID:         poolID,
		SourceID:       srcID,
		ProfileID:      prfID,
		IdempotencyKey: key1,
		State:          domain.JobQueued,
	}

	// Dry-run returns immediately on match1 without pruning.
	spy.resetCounts()
	got, drop, _, err := svc.scanJobDedupe(ctx, admitted1, domain.DedupeDropIfQueued, nil, false)
	if err != nil || !drop || got.ID != match1.ID {
		t.Fatalf("dry-run got=(%s, %v, %v), want %s", got.ID, drop, err, match1.ID)
	}
	if spy.dedupeListCalls != 1 || spy.jobsBatchCalls != 1 || spy.loadCalls[domain.KindJob] != 0 || spy.pruneDedupeCalls != 0 {
		t.Fatalf("dry-run list=%d batch=%d serial=%d prune=%d, want 1/1/0/0", spy.dedupeListCalls, spy.jobsBatchCalls, spy.loadCalls[domain.KindJob], spy.pruneDedupeCalls)
	}

	// Non-dry-run stops after page 1, prunes stale1+stale2, and does not request pages 2-3.
	spy.resetCounts()
	got, drop, _, err = svc.scanJobDedupe(ctx, admitted1, domain.DedupeDropIfQueued, nil, true)
	if err != nil || !drop || got.ID != match1.ID {
		t.Fatalf("non-dry-run got=(%s, %v, %v), want %s", got.ID, drop, err, match1.ID)
	}
	if spy.dedupeListCalls != 1 || spy.jobsBatchCalls != 1 || spy.loadCalls[domain.KindJob] != 0 || spy.pruneDedupeCalls != 1 {
		t.Fatalf("non-dry-run list=%d batch=%d serial=%d prune=%d, want 1/1/0/1", spy.dedupeListCalls, spy.jobsBatchCalls, spy.loadCalls[domain.KindJob], spy.pruneDedupeCalls)
	}
	remaining1, _, err := spy.ListJobDedupeIDs(ctx, tenantID, "", key1, false, "", 10)
	if err != nil {
		t.Fatal(err)
	}
	want1 := []string{match1.ID, stale3, match2.ID, stale4}
	if len(remaining1) != len(want1) {
		t.Fatalf("remaining1=%v, want %v", remaining1, want1)
	}
	for i, w := range want1 {
		if remaining1[i] != w {
			t.Fatalf("remaining1[%d]=%s, want %s", i, remaining1[i], w)
		}
	}

	// Match on page 2 prunes stale entries from pages 1 and 2, and does not request page 3.
	const key2 = "logical-drop-p2"
	idx2, err := redisstore.JobDedupeIdempotencyIndexKey(tenantID, key2)
	if err != nil {
		t.Fatal(err)
	}
	matchP2 := seedQueued(key2, "job_01000000000000000000000024")
	staleP3 := "job_01000000000000000000000026"
	spy.mu.Lock()
	for _, id := range []string{
		"job_01000000000000000000000020",
		"job_01000000000000000000000021",
		"job_01000000000000000000000022",
		"job_01000000000000000000000023",
		matchP2.ID,
		"job_01000000000000000000000025",
		staleP3,
	} {
		spy.addSetMemberLocked(spy.jobDedupeIdx, idx2, id)
	}
	spy.mu.Unlock()
	admitted2 := admitted1
	admitted2.IdempotencyKey = key2
	spy.resetCounts()
	got, drop, _, err = svc.scanJobDedupe(ctx, admitted2, domain.DedupeDropIfQueued, nil, true)
	if err != nil || !drop || got.ID != matchP2.ID {
		t.Fatalf("page-2 drop got=(%s, %v, %v), want %s", got.ID, drop, err, matchP2.ID)
	}
	if spy.dedupeListCalls != 2 || spy.jobsBatchCalls != 2 || spy.loadCalls[domain.KindJob] != 0 || spy.pruneDedupeCalls != 1 {
		t.Fatalf("page-2 drop list=%d batch=%d serial=%d prune=%d, want 2/2/0/1", spy.dedupeListCalls, spy.jobsBatchCalls, spy.loadCalls[domain.KindJob], spy.pruneDedupeCalls)
	}
	remaining2, _, err := spy.ListJobDedupeIDs(ctx, tenantID, "", key2, false, "", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(remaining2) != 2 || remaining2[0] != matchP2.ID || remaining2[1] != staleP3 {
		t.Fatalf("remaining2=%v, want [%s %s]", remaining2, matchP2.ID, staleP3)
	}
}

func TestCompleteCreateJobAdmissionDedupeRetryReuse(t *testing.T) {
	setup := func(t *testing.T) (*Service, *batchLoadSpyStore, domain.Job, domain.Job) {
		t.Helper()
		svc, spy, clock, ids := newBatchBenchService(t)
		now := clock.Now().UTC()
		poolID, _ := ids.NewEntityID(domain.KindPool)
		srcID, _ := ids.NewEntityID(domain.KindSource)
		prfID, _ := ids.NewEntityID(domain.KindExecutionProfile)
		polID, _ := ids.NewEntityID(domain.KindPlatformPolicy)
		seedBatchEntity(t, spy, domain.KindPlatformPolicy, domain.PlatformPolicy{
			Envelope:     domain.Envelope{ID: polID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
			DispatchMode: domain.DispatchShadow,
			DedupePolicy: domain.DedupeSupersedeQueue,
		})
		seedBatchEntity(t, spy, domain.KindPool, domain.Pool{
			Envelope: domain.Envelope{ID: poolID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
			Name:     "pool-retry",
			Tiers:    []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
		})
		adtID, _ := ids.NewEntityID(domain.KindAdapterType)
		seedBatchEntity(t, spy, domain.KindAdapterType, domain.AdapterType{
			Envelope:     domain.Envelope{ID: adtID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
			Name:         domain.AdapterNodeDaemon,
			ConfigSchema: map[string]any{},
		})
		if _, _, err := svc.CreateSystem(context.Background(), MutateOptions{IdempotencyKey: "seed-sys-retry"}, domain.System{
			AdapterTypeID:      adtID,
			PoolID:             poolID,
			Tier:               1,
			Status:             domain.SystemOnline,
			Resources:          domain.Resources{CPUMillis: 4000, MemoryBytes: 4 << 30},
			MaxConcurrency:     4,
			SupportedIsolation: []string{"moby-rootless"},
			HandoffModes:       []domain.HandoffMode{domain.HandoffJITEphemeral},
			Capabilities:       []string{"linux"},
			Labels:             []string{"amd64"},
			TrustPolicy:        "trusted",
		}); err != nil {
			t.Fatalf("seed system: %v", err)
		}
		seedBatchEntity(t, spy, domain.KindSource, domain.Source{
			Envelope: domain.Envelope{ID: srcID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		})
		seedBatchEntity(t, spy, domain.KindExecutionProfile, domain.ExecutionProfile{
			Envelope:                domain.Envelope{ID: prfID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
			PreferredIsolationOrder: []string{"moby-rootless"},
			SpecsByIsolation:        map[string]map[string]any{"moby-rootless": {}},
			DefaultResources:        domain.Resources{CPUMillis: 500, MemoryBytes: 512},
		})
		candidate := domain.Job{
			TenantID:       "t-retry",
			PoolID:         poolID,
			SourceID:       srcID,
			ProfileID:      prfID,
			Priority:       1,
			TrustTier:      "trusted",
			HandoffMode:    domain.HandoffJITEphemeral,
			EstimatedUnits: 1,
			IdempotencyKey: "logical-retry-reuse",
			Impact:         controlConcurrencyImpact(now, "grp-retry", true),
		}
		existing, _, err := svc.CreateJob(context.Background(), MutateOptions{IdempotencyKey: "http-seed-existing", TenantID: "t-retry"}, candidate)
		if err != nil {
			t.Fatalf("seed existing CreateJob: %v", err)
		}
		return svc, spy, existing, candidate
	}

	t.Run("reuses dedupe scan across prepareWorkflowConcurrencySuperseded retry", func(t *testing.T) {
		svc, spy, existing, candidate := setup(t)
		missingOccupant := "job_01000000000000000000000098"
		concCalls := 0
		spy.concurrencyHook = func(ctx context.Context, repositoryID int64, group string) (redisstore.JobConcurrencyState, error) {
			concCalls++
			if concCalls == 1 {
				return redisstore.JobConcurrencyState{
					Pending: []redisstore.JobConcurrencyPendingEntry{{ID: missingOccupant}},
				}, nil
			}
			return spy.memStore.LoadJobConcurrencyState(ctx, repositoryID, group)
		}
		spy.resetCounts()
		created, _, err := svc.CreateJob(context.Background(), MutateOptions{IdempotencyKey: "http-prepare-retry", TenantID: "t-retry"}, candidate)
		if err != nil || created.ID == "" {
			t.Fatalf("CreateJob=(%s, %v), want created job", created.ID, err)
		}
		if concCalls < 2 {
			t.Fatalf("concurrency calls=%d, want >= 2", concCalls)
		}
		if spy.dedupeListCalls != 1 || spy.loadCalls[domain.KindJob] != 0 {
			t.Fatalf("dedupeList=%d serialJobLoads=%d, want 1/0", spy.dedupeListCalls, spy.loadCalls[domain.KindJob])
		}
		// Existing job was superseded by the reused dedupe result.
		reloaded, _, err := svc.GetJob(context.Background(), existing.ID)
		if err != nil || reloaded.State != domain.JobCancelled {
			t.Fatalf("existing job state=%q err=%v, want cancelled", reloaded.State, err)
		}
	})

	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "refreshes dedupe on persist ErrRevisionMismatch", err: redisstore.ErrRevisionMismatch},
		{name: "refreshes dedupe on persist ErrConcurrencyConflict", err: redisstore.ErrConcurrencyConflict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc, spy, _, candidate := setup(t)
			persistCalls := 0
			spy.createAdmissionHook = func(ctx context.Context, payload json.RawMessage, tenantID, admissionClass string, maxQueued, maxActive int64, superseded []redisstore.JobSupersedeMutation) error {
				persistCalls++
				if persistCalls == 1 {
					return tc.err
				}
				return spy.memStore.CreateJobAdmission(ctx, payload, tenantID, admissionClass, maxQueued, maxActive, superseded)
			}
			spy.resetCounts()
			created, _, err := svc.CreateJob(context.Background(), MutateOptions{IdempotencyKey: "http-persist-retry-" + tc.name, TenantID: "t-retry"}, candidate)
			if err != nil || created.ID == "" {
				t.Fatalf("CreateJob=(%s, %v), want created job", created.ID, err)
			}
			if persistCalls != 2 {
				t.Fatalf("persist calls=%d, want 2", persistCalls)
			}
			if spy.dedupeListCalls != 2 || spy.loadCalls[domain.KindJob] != 0 {
				t.Fatalf("dedupeList=%d serialJobLoads=%d, want 2/0", spy.dedupeListCalls, spy.loadCalls[domain.KindJob])
			}
		})
	}
}
