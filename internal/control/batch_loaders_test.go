package control

import (
	"context"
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
