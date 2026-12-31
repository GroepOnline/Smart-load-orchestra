package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func seedBacklogRule(t *testing.T, h *testControlHarness, poolID, prfID string, preemption bool) domain.Rule {
	t.Helper()
	ctx := context.Background()
	rule, _, err := h.svc.CreateRule(ctx, MutateOptions{IdempotencyKey: "rule-" + poolID}, domain.Rule{
		When:             map[string]any{},
		Then:             map[string]any{},
		PoolID:           poolID,
		ApplyProfile:     prfID,
		AllowedIsolation: []string{"moby-rootless"},
		Weights:          map[string]float64{},
		PsiThresholds:    map[string]float64{},
		Preemption:       preemption,
	})
	if err != nil {
		t.Fatalf("CreateRule: %v", err)
	}
	return rule
}

func revMatchPtr(rev int64) *string {
	v := fmt.Sprintf("\"rev-%d\"", rev)
	return &v
}

func setTestSystemLoad(h *testControlHarness, poolID, sysID string, slots int64) {
	h.store.mu.Lock()
	defer h.store.mu.Unlock()
	if h.store.poolTelemetry == nil {
		h.store.poolTelemetry = map[string]redisstore.PoolSystemTelemetry{}
	}
	h.store.poolReserved[poolID+":"+sysID] = slots
	h.store.poolTelemetry[poolID+":"+sysID] = redisstore.PoolSystemTelemetry{InFlight: slots}
}

func makeTestJob(poolID, srcID, prfID, tenantID string, priority int64, idem string) domain.Job {
	return domain.Job{
		TenantID:       tenantID,
		PoolID:         poolID,
		SourceID:       srcID,
		ProfileID:      prfID,
		Priority:       priority,
		TrustTier:      "trusted",
		HandoffMode:    domain.HandoffJITEphemeral,
		EstimatedUnits: 1,
		IdempotencyKey: idem,
	}
}

func TestSaturatedAdmissionDefersToBacklogWhilePermanentMismatchFails422(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	pool, sys, prf, src, _ := seedBasicInfra(t, h)
	seedBacklogRule(t, h, pool.ID, prf.ID, false)

	// Occupy all slots on sys via telemetry + reserved slots.
	setTestSystemLoad(h, pool.ID, sys.ID, sys.MaxConcurrency)

	deferred, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "sat-1", TenantID: "t-sat"}, makeTestJob(pool.ID, src.ID, prf.ID, "t-sat", 50, "logical-sat-1"))
	if err != nil {
		t.Fatalf("saturated CreateJob should defer to backlog, got err: %v", err)
	}
	if deferred.State != domain.JobQueued {
		t.Fatalf("deferred state=%q, want queued", deferred.State)
	}
	cands, err := h.store.ListPoolBacklogCandidates(ctx, pool.ID, 10, 10)
	if err != nil || len(cands) != 1 || cands[0].JobID != deferred.ID {
		t.Fatalf("expected %s in backlog, got %+v err=%v", deferred.ID, cands, err)
	}

	// Permanent selector mismatch (unsupported isolation) must still fail with 422.
	badPrf, _, err := h.svc.CreateExecutionProfile(ctx, MutateOptions{IdempotencyKey: "bad-prf"}, domain.ExecutionProfile{
		PreferredIsolationOrder: []string{"microvm"},
		SpecsByIsolation:        map[string]map[string]any{"microvm": {}},
		DefaultResources:        domain.Resources{CPUMillis: 500, MemoryBytes: 512},
		TimeoutSec:              60, CachePolicy: "none", AllowedSecretRefs: []string{},
	})
	if err != nil {
		t.Fatalf("CreateExecutionProfile: %v", err)
	}
	_, _, err = h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "perm-1", TenantID: "t-sat"}, makeTestJob(pool.ID, src.ID, badPrf.ID, "t-sat", 50, "logical-perm-1"))
	ce, ok := AsControlError(err)
	if !ok || ce.Code != ErrCodeUnprocessable {
		t.Fatalf("permanent mismatch err=%v, want ErrCodeUnprocessable", err)
	}

	// Free capacity and drain backlog; job should dispatch and record TraceScheduling.
	setTestSystemLoad(h, pool.ID, sys.ID, 0)

	rep, err := h.svc.DrainBacklog(ctx)
	if err != nil {
		t.Fatalf("DrainBacklog: %v", err)
	}
	if rep.Dispatched != 1 {
		t.Fatalf("DrainBacklog Dispatched=%d, want 1", rep.Dispatched)
	}
	trace, _, err := getEntity[domain.DecisionTrace](ctx, h.svc, domain.KindDecisionTrace, dispatchTraceID(deferred.ID))
	if err != nil {
		t.Fatalf("load dispatch trace: %v", err)
	}
	if trace.Scheduling == nil || !trace.Scheduling.BacklogEnqueued || trace.Scheduling.EffectivePriority < 50 {
		t.Fatalf("DecisionTrace.Scheduling = %+v, want BacklogEnqueued=true EffectivePriority>=50", trace.Scheduling)
	}
}

func TestBacklogFairShareAndAgingPreventNoisyTenantStarvation(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	pool, sys, prf, src, _ := seedBasicInfra(t, h)
	seedBacklogRule(t, h, pool.ID, prf.ID, false)

	// Set system max_concurrency = 2 and occupy both slots with noisy tenant-a.
	sys.MaxConcurrency = 2
	updatedSys, _, err := h.svc.PutSystem(ctx, sys.ID, MutateOptions{Precondition: Precondition{IfMatch: revMatchPtr(sys.Revision)}}, sys)
	if err != nil {
		t.Fatalf("PutSystem: %v", err)
	}
	jActive1, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "a-act-1", TenantID: "tenant-a"}, makeTestJob(pool.ID, src.ID, prf.ID, "tenant-a", 10, "a-act-1"))
	if err != nil {
		t.Fatalf("CreateJob a-act-1: %v", err)
	}
	jActive2, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "a-act-2", TenantID: "tenant-a"}, makeTestJob(pool.ID, src.ID, prf.ID, "tenant-a", 10, "a-act-2"))
	if err != nil {
		t.Fatalf("CreateJob a-act-2: %v", err)
	}
	_ = jActive1
	_ = jActive2

	// Both slots are now reserved. Queue 2 more jobs for noisy tenant-a and 1 for quiet tenant-b at same priority.
	jNoisy, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "a-q-1", TenantID: "tenant-a"}, makeTestJob(pool.ID, src.ID, prf.ID, "tenant-a", 20, "a-q-1"))
	if err != nil {
		t.Fatalf("CreateJob a-q-1: %v", err)
	}
	jQuiet, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "b-q-1", TenantID: "tenant-b"}, makeTestJob(pool.ID, src.ID, prf.ID, "tenant-b", 20, "b-q-1"))
	if err != nil {
		t.Fatalf("CreateJob b-q-1: %v", err)
	}

	// Open exactly 1 slot on updatedSys.
	setTestSystemLoad(h, pool.ID, updatedSys.ID, 1)

	rep, err := h.svc.DrainPoolBacklog(ctx, pool.ID)
	if err != nil {
		t.Fatalf("DrainPoolBacklog: %v", err)
	}
	if rep.Dispatched != 1 {
		t.Fatalf("Dispatched=%d, want 1", rep.Dispatched)
	}
	// Quiet tenant-b (0 active) must be dispatched ahead of noisy tenant-a (2 active).
	if _, _, err := getEntity[domain.Attempt](ctx, h.svc, domain.KindAttempt, dispatchAttemptID(jQuiet.ID)); err != nil {
		t.Fatalf("expected quiet tenant-b job %s to be dispatched first: %v", jQuiet.ID, err)
	}
	if _, _, err := getEntity[domain.Attempt](ctx, h.svc, domain.KindAttempt, dispatchAttemptID(jNoisy.ID)); err == nil {
		t.Fatalf("noisy tenant-a job %s should remain queued while only 1 slot opened", jNoisy.ID)
	}
}

func TestGracefulPreemptionSelectsLowerPriorityVictimAndRespectsGuardrails(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	pool, sys, prf, src, _ := seedBasicInfra(t, h)
	seedBacklogRule(t, h, pool.ID, prf.ID, true)

	// Cap system to 1 slot.
	sys.MaxConcurrency = 1
	_, _, err := h.svc.PutSystem(ctx, sys.ID, MutateOptions{Precondition: Precondition{IfMatch: revMatchPtr(sys.Revision)}}, sys)
	if err != nil {
		t.Fatalf("PutSystem: %v", err)
	}

	// Dispatch low-priority job (priority 10) into the single slot.
	lowJob, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "low-1", TenantID: "t-low"}, makeTestJob(pool.ID, src.ID, prf.ID, "t-low", 10, "low-1"))
	if err != nil {
		t.Fatalf("CreateJob low: %v", err)
	}
	lowAttID := dispatchAttemptID(lowJob.ID)

	// Within the 15s grace window, high-priority job is queued but does NOT preempt yet.
	highJob, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "high-1", TenantID: "t-high"}, makeTestJob(pool.ID, src.ID, prf.ID, "t-high", 90, "high-1"))
	if err != nil {
		t.Fatalf("CreateJob high: %v", err)
	}
	if _, found, _ := h.store.LoadAttemptPreemption(ctx, pool.ID, lowAttID); found {
		t.Fatal("victim should not be preempted within minimum runtime grace window")
	}

	// Advance clock past grace window and drain backlog -> preemption triggers.
	h.clock.Advance(20 * time.Second)
	rep, err := h.svc.DrainPoolBacklog(ctx, pool.ID)
	if err != nil {
		t.Fatalf("DrainPoolBacklog: %v", err)
	}
	if rep.PreemptionsRequested != 1 {
		t.Fatalf("PreemptionsRequested=%d, want 1", rep.PreemptionsRequested)
	}
	rec, found, err := h.store.LoadAttemptPreemption(ctx, pool.ID, lowAttID)
	if err != nil || !found {
		t.Fatalf("expected PreemptionRecord for %s, found=%v err=%v", lowAttID, found, err)
	}
	if rec.PreemptorJobID != highJob.ID || rec.JobID != lowJob.ID || rec.NextGeneration != 1 {
		t.Fatalf("unexpected PreemptionRecord: %+v", rec)
	}
	h.store.mu.Lock()
	cancelActive := h.store.poolCancelActive[pool.ID+":"+lowAttID]
	h.store.mu.Unlock()
	if !cancelActive {
		t.Fatalf("expected ActivateAttemptCancellation for victim attempt %s", lowAttID)
	}

	// Simulate victim terminal reconciliation: mark low attempt cancelled, complete preemption, re-queue victim, free slot.
	lowAtt, rev, err := getEntity[domain.Attempt](ctx, h.svc, domain.KindAttempt, lowAttID)
	if err != nil {
		t.Fatalf("load low attempt: %v", err)
	}
	lowAtt.State = domain.AttemptCancelled
	lowAtt.Revision = rev + 1
	rawAtt, _ := json.Marshal(lowAtt)
	if _, err := h.store.Save(ctx, domain.KindAttempt, rawAtt, rev); err != nil {
		t.Fatalf("save cancelled attempt: %v", err)
	}
	if err := h.store.CompleteAttemptPreemption(ctx, pool.ID, lowAttID, lowJob.ID, rec.NextGeneration, rec.PreemptCount); err != nil {
		t.Fatalf("CompleteAttemptPreemption: %v", err)
	}
	if _, err := h.store.EnqueuePoolBacklog(ctx, pool.ID, lowJob.ID, lowJob.TenantID, lowJob.Priority, true); err != nil {
		t.Fatalf("re-enqueue victim: %v", err)
	}
	setTestSystemLoad(h, pool.ID, sys.ID, 0)

	// Drain 1: high-priority job wins the freed slot.
	rep, err = h.svc.DrainPoolBacklog(ctx, pool.ID)
	if err != nil || rep.Dispatched != 1 {
		t.Fatalf("DrainPoolBacklog after preemption: rep=%+v err=%v", rep, err)
	}
	if _, _, err := getEntity[domain.Attempt](ctx, h.svc, domain.KindAttempt, dispatchAttemptID(highJob.ID)); err != nil {
		t.Fatalf("expected highJob attempt to be dispatched: %v", err)
	}

	// Free slot again: victim re-dispatches with generation 1 (fresh attempt ID != gen 0).
	setTestSystemLoad(h, pool.ID, sys.ID, 0)

	rep, err = h.svc.DrainPoolBacklog(ctx, pool.ID)
	if err != nil || rep.Dispatched != 1 {
		t.Fatalf("DrainPoolBacklog for victim gen 1: rep=%+v err=%v", rep, err)
	}
	gen1AttID, err := dispatchAttemptIDForGeneration(lowJob.ID, 1)
	if err != nil {
		t.Fatalf("dispatchAttemptIDForGeneration: %v", err)
	}
	if gen1AttID <= lowAttID {
		t.Fatalf("generation 1 attempt ID %q must sort strictly greater than generation 0 %q", gen1AttID, lowAttID)
	}
	if _, _, err := getEntity[domain.Attempt](ctx, h.svc, domain.KindAttempt, gen1AttID); err != nil {
		t.Fatalf("expected victim generation-1 attempt %s to exist: %v", gen1AttID, err)
	}
}

func TestSystemOnlineTransitionSignalsBacklogWake(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	pool, sys, _, _, _ := seedBasicInfra(t, h)

	// Drain any initial wake from seedBasicInfra.
	_, _ = h.store.PopPoolCapacityWakes(ctx, 10)
	select {
	case <-h.svc.BacklogWakeChan():
	default:
	}

	if _, err := h.svc.PauseSystem(ctx, MutateOptions{IdempotencyKey: "pause-sys"}, sys.ID); err != nil {
		t.Fatalf("PauseSystem: %v", err)
	}
	if _, err := h.svc.ResumeSystem(ctx, MutateOptions{IdempotencyKey: "resume-sys"}, sys.ID); err != nil {
		t.Fatalf("ResumeSystem: %v", err)
	}
	select {
	case <-h.svc.BacklogWakeChan():
	default:
		t.Fatal("expected BacklogWakeChan signal when system resumed online")
	}
	woken, err := h.store.PopPoolCapacityWakes(ctx, 10)
	if err != nil || len(woken) != 1 || woken[0] != pool.ID {
		t.Fatalf("PopPoolCapacityWakes = %v err=%v, want [%s]", woken, err, pool.ID)
	}
}

type failCancelOnceAttemptStore struct {
	AttemptOfferStore
	failErr error
}

func (f *failCancelOnceAttemptStore) ActivateAttemptCancellation(ctx context.Context, poolID, attemptID, jobID string, pin redisstore.Pin) (string, error) {
	if f.failErr != nil {
		err := f.failErr
		f.failErr = nil
		return "", err
	}
	return f.AttemptOfferStore.ActivateAttemptCancellation(ctx, poolID, attemptID, jobID, pin)
}

func TestPreemptionFailedCancellationClearsRecordForRetry(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	pool, sys, src, prf, _ := seedBasicInfra(t, h)
	setTestSystemLoad(h, pool.ID, sys.ID, 1)

	h.svc.deps.Attempts = &failCancelOnceAttemptStore{
		AttemptOfferStore: h.svc.deps.Attempts,
		failErr:           errors.New("transient cancel failure"),
	}

	incoming := makeTestJob(pool.ID, src.ID, prf.ID, "t-high", 90, "high-retry")
	incoming.ID = domain.DeterministicEntityID(domain.KindJob, "high-retry")
	victim := ilb.PreemptionVictim{
		AttemptID:       domain.DeterministicEntityID(domain.KindAttempt, "victim-retry"),
		JobID:           domain.DeterministicEntityID(domain.KindJob, "victim-job-retry"),
		SystemID:        sys.ID,
		Priority:        10,
		PreemptionCount: 0,
	}

	// First attempt fails at ActivateAttemptCancellation -> preemption record must be rolled back.
	ok, err := h.svc.activatePreemptionVictim(ctx, incoming, victim, 1, h.clock.Now().UnixMilli())
	if err == nil || ok {
		t.Fatalf("first activatePreemptionVictim: ok=%v err=%v, want false and error", ok, err)
	}
	if _, found, loadErr := h.store.LoadAttemptPreemption(ctx, pool.ID, victim.AttemptID); loadErr != nil || found {
		t.Fatalf("preemption record should be cleared after cancel failure: found=%v err=%v", found, loadErr)
	}

	// Retry succeeds once cancellation error clears.
	ok, err = h.svc.activatePreemptionVictim(ctx, incoming, victim, 1, h.clock.Now().UnixMilli())
	if err != nil || !ok {
		t.Fatalf("retry activatePreemptionVictim: ok=%v err=%v, want true and nil", ok, err)
	}
	if _, found, loadErr := h.store.LoadAttemptPreemption(ctx, pool.ID, victim.AttemptID); loadErr != nil || !found {
		t.Fatalf("expected preemption record after successful retry: found=%v err=%v", found, loadErr)
	}
}
