package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type spyPreemptAux struct {
	AuxStore
	jobMutationJournalStore
	listActiveAttemptsCalls       atomic.Int64
	loadJobsBatchCalls            atomic.Int64
	loadJobBacklogStateCalls      atomic.Int64
	loadAttemptPreemptionCalls    atomic.Int64
	loadPreemptionStateBatchCalls atomic.Int64
	recordPreemptionCalls         atomic.Int64
	raceOnceAttemptID             string
	racedOnce                     atomic.Bool
}

func (s *spyPreemptAux) ListActiveAttempts(ctx context.Context, cursor string, limit int) ([]json.RawMessage, string, error) {
	s.listActiveAttemptsCalls.Add(1)
	return s.AuxStore.ListActiveAttempts(ctx, cursor, limit)
}

func (s *spyPreemptAux) LoadJobsBatch(ctx context.Context, ids []string) ([]redisstore.LoadedEntity, error) {
	s.loadJobsBatchCalls.Add(1)
	return s.AuxStore.LoadJobsBatch(ctx, ids)
}

func (s *spyPreemptAux) LoadJobBacklogState(ctx context.Context, poolID, jobID string) (redisstore.JobBacklogState, error) {
	s.loadJobBacklogStateCalls.Add(1)
	return s.AuxStore.LoadJobBacklogState(ctx, poolID, jobID)
}

func (s *spyPreemptAux) LoadAttemptPreemption(ctx context.Context, poolID, attemptID string) (redisstore.PreemptionRecord, bool, error) {
	s.loadAttemptPreemptionCalls.Add(1)
	return s.AuxStore.LoadAttemptPreemption(ctx, poolID, attemptID)
}

func (s *spyPreemptAux) LoadPreemptionStateBatch(ctx context.Context, poolID string, jobIDs, attemptIDs []string) (redisstore.PreemptionStateBatch, error) {
	s.loadPreemptionStateBatchCalls.Add(1)
	return s.AuxStore.LoadPreemptionStateBatch(ctx, poolID, jobIDs, attemptIDs)
}

func (s *spyPreemptAux) RecordAttemptPreemption(ctx context.Context, poolID, attemptID string, rec redisstore.PreemptionRecord) (bool, error) {
	s.recordPreemptionCalls.Add(1)
	if s.raceOnceAttemptID != "" && attemptID == s.raceOnceAttemptID && s.racedOnce.CompareAndSwap(false, true) {
		return false, nil
	}
	return s.AuxStore.RecordAttemptPreemption(ctx, poolID, attemptID, rec)
}

func (s *spyPreemptAux) reset() {
	s.listActiveAttemptsCalls.Store(0)
	s.loadJobsBatchCalls.Store(0)
	s.loadJobBacklogStateCalls.Store(0)
	s.loadAttemptPreemptionCalls.Store(0)
	s.loadPreemptionStateBatchCalls.Store(0)
	s.recordPreemptionCalls.Store(0)
}

type saturatedDrainFixture struct {
	h      *testControlHarness
	auxSpy *spyPreemptAux
	poolID string
	sysID  string
	srcID  string
	prfID  string
	attIDs []string
}

func seedSaturatedDrainFixture(tb testing.TB, activeCount, queuedCount int, preemption bool, activePriority, queuedPriority int64) saturatedDrainFixture {
	tb.Helper()
	var auxSpy *spyPreemptAux
	h := newTestControlHarness(tb, func(_ *Config, deps *Dependencies) {
		jm, _ := deps.Aux.(jobMutationJournalStore)
		auxSpy = &spyPreemptAux{AuxStore: deps.Aux, jobMutationJournalStore: jm}
		deps.Aux = auxSpy
	})
	ctx := context.Background()
	seedPolicy(tb, h, domain.DispatchLive, domain.DedupeNone)
	pool, sys, prf, src, _ := seedBasicInfra(tb, h)

	if _, _, err := h.svc.CreateRule(ctx, MutateOptions{IdempotencyKey: "rule-" + pool.ID}, domain.Rule{
		When:             map[string]any{},
		Then:             map[string]any{},
		PoolID:           pool.ID,
		ApplyProfile:     prf.ID,
		AllowedIsolation: []string{"moby-rootless"},
		Weights:          map[string]float64{},
		PsiThresholds:    map[string]float64{},
		Preemption:       preemption,
	}); err != nil {
		tb.Fatalf("CreateRule: %v", err)
	}

	now := h.clock.Now()
	attIDs := make([]string, 0, activeCount)
	for i := range activeCount {
		jobID := domain.DeterministicEntityID(domain.KindJob, fmt.Sprintf("active-job-%04d", i))
		attID := domain.DeterministicEntityID(domain.KindAttempt, fmt.Sprintf("active-att-%04d", i))
		attIDs = append(attIDs, attID)
		job := domain.Job{
			ID:             jobID,
			TenantID:       fmt.Sprintf("t-act-%02d", i%16),
			PoolID:         pool.ID,
			SourceID:       src.ID,
			ProfileID:      prf.ID,
			Priority:       activePriority + int64(i%3),
			TrustTier:      "trusted",
			HandoffMode:    domain.HandoffJITEphemeral,
			EstimatedUnits: 1,
			State:          domain.JobRunning,
			Revision:       1,
			CreatedAt:      now.Add(-time.Minute),
			UpdatedAt:      now.Add(-time.Minute),
		}
		rawJob, _ := json.Marshal(job)
		if err := h.store.Create(ctx, domain.KindJob, rawJob); err != nil {
			tb.Fatalf("seed active job: %v", err)
		}
		att := domain.Attempt{
			ID:        attID,
			JobID:     jobID,
			SystemID:  sys.ID,
			State:     domain.AttemptRunning,
			Revision:  1,
			CreatedAt: now.Add(-time.Minute),
			UpdatedAt: now.Add(-time.Minute),
		}
		rawAtt, _ := json.Marshal(att)
		if err := h.store.Create(ctx, domain.KindAttempt, rawAtt); err != nil {
			tb.Fatalf("seed active attempt: %v", err)
		}
	}

	setTestSystemLoad(h, pool.ID, sys.ID, sys.MaxConcurrency)

	for i := range queuedCount {
		tenantID := fmt.Sprintf("t-q-%02d", i%8)
		jobID := domain.DeterministicEntityID(domain.KindJob, fmt.Sprintf("queued-job-%04d", i))
		job := domain.Job{
			ID:             jobID,
			TenantID:       tenantID,
			PoolID:         pool.ID,
			SourceID:       src.ID,
			ProfileID:      prf.ID,
			Priority:       queuedPriority,
			TrustTier:      "trusted",
			HandoffMode:    domain.HandoffJITEphemeral,
			EstimatedUnits: 1,
			State:          domain.JobQueued,
			Revision:       1,
			CreatedAt:      now,
			UpdatedAt:      now,
		}
		rawJob, _ := json.Marshal(job)
		if err := h.store.Create(ctx, domain.KindJob, rawJob); err != nil {
			tb.Fatalf("seed queued job: %v", err)
		}
		if _, err := h.store.EnqueuePoolBacklog(ctx, pool.ID, jobID, tenantID, queuedPriority, false); err != nil {
			tb.Fatalf("seed backlog enqueue: %v", err)
		}
	}

	return saturatedDrainFixture{
		h:      h,
		auxSpy: auxSpy,
		poolID: pool.ID,
		sysID:  sys.ID,
		srcID:  src.ID,
		prfID:  prf.ID,
		attIDs: attIDs,
	}
}

func TestDrainPoolBacklogSaturatedReusesSnapshotAndBatchesPreemptionReads(t *testing.T) {
	fx := seedSaturatedDrainFixture(t, 500, 64, true, 50, 50)
	ctx := context.Background()
	fx.auxSpy.reset()

	rep, err := fx.h.svc.DrainPoolBacklog(ctx, fx.poolID)
	if err != nil {
		t.Fatalf("DrainPoolBacklog: %v", err)
	}
	if rep.Deferred != 64 {
		t.Fatalf("Deferred=%d, want 64", rep.Deferred)
	}
	if got := fx.auxSpy.loadJobBacklogStateCalls.Load(); got != 0 {
		t.Fatalf("LoadJobBacklogState calls=%d, want 0", got)
	}
	if got := fx.auxSpy.loadAttemptPreemptionCalls.Load(); got != 0 {
		t.Fatalf("LoadAttemptPreemption calls=%d, want 0", got)
	}
	if got := fx.auxSpy.loadPreemptionStateBatchCalls.Load(); got != 1 {
		t.Fatalf("LoadPreemptionStateBatch calls=%d, want 1", got)
	}
	if got := fx.auxSpy.listActiveAttemptsCalls.Load(); got != 5 {
		t.Fatalf("ListActiveAttempts calls=%d, want 5 (one 500-attempt scan)", got)
	}
	if got := fx.auxSpy.loadJobsBatchCalls.Load(); got != 2 {
		t.Fatalf("LoadJobsBatch calls=%d, want 2 (backlog + active attempts)", got)
	}
}

func TestDrainPoolBacklogPreemptionDisabledSkipsPreemptionBatch(t *testing.T) {
	fx := seedSaturatedDrainFixture(t, 20, 10, false, 10, 90)
	ctx := context.Background()
	fx.auxSpy.reset()

	rep, err := fx.h.svc.DrainPoolBacklog(ctx, fx.poolID)
	if err != nil {
		t.Fatalf("DrainPoolBacklog: %v", err)
	}
	if rep.Deferred != 10 || rep.PreemptionsRequested != 0 {
		t.Fatalf("unexpected report: %+v", rep)
	}
	if got := fx.auxSpy.loadPreemptionStateBatchCalls.Load(); got != 0 {
		t.Fatalf("LoadPreemptionStateBatch calls=%d, want 0 when preemption disabled", got)
	}
	if got := fx.auxSpy.loadJobBacklogStateCalls.Load() + fx.auxSpy.loadAttemptPreemptionCalls.Load(); got != 0 {
		t.Fatalf("serial preemption HGET calls=%d, want 0", got)
	}
}

func TestDrainPoolBacklogPreemptionUpdatesSnapshotOnSuccessAndHSETNXRace(t *testing.T) {
	// 2 active attempts: att0 has priority 10, att1 has priority 11.
	// 4 queued jobs with priority 90 hit saturation.
	fx := seedSaturatedDrainFixture(t, 2, 4, true, 10, 90)
	ctx := context.Background()
	// First HSETNX on att0 loses race to a concurrent worker.
	fx.auxSpy.raceOnceAttemptID = fx.attIDs[0]
	fx.auxSpy.reset()

	rep, err := fx.h.svc.DrainPoolBacklog(ctx, fx.poolID)
	if err != nil {
		t.Fatalf("DrainPoolBacklog: %v", err)
	}
	if rep.Deferred != 4 {
		t.Fatalf("Deferred=%d, want 4", rep.Deferred)
	}
	if rep.PreemptionsRequested != 1 {
		t.Fatalf("PreemptionsRequested=%d, want 1 (att0 raced, att1 succeeded)", rep.PreemptionsRequested)
	}
	if got := fx.auxSpy.recordPreemptionCalls.Load(); got != 2 {
		t.Fatalf("RecordAttemptPreemption calls=%d, want 2 (1 raced + 1 succeeded, stopped after 0 remaining)", got)
	}
	if got := fx.auxSpy.loadPreemptionStateBatchCalls.Load(); got != 1 {
		t.Fatalf("LoadPreemptionStateBatch calls=%d, want 1", got)
	}
	if _, found, err := fx.h.store.LoadAttemptPreemption(ctx, fx.poolID, fx.attIDs[1]); err != nil || !found {
		t.Fatalf("expected att1 (%s) to be preempted after att0 race: found=%v err=%v", fx.attIDs[1], found, err)
	}
}

type failOncePreemptOutbox struct {
	domain.EventOutbox
	failedOnce atomic.Bool
}

func (f *failOncePreemptOutbox) Append(ctx context.Context, ev domain.Event) error {
	if ev.Type == "job.preemption.requested" && f.failedOnce.CompareAndSwap(false, true) {
		return errors.New("injected preemption outbox failure")
	}
	return f.EventOutbox.Append(ctx, ev)
}

func TestDrainPoolBacklogPreemptionMarksVictimCancellingOnEventError(t *testing.T) {
	fx := seedSaturatedDrainFixture(t, 2, 4, true, 10, 90)
	fx.h.svc.deps.Outbox = &failOncePreemptOutbox{EventOutbox: fx.h.svc.deps.Outbox}
	ctx := context.Background()
	fx.auxSpy.reset()

	rep, err := fx.h.svc.DrainPoolBacklog(ctx, fx.poolID)
	if err != nil {
		t.Fatalf("DrainPoolBacklog: %v", err)
	}
	if rep.Deferred != 4 {
		t.Fatalf("Deferred=%d, want 4", rep.Deferred)
	}
	if rep.PreemptionsRequested != 1 {
		t.Fatalf("PreemptionsRequested=%d, want 1 (att0 event failed after cancel, att1 succeeded)", rep.PreemptionsRequested)
	}
	if got := fx.auxSpy.recordPreemptionCalls.Load(); got != 2 {
		t.Fatalf("RecordAttemptPreemption calls=%d, want 2 (att0 once + att1 once, no retry on att0)", got)
	}
	if _, found, err := fx.h.store.LoadAttemptPreemption(ctx, fx.poolID, fx.attIDs[0]); err != nil || !found {
		t.Fatalf("expected att0 (%s) preemption record persisted: found=%v err=%v", fx.attIDs[0], found, err)
	}
	if _, found, err := fx.h.store.LoadAttemptPreemption(ctx, fx.poolID, fx.attIDs[1]); err != nil || !found {
		t.Fatalf("expected att1 (%s) to be preempted after att0 event error: found=%v err=%v", fx.attIDs[1], found, err)
	}
}

func TestSaturatedAdmissionPreemptionUsesSingleBatchRead(t *testing.T) {
	fx := seedSaturatedDrainFixture(t, 50, 0, true, 10, 90)
	ctx := context.Background()
	fx.auxSpy.reset()

	_, _, err := fx.h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "sat-adm-1", TenantID: "t-hi"}, makeTestJob(fx.poolID, fx.srcID, fx.prfID, "t-hi", 90, "sat-adm-1"))
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	if got := fx.auxSpy.loadPreemptionStateBatchCalls.Load(); got != 1 {
		t.Fatalf("LoadPreemptionStateBatch calls=%d, want 1", got)
	}
	if got := fx.auxSpy.loadAttemptPreemptionCalls.Load(); got != 0 {
		t.Fatalf("LoadAttemptPreemption calls=%d, want 0", got)
	}
	// handleSaturatedAdmission calls LoadJobBacklogState once for the incoming job itself,
	// never per active attempt.
	if got := fx.auxSpy.loadJobBacklogStateCalls.Load(); got != 1 {
		t.Fatalf("LoadJobBacklogState calls=%d, want 1 (incoming job only)", got)
	}
}

func BenchmarkDrainPoolBacklogSaturated64x500(b *testing.B) {
	fx := seedSaturatedDrainFixture(b, 500, 64, true, 50, 50)
	ctx := context.Background()

	fx.auxSpy.reset()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rep, err := fx.h.svc.DrainPoolBacklog(ctx, fx.poolID)
		if err != nil {
			b.Fatal(err)
		}
		if rep.Deferred != 64 {
			b.Fatalf("Deferred=%d, want 64", rep.Deferred)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(fx.auxSpy.loadJobBacklogStateCalls.Load()+fx.auxSpy.loadAttemptPreemptionCalls.Load())/float64(b.N), "preempt_hgets/op")
	b.ReportMetric(float64(fx.auxSpy.loadPreemptionStateBatchCalls.Load())/float64(b.N), "preempt_batches/op")
	b.ReportMetric(float64(fx.auxSpy.listActiveAttemptsCalls.Load())/float64(b.N), "active_scan_pages/op")
	b.ReportMetric(float64(fx.auxSpy.loadJobsBatchCalls.Load())/float64(b.N), "job_batches/op")
}
