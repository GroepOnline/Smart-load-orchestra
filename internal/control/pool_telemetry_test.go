package control

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func TestBuildScheduleInputHydratesLiveTelemetryAndGates(t *testing.T) {
	ctx := context.Background()
	h := newTestControlHarness(t)
	h.svc.cfg.ILBPolicy.PSILimits = ilb.PSILimits{
		CPUAvg10:    80_000_000,
		MemoryAvg10: 80_000_000,
		IOAvg10:     80_000_000,
		MaxAgeMs:    30_000,
	}
	h.svc.cfg.ILBPolicy.MaxBurstStartsPerMinute = 2
	sched, err := ilb.NewScheduler(h.svc.cfg.ILBPolicy)
	if err != nil {
		t.Fatal(err)
	}
	h.svc.ilbState.Store(&ilbSchedulerState{active: sched, activeDigest: ilbPolicyDigest(sched.Policy())})

	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	pool, sysFresh, prf, src, prc := seedBasicInfra(t, h)

	adtID, err := h.ids.NewEntityID(domain.KindAdapterType)
	if err != nil {
		t.Fatal(err)
	}
	createSys := func(idem string, modes []domain.HandoffMode) domain.System {
		t.Helper()
		sys, _, err := h.svc.CreateSystem(ctx, MutateOptions{IdempotencyKey: idem}, domain.System{
			AdapterTypeID:      adtID,
			PoolID:             pool.ID,
			Tier:               1,
			Resources:          domain.Resources{CPUMillis: 4000, MemoryBytes: 4096},
			SupportedIsolation: []string{"moby-rootless"},
			HandoffModes:       modes,
			Capabilities:       []string{"linux"},
			Labels:             []string{"amd64"},
			TrustPolicy:        "trusted",
			RateCardRef:        &prc.ID,
			MaxConcurrency:     4,
			Status:             domain.SystemOnline,
		})
		if err != nil {
			t.Fatal(err)
		}
		return sys
	}

	sysStale := createSys("sys-stale", []domain.HandoffMode{domain.HandoffJITEphemeral})
	sysFull := createSys("sys-full", []domain.HandoffMode{domain.HandoffJITEphemeral})
	sysBurst := createSys("sys-burst", []domain.HandoffMode{domain.HandoffHTTPBurst})

	nowMs := h.clock.Now().UnixMilli()
	availThree := int64(3)
	h.store.mu.Lock()
	if h.store.poolTelemetry == nil {
		h.store.poolTelemetry = make(map[string]redisstore.PoolSystemTelemetry)
	}
	if h.store.poolBurstStarts == nil {
		h.store.poolBurstStarts = make(map[string]map[string]int64)
	}
	h.store.poolTelemetry[pool.ID+":"+sysFresh.ID] = redisstore.PoolSystemTelemetry{
		InFlight:       1,
		AvailableSlots: &availThree,
		PSI: ilb.PSI{
			CPUAvg10:    5_000_000,
			MemoryAvg10: 2_000_000,
			IOAvg10:     500_000,
			AsOfMs:      nowMs - 1_000,
		},
		Learn: ilb.LearnState{AssignmentsMicro: 2_000_000, LatencyMicro: 150_000_000},
	}
	h.store.poolTelemetry[pool.ID+":"+sysStale.ID] = redisstore.PoolSystemTelemetry{
		PSI: ilb.PSI{
			CPUAvg10:    1_000_000,
			MemoryAvg10: 1_000_000,
			IOAvg10:     1_000_000,
			AsOfMs:      nowMs - 60_000, // older than 30s MaxAgeMs
		},
	}
	h.store.poolReserved[pool.ID+":"+sysFull.ID] = sysFull.MaxConcurrency
	h.store.poolTelemetry[pool.ID+":"+sysFull.ID] = redisstore.PoolSystemTelemetry{
		PSI: ilb.PSI{AsOfMs: nowMs - 1_000},
	}
	h.store.poolTelemetry[pool.ID+":"+sysBurst.ID] = redisstore.PoolSystemTelemetry{
		PSI: ilb.PSI{AsOfMs: nowMs - 1_000},
	}
	h.store.poolBurstStarts[pool.ID+":"+sysBurst.ID] = map[string]int64{
		"att_b1": nowMs - 10_000,
		"att_b2": nowMs - 5_000,
	}
	h.store.mu.Unlock()

	job := domain.Job{
		TenantID:       "t-telem",
		PoolID:         pool.ID,
		SourceID:       src.ID,
		ProfileID:      prf.ID,
		Priority:       1,
		TrustTier:      "trusted",
		HandoffMode:    domain.HandoffJITEphemeral,
		EstimatedUnits: 1,
		IdempotencyKey: "logical-telem-1",
	}

	// Evaluate ILB directly from hydrated schedule input.
	in, err := h.svc.buildScheduleInputWithPrune(ctx, job, prf, false)
	if err != nil {
		t.Fatalf("buildScheduleInputWithPrune: %v", err)
	}
	dec, err := h.svc.activeScheduler().Schedule(in)
	if err != nil {
		t.Fatalf("scheduler.Schedule: %v", err)
	}
	if dec.Chosen.SystemID != sysFresh.ID {
		t.Fatalf("winner=%q, want %q; candidates=%+v", dec.Chosen.SystemID, sysFresh.ID, dec.Trace.Candidates)
	}

	reasons := make(map[string][]string, len(dec.Trace.Candidates))
	for _, c := range dec.Trace.Candidates {
		reasons[c.SystemID] = c.RejectionReasons
	}
	if !containsString(reasons[sysStale.ID], "psi_stale") {
		t.Fatalf("sysStale reasons=%v, want psi_stale", reasons[sysStale.ID])
	}
	if !containsString(reasons[sysFull.ID], "at_capacity") {
		t.Fatalf("sysFull reasons=%v, want at_capacity", reasons[sysFull.ID])
	}

	// Verify http-burst job rejects sysBurst with burst_limited.
	burstJob := job
	burstJob.HandoffMode = domain.HandoffHTTPBurst
	burstIn, err := h.svc.buildScheduleInputWithPrune(ctx, burstJob, prf, false)
	if err != nil {
		t.Fatalf("buildScheduleInputWithPrune(burst): %v", err)
	}
	burstDec, _ := h.svc.activeScheduler().Schedule(burstIn)
	var burstReasons []string
	for _, c := range burstDec.Trace.Candidates {
		if c.SystemID == sysBurst.ID {
			burstReasons = c.RejectionReasons
		}
	}
	if !containsString(burstReasons, "burst_limited") {
		t.Fatalf("sysBurst reasons=%v, want burst_limited", burstReasons)
	}

	// Live dispatch must select sysFresh and record assignment telemetry.
	beforeAssign := h.store.poolTelemetry[pool.ID+":"+sysFresh.ID].Learn.AssignmentsMicro
	_, _, err = h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "job-telem-live", TenantID: "t-telem"}, job)
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	h.store.mu.Lock()
	afterAssign := h.store.poolTelemetry[pool.ID+":"+sysFresh.ID].Learn.AssignmentsMicro
	h.store.mu.Unlock()
	if afterAssign != beforeAssign+1_000_000 {
		t.Fatalf("AssignmentsMicro=%d, want %d after live offer", afterAssign, beforeAssign+1_000_000)
	}

	// Advance clock past PSI MaxAgeMs -> sysFresh becomes psi_stale as well.
	h.clock.Advance(40 * time.Second)
	staleIn, err := h.svc.buildScheduleInputWithPrune(ctx, job, prf, false)
	if err != nil {
		t.Fatalf("buildScheduleInputWithPrune(stale): %v", err)
	}
	staleDec, _ := h.svc.activeScheduler().Schedule(staleIn)
	if staleDec.Chosen.SystemID != "" {
		t.Fatalf("expected no winner once all PSI samples expire, got %q", staleDec.Chosen.SystemID)
	}
}

func containsString(items []string, target string) bool {
	for _, item := range items {
		if item == target {
			return true
		}
	}
	return false
}

type failingAttemptCreateStore struct {
	domain.EntityStore
	attemptErr error
}

func (f failingAttemptCreateStore) Create(ctx context.Context, kind domain.EntityKind, payload json.RawMessage) error {
	if kind == domain.KindAttempt {
		return f.attemptErr
	}
	return f.EntityStore.Create(ctx, kind, payload)
}

func TestDispatchAttemptCreateFailureDoesNotRecordAssignmentTelemetry(t *testing.T) {
	ctx := context.Background()
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	pool, sys, prf, src, _ := seedBasicInfra(t, h)

	createBoom := errors.New("attempt create boom")
	h.svc.deps.Entities = failingAttemptCreateStore{
		EntityStore: h.svc.deps.Entities,
		attemptErr:  createBoom,
	}

	job := domain.Job{
		TenantID:       "t-telem-fail",
		PoolID:         pool.ID,
		SourceID:       src.ID,
		ProfileID:      prf.ID,
		Priority:       1,
		TrustTier:      "trusted",
		HandoffMode:    domain.HandoffJITEphemeral,
		EstimatedUnits: 1,
		IdempotencyKey: "logical-telem-fail-1",
	}

	_, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "job-telem-fail", TenantID: "t-telem-fail"}, job)
	if !errors.Is(err, createBoom) {
		t.Fatalf("CreateJob error=%v, want %v", err, createBoom)
	}

	h.store.mu.Lock()
	gotAssign := h.store.poolTelemetry[pool.ID+":"+sys.ID].Learn.AssignmentsMicro
	gotBursts := len(h.store.poolBurstStarts[pool.ID+":"+sys.ID])
	h.store.mu.Unlock()
	if gotAssign != 0 || gotBursts != 0 {
		t.Fatalf("expected no assignment telemetry on failed attempt creation, got assignments_micro=%d bursts=%d", gotAssign, gotBursts)
	}
}
