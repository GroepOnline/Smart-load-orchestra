package control

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type eventTriggerSpyStore struct {
	*batchLoadSpyStore
	etMu              sync.Mutex
	eventsBatchCalls  int
	triggerListCalls  int
	triggerBatchCalls int
	triggerPruneCalls int
	loadJobsBatchErr  error
}

func newEventTriggerSpyStore(clock domain.Clock) *eventTriggerSpyStore {
	return &eventTriggerSpyStore{batchLoadSpyStore: newBatchLoadSpyStore(clock)}
}

func (s *eventTriggerSpyStore) resetEventTriggerCounts() {
	s.resetCounts()
	s.etMu.Lock()
	defer s.etMu.Unlock()
	s.eventsBatchCalls = 0
	s.triggerListCalls = 0
	s.triggerBatchCalls = 0
	s.triggerPruneCalls = 0
}

func (s *eventTriggerSpyStore) LoadJobsBatch(ctx context.Context, ids []string) ([]redisstore.LoadedEntity, error) {
	s.etMu.Lock()
	err := s.loadJobsBatchErr
	s.etMu.Unlock()
	if err != nil {
		return nil, err
	}
	return s.batchLoadSpyStore.LoadJobsBatch(ctx, ids)
}

func (s *eventTriggerSpyStore) LoadEventsBatch(ctx context.Context, ids []string) ([]redisstore.LoadedEntity, error) {
	s.etMu.Lock()
	s.eventsBatchCalls++
	s.etMu.Unlock()
	return s.memStore.LoadEventsBatch(ctx, ids)
}

func (s *eventTriggerSpyStore) ListEnabledEventTriggerIDs(ctx context.Context, source domain.EventTriggerSource, tenantID, cursor string, limit int) ([]string, string, error) {
	s.etMu.Lock()
	s.triggerListCalls++
	s.etMu.Unlock()
	return s.memStore.ListEnabledEventTriggerIDs(ctx, source, tenantID, cursor, limit)
}

func (s *eventTriggerSpyStore) LoadEventTriggersBatch(ctx context.Context, ids []string) ([]redisstore.LoadedEntity, error) {
	s.etMu.Lock()
	s.triggerBatchCalls++
	s.etMu.Unlock()
	return s.memStore.LoadEventTriggersBatch(ctx, ids)
}

func (s *eventTriggerSpyStore) PruneEnabledEventTriggerIDs(ctx context.Context, source domain.EventTriggerSource, tenantID string, triggerIDs ...string) error {
	s.etMu.Lock()
	s.triggerPruneCalls++
	s.etMu.Unlock()
	return s.memStore.PruneEnabledEventTriggerIDs(ctx, source, tenantID, triggerIDs...)
}

func newEventTriggerSpyService(t *testing.T) (*Service, *eventTriggerSpyStore, *testClock, *domain.ULIDGenerator) {
	t.Helper()
	_, _, clock, ids := newBatchBenchService(t)
	spy := newEventTriggerSpyStore(clock)
	svc, err := NewService(defaultTestConfig(), Dependencies{
		Entities:    spy,
		Aux:         spy,
		Leases:      spy,
		Outbox:      spy,
		Idempotency: spy,
		Validator:   noopValidator{},
		Clock:       clock,
		IDs:         ids,
		Attempts:    spy,
	})
	if err != nil {
		t.Fatal(err)
	}
	return svc, spy, clock, ids
}

func TestEvaluateEventTriggersUsesSecondaryIndexZeroScans(t *testing.T) {
	svc, spy, clock, ids := newEventTriggerSpyService(t)
	ctx := context.Background()
	now := clock.Now().UTC()
	poolID, _ := ids.NewEntityID(domain.KindPool)
	sourceID, _ := ids.NewEntityID(domain.KindSource)
	profileID, _ := ids.NewEntityID(domain.KindExecutionProfile)
	seedBatchEntity(t, spy.batchLoadSpyStore, domain.KindPool, domain.Pool{
		ID: poolID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now, Name: "p",
	})
	seedBatchEntity(t, spy.batchLoadSpyStore, domain.KindSource, domain.Source{
		ID: sourceID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now, TrustTier: "trusted", CronPriorityCap: 50,
	})
	seedBatchEntity(t, spy.batchLoadSpyStore, domain.KindExecutionProfile, domain.ExecutionProfile{
		ID: profileID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
	})

	// Seed 50 triggers across 10 tenants; only tenant-00 has a matching enabled trigger.
	for i := range 50 {
		tenantID := fmt.Sprintf("tenant-%02d", i%10)
		tid, _ := ids.NewEntityID(domain.KindEventTrigger)
		seedBatchEntity(t, spy.batchLoadSpyStore, domain.KindEventTrigger, domain.EventTrigger{
			ID: tid, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
			Name:        fmt.Sprintf("trg-%d", i),
			TenantID:    tenantID,
			Enabled:     i%2 == 0,
			EventSource: domain.EventTriggerSourceWebhook,
			EventTypes:  []string{"spoor.alert.*"},
			Filter:      &domain.EventTriggerFilter{Subject: "no-match"},
			JobTemplate: domain.ScheduleJobTemplate{
				TenantID: tenantID, PoolID: poolID, SourceID: sourceID, ProfileID: profileID,
				Priority: 10, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1,
			},
		})
	}

	// Inject a stale trigger ID to verify lazy pruning on read.
	spy.mu.Lock()
	spy.addSetMemberLocked(spy.eventTriggerEnabledIdx, memEventTriggerIndexKey(domain.EventTriggerSourceWebhook, "tenant-00"), "trg_01J00000000000000000000099")
	spy.mu.Unlock()

	spy.resetEventTriggerCounts()
	// 1. Tenant with zero triggers: 1 index lookup, 0 scans, 0 batch loads.
	if _, err := svc.EvaluateEventTriggers(ctx, TriggerEventInput{
		EventID: "ev_empty", Source: domain.EventTriggerSourceWebhook, TenantID: "tenant-none", EventType: "spoor.alert.fired",
	}); err != nil {
		t.Fatalf("EvaluateEventTriggers(empty): %v", err)
	}
	if spy.scanCalls[domain.KindEventTrigger] != 0 {
		t.Fatalf("expected 0 KindEventTrigger scans, got %d", spy.scanCalls[domain.KindEventTrigger])
	}
	if spy.triggerListCalls != 1 || spy.triggerBatchCalls != 0 {
		t.Fatalf("empty tenant list=%d batch=%d, want 1 and 0", spy.triggerListCalls, spy.triggerBatchCalls)
	}

	// 2. Tenant with enabled triggers + 1 stale ID: 0 scans, 1 list, 1 batch load, 1 prune.
	spy.resetEventTriggerCounts()
	if _, err := svc.EvaluateEventTriggers(ctx, TriggerEventInput{
		EventID: "ev_t0", Source: domain.EventTriggerSourceWebhook, TenantID: "tenant-00", EventType: "spoor.alert.fired",
	}); err != nil {
		t.Fatalf("EvaluateEventTriggers(t0): %v", err)
	}
	if spy.scanCalls[domain.KindEventTrigger] != 0 {
		t.Fatalf("expected 0 KindEventTrigger scans, got %d", spy.scanCalls[domain.KindEventTrigger])
	}
	if spy.triggerListCalls != 1 || spy.triggerBatchCalls != 1 || spy.triggerPruneCalls != 1 {
		t.Fatalf("tenant-00 list=%d batch=%d prune=%d, want 1, 1, 1", spy.triggerListCalls, spy.triggerBatchCalls, spy.triggerPruneCalls)
	}
}

func TestEvaluateEventTriggersFallsBackWhenBackfillIncomplete(t *testing.T) {
	svc, spy, clock, ids := newEventTriggerSpyService(t)
	ctx := context.Background()
	now := clock.Now().UTC()
	poolID, _ := ids.NewEntityID(domain.KindPool)
	sourceID, _ := ids.NewEntityID(domain.KindSource)
	profileID, _ := ids.NewEntityID(domain.KindExecutionProfile)
	seedBatchEntity(t, spy.batchLoadSpyStore, domain.KindPool, domain.Pool{
		ID: poolID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now, Name: "p",
	})
	seedBatchEntity(t, spy.batchLoadSpyStore, domain.KindSource, domain.Source{
		ID: sourceID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now, TrustTier: "trusted", CronPriorityCap: 50,
	})
	seedBatchEntity(t, spy.batchLoadSpyStore, domain.KindExecutionProfile, domain.ExecutionProfile{
		ID: profileID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
	})
	polID, _ := ids.NewEntityID(domain.KindPlatformPolicy)
	seedBatchEntity(t, spy.batchLoadSpyStore, domain.KindPlatformPolicy, domain.PlatformPolicy{
		ID:                  polID,
		SchemaVersion:       domain.SchemaV1,
		Revision:            1,
		CreatedAt:           now,
		UpdatedAt:           now,
		HeartbeatIntervalMs: 5000,
		AcceptTTLMs:         20000,
		RunningLeaseTTLMs:   45000,
		DispatchMode:        domain.DispatchShadow,
		DedupePolicy:        domain.DedupeNone,
	})
	tid, _ := ids.NewEntityID(domain.KindEventTrigger)
	seedBatchEntity(t, spy.batchLoadSpyStore, domain.KindEventTrigger, domain.EventTrigger{
		ID: tid, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		Name:        "legacy-trg",
		TenantID:    "tenant-legacy",
		Enabled:     true,
		EventSource: domain.EventTriggerSourceWebhook,
		EventTypes:  []string{"spoor.alert.fired"},
		JobTemplate: domain.ScheduleJobTemplate{
			TenantID: "tenant-legacy", PoolID: poolID, SourceID: sourceID, ProfileID: profileID,
			Priority: 10, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1,
		},
	})

	// Simulate pre-backfill state: marker absent and index empty.
	spy.mu.Lock()
	spy.eventTriggerIndexBackfilled = false
	delete(spy.eventTriggerEnabledIdx, memEventTriggerIndexKey(domain.EventTriggerSourceWebhook, "tenant-legacy"))
	spy.mu.Unlock()

	spy.resetEventTriggerCounts()
	res, err := svc.EvaluateEventTriggers(ctx, TriggerEventInput{
		EventID: "ev_legacy", Source: domain.EventTriggerSourceWebhook, TenantID: "tenant-legacy", EventType: "spoor.alert.fired", HopDepth: 1,
	})
	if err != nil {
		t.Fatalf("EvaluateEventTriggers(fallback): %v", err)
	}
	if res.MatchedTriggers != 1 || res.SkippedLoop != 1 || spy.scanCalls[domain.KindEventTrigger] == 0 || spy.triggerListCalls != 0 {
		t.Fatalf("fallback res=%+v scans=%d list=%d, want match=1 skipped=1 scans>0 list=0", res, spy.scanCalls[domain.KindEventTrigger], spy.triggerListCalls)
	}
}

func TestDispatchInternalEventTriggersBatchesJobsAndHopChains(t *testing.T) {
	svc, spy, clock, ids := newEventTriggerSpyService(t)
	ctx := context.Background()
	now := clock.Now().UTC()
	poolID, _ := ids.NewEntityID(domain.KindPool)
	sourceID, _ := ids.NewEntityID(domain.KindSource)
	profileID, _ := ids.NewEntityID(domain.KindExecutionProfile)
	seedBatchEntity(t, spy.batchLoadSpyStore, domain.KindPool, domain.Pool{
		ID: poolID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now, Name: "p",
	})
	seedBatchEntity(t, spy.batchLoadSpyStore, domain.KindSource, domain.Source{
		ID: sourceID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now, TrustTier: "trusted", CronPriorityCap: 50,
	})
	seedBatchEntity(t, spy.batchLoadSpyStore, domain.KindExecutionProfile, domain.ExecutionProfile{
		ID: profileID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
	})
	tid, _ := ids.NewEntityID(domain.KindEventTrigger)
	seedBatchEntity(t, spy.batchLoadSpyStore, domain.KindEventTrigger, domain.EventTrigger{
		ID: tid, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		Name:            "int-trg",
		TenantID:        "tenant-a",
		Enabled:         true,
		EventSource:     domain.EventTriggerSourceInternalEvent,
		EventTypes:      []string{"job.failed"},
		MaxTriggerDepth: 2,
		JobTemplate: domain.ScheduleJobTemplate{
			TenantID: "tenant-a", PoolID: poolID, SourceID: sourceID, ProfileID: profileID,
			Priority: 10, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1,
		},
	})

	// Seed 10 two-hop chains (root -> hop1 -> hop2) and emit attempt.completed for hop2.
	// Because hopDepth == 2 >= MaxTriggerDepth (2), all 10 must be skipped by loop guard.
	var batchEvents []domain.Event
	for i := range 10 {
		rootID, _ := ids.NewEntityID(domain.KindJob)
		seedBatchEntity(t, spy.batchLoadSpyStore, domain.KindJob, domain.Job{
			ID: rootID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
			TenantID: "tenant-a", PoolID: poolID, SourceID: sourceID, ProfileID: profileID,
			Priority: 10, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1,
			IdempotencyKey: fmt.Sprintf("root-%d", i), State: domain.JobFailed,
		})
		ev1ID, _ := ids.NewEntityID(domain.KindEvent)
		seedBatchEntity(t, spy.batchLoadSpyStore, domain.KindEvent, domain.Event{
			ID: ev1ID, SchemaVersion: domain.SchemaV1, Type: "job.failed",
			Data: map[string]any{"job_id": rootID, "tenant_id": "tenant-a"},
		})
		hop1ID, _ := ids.NewEntityID(domain.KindJob)
		seedBatchEntity(t, spy.batchLoadSpyStore, domain.KindJob, domain.Job{
			ID: hop1ID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
			TenantID: "tenant-a", PoolID: poolID, SourceID: sourceID, ProfileID: profileID,
			Priority: 10, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1,
			IdempotencyKey: fmt.Sprintf("trg:%s:%s", tid, ev1ID), State: domain.JobFailed,
		})
		ev2ID, _ := ids.NewEntityID(domain.KindEvent)
		seedBatchEntity(t, spy.batchLoadSpyStore, domain.KindEvent, domain.Event{
			ID: ev2ID, SchemaVersion: domain.SchemaV1, Type: "job.failed",
			Data: map[string]any{"job_id": hop1ID, "tenant_id": "tenant-a"},
		})
		hop2ID, _ := ids.NewEntityID(domain.KindJob)
		seedBatchEntity(t, spy.batchLoadSpyStore, domain.KindJob, domain.Job{
			ID: hop2ID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
			TenantID: "tenant-a", PoolID: poolID, SourceID: sourceID, ProfileID: profileID,
			Priority: 10, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1,
			IdempotencyKey: fmt.Sprintf("trg:%s:%s", tid, ev2ID), State: domain.JobFailed,
		})
		outEvID, _ := ids.NewEntityID(domain.KindEvent)
		batchEvents = append(batchEvents, domain.Event{
			ID: outEvID, Type: "attempt.completed", Provenance: domain.EventProvenanceInternal, Shard: 0,
			Data: map[string]any{"job_id": hop2ID, "tenant_id": "tenant-a"},
		})
	}

	spy.resetEventTriggerCounts()
	outcomes, err := svc.EvaluateInternalEventsBatch(ctx, batchEvents)
	if err != nil {
		t.Fatalf("EvaluateInternalEventsBatch: %v", err)
	}
	admitted := 0
	for _, out := range outcomes {
		if out.Err != nil {
			t.Fatalf("outcome err: %v", out.Err)
		}
		admitted += len(out.Result.AdmittedJobIDs)
	}
	if admitted != 0 {
		t.Fatalf("expected 0 admitted (all skipped by depth=2 loop guard), got %d", admitted)
	}
	if spy.loadCalls[domain.KindJob] != 0 || spy.loadCalls[domain.KindEvent] != 0 {
		t.Fatalf("expected 0 serial Load calls for jobs/events, got jobs=%d events=%d", spy.loadCalls[domain.KindJob], spy.loadCalls[domain.KindEvent])
	}
	if spy.scanCalls[domain.KindEventTrigger] != 0 {
		t.Fatalf("expected 0 KindEventTrigger scans, got %d", spy.scanCalls[domain.KindEventTrigger])
	}
	// 1 initial LoadJobsBatch + 2 hop-level LoadJobsBatch = 3; 2 hop-level LoadEventsBatch = 2.
	if spy.jobsBatchCalls != 3 || spy.eventsBatchCalls != 2 {
		t.Fatalf("batch calls jobs=%d events=%d, want 3 and 2", spy.jobsBatchCalls, spy.eventsBatchCalls)
	}
	// Verify *redisstore.EntityStore still satisfies AuxStore.
	var _ AuxStore = (*redisstore.EntityStore)(nil)
}

func seedInternalTriggerTestEnv(t *testing.T) (*Service, *eventTriggerSpyStore, *domain.ULIDGenerator, string, string, string) {
	t.Helper()
	svc, spy, clock, ids := newEventTriggerSpyService(t)
	now := clock.Now().UTC()
	poolID, _ := ids.NewEntityID(domain.KindPool)
	sourceID, _ := ids.NewEntityID(domain.KindSource)
	profileID, _ := ids.NewEntityID(domain.KindExecutionProfile)
	polID, _ := ids.NewEntityID(domain.KindPlatformPolicy)
	seedBatchEntity(t, spy.batchLoadSpyStore, domain.KindPool, domain.Pool{
		ID: poolID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now, Name: "p",
		Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
	})
	seedBatchEntity(t, spy.batchLoadSpyStore, domain.KindSource, domain.Source{
		ID: sourceID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now, TrustTier: "trusted", CronPriorityCap: 50,
	})
	seedBatchEntity(t, spy.batchLoadSpyStore, domain.KindExecutionProfile, domain.ExecutionProfile{
		ID: profileID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		PreferredIsolationOrder: []string{"container"},
		SpecsByIsolation:        map[string]map[string]any{"container": {"image": "alpine"}},
		DefaultResources:        domain.Resources{CPUMillis: 1000, MemoryBytes: 1 << 20},
		TimeoutSec:              60,
		CachePolicy:             "none",
	})
	adtID, _ := ids.NewEntityID(domain.KindAdapterType)
	if _, _, err := svc.CreateSystem(context.Background(), MutateOptions{IdempotencyKey: "seed-sys-" + t.Name()}, domain.System{
		AdapterTypeID: adtID, PoolID: poolID, Tier: 1,
		Resources:          domain.Resources{CPUMillis: 4000, MemoryBytes: 4 << 30},
		SupportedIsolation: []string{"container"}, HandoffModes: []domain.HandoffMode{domain.HandoffJITEphemeral},
		Capabilities: []string{}, Labels: []string{},
		TrustPolicy: "trusted", MaxConcurrency: 4, Status: domain.SystemOnline,
	}); err != nil {
		t.Fatal(err)
	}
	seedBatchEntity(t, spy.batchLoadSpyStore, domain.KindPlatformPolicy, domain.PlatformPolicy{
		ID: polID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		HeartbeatIntervalMs: 5000, AcceptTTLMs: 20000, RunningLeaseTTLMs: 45000,
		DispatchMode: domain.DispatchShadow, DedupePolicy: domain.DedupeNone,
	})
	tid, _ := ids.NewEntityID(domain.KindEventTrigger)
	seedBatchEntity(t, spy.batchLoadSpyStore, domain.KindEventTrigger, domain.EventTrigger{
		ID: tid, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		Name: "int-trg", TenantID: "tenant-a", Enabled: true,
		EventSource: domain.EventTriggerSourceInternalEvent, EventTypes: []string{"job.failed"},
		JobTemplate: domain.ScheduleJobTemplate{
			TenantID: "tenant-a", PoolID: poolID, SourceID: sourceID, ProfileID: profileID,
			Priority: 10, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1,
		},
	})
	return svc, spy, ids, poolID, sourceID, profileID
}

func TestDispatchInternalEventTriggersIsolatesCorruptJobDecodeError(t *testing.T) {
	svc, spy, ids, poolID, sourceID, profileID := seedInternalTriggerTestEnv(t)
	ctx := context.Background()
	now := svc.deps.Clock.Now().UTC()

	goodJob1, _ := ids.NewEntityID(domain.KindJob)
	corruptJob, _ := ids.NewEntityID(domain.KindJob)
	goodJob2, _ := ids.NewEntityID(domain.KindJob)
	for i, jid := range []string{goodJob1, goodJob2} {
		seedBatchEntity(t, spy.batchLoadSpyStore, domain.KindJob, domain.Job{
			ID: jid, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
			TenantID: "tenant-a", PoolID: poolID, SourceID: sourceID, ProfileID: profileID,
			Priority: 10, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1,
			IdempotencyKey: fmt.Sprintf("good-%d", i), State: domain.JobFailed,
		})
	}
	spy.mu.Lock()
	spy.entities[domain.KindJob][corruptJob] = memEntry{rev: 1, payload: []byte("{corrupt-json")}
	spy.mu.Unlock()

	var events []domain.Event
	for _, jid := range []string{goodJob1, corruptJob, goodJob2} {
		evID, _ := ids.NewEntityID(domain.KindEvent)
		events = append(events, domain.Event{
			ID: evID, Type: "attempt.completed", Provenance: domain.EventProvenanceInternal, Shard: 0,
			Data: map[string]any{"job_id": jid, "tenant_id": "tenant-a"},
		})
	}

	outcomes, batchErr := svc.EvaluateInternalEventsBatch(ctx, events)
	if batchErr != nil {
		t.Fatalf("EvaluateInternalEventsBatch: %v", batchErr)
	}
	if len(outcomes) != 3 {
		t.Fatalf("len(outcomes) = %d, want 3", len(outcomes))
	}
	if outcomes[1].Err == nil || !strings.Contains(outcomes[1].Err.Error(), "decode job") {
		t.Fatalf("expected corrupt job decode error on outcomes[1], got %v", outcomes[1].Err)
	}
	admitted := len(outcomes[0].Result.AdmittedJobIDs) + len(outcomes[2].Result.AdmittedJobIDs)
	if outcomes[0].Err != nil || outcomes[2].Err != nil || admitted != 2 {
		t.Fatalf("expected 2 valid events in batch to dispatch despite 1 corrupt job, got outcomes=%+v", outcomes)
	}
}

func TestDispatchInternalEventTriggersRetriesTransientBatchLoadError(t *testing.T) {
	svc, spy, ids, poolID, sourceID, profileID := seedInternalTriggerTestEnv(t)
	ctx := context.Background()
	now := svc.deps.Clock.Now().UTC()

	goodJob, _ := ids.NewEntityID(domain.KindJob)
	seedBatchEntity(t, spy.batchLoadSpyStore, domain.KindJob, domain.Job{
		ID: goodJob, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		TenantID: "tenant-a", PoolID: poolID, SourceID: sourceID, ProfileID: profileID,
		Priority: 10, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1,
		IdempotencyKey: "transient-good", State: domain.JobFailed,
	})
	evID, _ := ids.NewEntityID(domain.KindEvent)
	events := []domain.Event{{
		ID: evID, Type: "attempt.completed", Provenance: domain.EventProvenanceInternal, Shard: 0,
		Data: map[string]any{"job_id": goodJob, "tenant_id": "tenant-a"},
	}}

	transientErr := errors.New("valkey cluster timeout")
	spy.etMu.Lock()
	spy.loadJobsBatchErr = transientErr
	spy.etMu.Unlock()

	outcomes, err := svc.EvaluateInternalEventsBatch(ctx, events)
	if !errors.Is(err, transientErr) || len(outcomes) != 0 {
		t.Fatalf("expected transient batch error with 0 outcomes, got outcomes=%v err=%v", outcomes, err)
	}

	spy.etMu.Lock()
	spy.loadJobsBatchErr = nil
	spy.etMu.Unlock()

	outcomes2, err2 := svc.EvaluateInternalEventsBatch(ctx, events)
	if err2 != nil || len(outcomes2) != 1 || outcomes2[0].Err != nil || len(outcomes2[0].Result.AdmittedJobIDs) != 1 {
		t.Fatalf("expected retry after transient error to admit 1 job, got outcomes=%+v err=%v", outcomes2, err2)
	}
}
