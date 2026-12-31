package control

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redistest"
)

func TestDispatchAttemptIDForGenerationMonotonicULIDs(t *testing.T) {
	jobID := domain.DeterministicEntityID(domain.KindJob, "monotonic-gen-job")
	prev, err := dispatchAttemptIDForGeneration(jobID, 0)
	if err != nil {
		t.Fatalf("gen 0: %v", err)
	}
	if err := domain.ValidateEntityID(domain.KindAttempt, prev); err != nil {
		t.Fatalf("gen 0 invalid: %v", err)
	}
	for gen := int64(1); gen <= 100; gen++ {
		id, err := dispatchAttemptIDForGeneration(jobID, gen)
		if err != nil {
			t.Fatalf("gen %d: %v", gen, err)
		}
		if err := domain.ValidateEntityID(domain.KindAttempt, id); err != nil {
			t.Fatalf("gen %d invalid %q: %v", gen, id, err)
		}
		again, err := dispatchAttemptIDForGeneration(jobID, gen)
		if err != nil || again != id {
			t.Fatalf("gen %d not deterministic: %q vs %q err=%v", gen, id, again, err)
		}
		if id <= prev {
			t.Fatalf("gen %d not monotonic: %q <= %q", gen, id, prev)
		}
		prev = id
	}
}

func TestTryPreemptForJobRefusesIncompatibleNodesInMixedPool(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	policy := seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	pool, sysSmall, prfSmall, src, _ := seedBasicInfra(t, h)
	seedBacklogRule(t, h, pool.ID, prfSmall.ID, true)

	// Cap sysSmall (1000m CPU, 1GiB RAM) to 1 slot.
	sysSmall.MaxConcurrency = 1
	sysSmall.Resources = domain.Resources{CPUMillis: 1000, MemoryBytes: 1 << 30}
	if _, _, err := h.svc.PutSystem(ctx, sysSmall.ID, MutateOptions{Precondition: Precondition{IfMatch: revMatchPtr(sysSmall.Revision)}}, sysSmall); err != nil {
		t.Fatalf("PutSystem small: %v", err)
	}

	// Dispatch low-priority job onto sysSmall.
	lowJob, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "mixed-low-1", TenantID: "t-low"}, makeTestJob(pool.ID, src.ID, prfSmall.ID, "t-low", 10, "mixed-low-1"))
	if err != nil {
		t.Fatalf("CreateJob low: %v", err)
	}
	lowAttID := dispatchAttemptID(lowJob.ID)

	// Advance past grace window.
	h.clock.Advance(20 * time.Second)

	// High-priority job requiring 4000m CPU cannot run on sysSmall: zero systems eligible -> must NOT preempt.
	prfLarge, _, err := h.svc.CreateExecutionProfile(ctx, MutateOptions{IdempotencyKey: "prf-large"}, domain.ExecutionProfile{
		PreferredIsolationOrder: []string{"moby-rootless"},
		SpecsByIsolation:        map[string]map[string]any{"moby-rootless": {}},
		DefaultResources:        domain.Resources{CPUMillis: 4000, MemoryBytes: 4 << 30},
		TimeoutSec:              60,
		CachePolicy:             "none",
		AllowedSecretRefs:       []string{},
	})
	if err != nil {
		t.Fatalf("CreateExecutionProfile large: %v", err)
	}
	highJob := makeTestJob(pool.ID, src.ID, prfLarge.ID, "t-high", 90, "mixed-high-1")
	highJob.ID = domain.DeterministicEntityID(domain.KindJob, "mixed-high-1")

	preempted, err := h.svc.tryPreemptForJob(ctx, highJob, policy)
	if err != nil {
		t.Fatalf("tryPreemptForJob with zero eligible systems: %v", err)
	}
	if preempted {
		t.Fatal("tryPreemptForJob must not evict victim on incompatible node when zero systems are eligible")
	}
	if _, found, _ := h.store.LoadAttemptPreemption(ctx, pool.ID, lowAttID); found {
		t.Fatal("incompatible victim must not have preemption record")
	}

	// Add a compatible large node (saturated at_capacity) hosting a medium-priority job (priority 20).
	largeReq := sysSmall
	largeReq.ID = ""
	largeReq.Revision = 0
	largeReq.Resources = domain.Resources{CPUMillis: 8000, MemoryBytes: 8 << 30}
	largeReq.MaxConcurrency = 1
	sysLarge, _, err := h.svc.CreateSystem(ctx, MutateOptions{IdempotencyKey: "sys-large"}, largeReq)
	if err != nil {
		t.Fatalf("CreateSystem large: %v", err)
	}
	medJob, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "mixed-med-1", TenantID: "t-med"}, makeTestJob(pool.ID, src.ID, prfLarge.ID, "t-med", 20, "mixed-med-1"))
	if err != nil {
		t.Fatalf("CreateJob med: %v", err)
	}
	medAttID := dispatchAttemptID(medJob.ID)
	setTestSystemLoad(h, pool.ID, sysLarge.ID, 1)

	h.clock.Advance(20 * time.Second)

	// Even though lowJob (prio 10 on sysSmall) has lower priority than medJob (prio 20 on sysLarge),
	// tryPreemptForJob must ignore sysSmall and preempt medJob on compatible sysLarge.
	preempted, err = h.svc.tryPreemptForJob(ctx, highJob, policy)
	if err != nil {
		t.Fatalf("tryPreemptForJob in mixed pool: %v", err)
	}
	if !preempted {
		t.Fatal("expected preemption on compatible saturated system")
	}
	if _, found, _ := h.store.LoadAttemptPreemption(ctx, pool.ID, lowAttID); found {
		t.Fatal("lower-priority victim on incompatible sysSmall must not be evicted")
	}
	if _, found, _ := h.store.LoadAttemptPreemption(ctx, pool.ID, medAttID); !found {
		t.Fatal("expected compatible victim medAttID on sysLarge to be preempted")
	}
}

func TestCommittedAndPostDispatchCancellationTargetLiveGeneration(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolID, sourceID, profileID := newJobFixtureDeps(t, h)

	job := persistJobFixtureForTenant(t, h, poolID, sourceID, profileID, "cancel-gen-live", "t-cancel-gen", domain.JobRunning)
	job.State = domain.JobCancelled
	job.Revision++
	rawJob, err := json.Marshal(job)
	if err != nil {
		t.Fatalf("marshal cancelled job: %v", err)
	}
	if _, err := h.store.Save(ctx, domain.KindJob, rawJob, 1); err != nil {
		t.Fatalf("save cancelled job: %v", err)
	}
	gen0ID := dispatchAttemptID(job.ID)
	gen2ID, err := dispatchAttemptIDForGeneration(job.ID, 2)
	if err != nil {
		t.Fatalf("dispatchAttemptIDForGeneration(2): %v", err)
	}

	h.svc.deps.Entities = &indexedAttemptStore{
		EntityStore: h.store,
		latest:      map[string]string{job.ID: gen2ID},
	}

	// activateCommittedCancellation must cancel gen 2 (via cancellationAttemptID), not gen 0.
	h.svc.activateCommittedCancellation(ctx, job)
	h.store.mu.Lock()
	gen0Cancelled := h.store.poolCancelActive[poolID+":"+gen0ID]
	gen2Cancelled := h.store.poolCancelActive[poolID+":"+gen2ID]
	h.store.mu.Unlock()
	if gen0Cancelled {
		t.Fatalf("activateCommittedCancellation wrongly cancelled generation 0 (%s)", gen0ID)
	}
	if !gen2Cancelled {
		t.Fatalf("activateCommittedCancellation did not cancel generation 2 (%s)", gen2ID)
	}

	// activateCancellationAfterDispatch must cancel the explicitly passed generation 3 attempt ID.
	gen3ID, err := dispatchAttemptIDForGeneration(job.ID, 3)
	if err != nil {
		t.Fatalf("dispatchAttemptIDForGeneration(3): %v", err)
	}
	if err := h.svc.activateCancellationAfterDispatch(ctx, job.ID, gen3ID); err != nil {
		t.Fatalf("activateCancellationAfterDispatch: %v", err)
	}
	h.store.mu.Lock()
	gen3Cancelled := h.store.poolCancelActive[poolID+":"+gen3ID]
	gen0StillUncancelled := !h.store.poolCancelActive[poolID+":"+gen0ID]
	h.store.mu.Unlock()
	if !gen3Cancelled || !gen0StillUncancelled {
		t.Fatalf("activateCancellationAfterDispatch gen3=%v gen0Uncancelled=%v, want true/true", gen3Cancelled, gen0StillUncancelled)
	}
}

func TestLatestJobAttemptIDStatusAndUserCancellationWithRedisStore(t *testing.T) {
	ctx := context.Background()
	specs := make([]redistest.ScriptSpec, 0, len(redisstore.Scripts)+len(redisstore.ControlScripts))
	for _, s := range redisstore.Scripts {
		specs = append(specs, redistest.ScriptSpec{Name: s.Name, SHA: s.SHA})
	}
	for _, s := range redisstore.ControlScripts {
		specs = append(specs, redistest.ScriptSpec{Name: s.Name, SHA: s.SHA})
	}
	srv := redistest.NewServer(t, specs...)
	client := redis.NewClient(&redis.Options{Addr: srv.Addr, Protocol: 2})
	t.Cleanup(func() { _ = client.Close() })

	h := newTestControlHarness(t)
	entities, err := redisstore.NewEntityStore(redisstore.NewStandalonePin(client), h.clock, redisstore.Pin{})
	if err != nil {
		t.Fatalf("NewEntityStore: %v", err)
	}
	h.svc.deps.Entities = entities
	h.svc.deps.Aux = entities

	poolID, err := h.ids.NewEntityID(domain.KindPool)
	if err != nil {
		t.Fatal(err)
	}
	sourceID, err := h.ids.NewEntityID(domain.KindSource)
	if err != nil {
		t.Fatal(err)
	}
	profileID, err := h.ids.NewEntityID(domain.KindExecutionProfile)
	if err != nil {
		t.Fatal(err)
	}
	now := h.clock.Now().UTC()
	jobID := domain.DeterministicEntityID(domain.KindJob, "redis-latest-gen-job")
	job := domain.Job{
		ID: jobID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		TenantID: "t-redis", PoolID: poolID, SourceID: sourceID, ProfileID: profileID,
		Priority: 50, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral,
		EstimatedUnits: 1, IdempotencyKey: "redis-latest-gen-job", State: domain.JobRunning,
	}
	jobRaw, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	if err := entities.Create(ctx, domain.KindJob, jobRaw); err != nil {
		t.Fatalf("create job: %v", err)
	}

	// Create generation 0, 1, and 2 attempts in real AttemptJobIndexKey.
	var lastAttID string
	for gen := int64(0); gen <= 2; gen++ {
		attID, err := dispatchAttemptIDForGeneration(job.ID, gen)
		if err != nil {
			t.Fatalf("gen %d: %v", gen, err)
		}
		att := domain.Attempt{
			ID: attID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
			JobID: job.ID, SystemID: "sys_01ARZ3NDEKTSV4RRFFQ69G5FA1",
			FenceToken: 1, LeaseExpiresAtMs: now.UnixMilli() + 60_000,
			HandoffMode: domain.HandoffJITEphemeral, IsolationClass: "moby-rootless",
			EstimatedUnits: 1, State: domain.AttemptRunning,
		}
		attRaw, err := json.Marshal(att)
		if err != nil {
			t.Fatal(err)
		}
		if err := entities.Create(ctx, domain.KindAttempt, attRaw); err != nil {
			t.Fatalf("create gen %d attempt: %v", gen, err)
		}
		lastAttID = attID
	}

	// Status read (GetJob) must report generation 2 as LatestAttemptID.
	got, _, err := h.svc.GetJob(ctx, job.ID)
	if err != nil {
		t.Fatalf("GetJob: %v", err)
	}
	if got.LatestAttemptID == nil || *got.LatestAttemptID != lastAttID {
		t.Fatalf("GetJob LatestAttemptID=%v, want %q", got.LatestAttemptID, lastAttID)
	}

	// User cancellation via PutJob must activate cancellation on generation 2.
	cancelled := job
	cancelled.State = domain.JobCancelled
	if _, _, err := h.svc.PutJob(ctx, job.ID, MutateOptions{Precondition: Precondition{IfMatch: revMatchPtr(job.Revision)}}, cancelled); err != nil {
		t.Fatalf("PutJob cancel: %v", err)
	}
	h.store.mu.Lock()
	cancelledGen2 := h.store.poolCancelActive[poolID+":"+lastAttID]
	cancelledGen0 := h.store.poolCancelActive[poolID+":"+dispatchAttemptID(job.ID)]
	h.store.mu.Unlock()
	if !cancelledGen2 || cancelledGen0 {
		t.Fatalf("user cancellation gen2=%v gen0=%v, want true/false", cancelledGen2, cancelledGen0)
	}
}
