package redisstore

import (
	"context"
	"testing"
	"time"
)

func TestPoolBacklogKeysShareSingleSlot(t *testing.T) {
	k1, err := PoolBacklogKey("pool-alpha")
	if err != nil {
		t.Fatalf("PoolBacklogKey: %v", err)
	}
	k2, err := PoolBacklogEnqueuedKey("pool-alpha")
	if err != nil {
		t.Fatalf("PoolBacklogEnqueuedKey: %v", err)
	}
	k3, err := PoolBacklogTenantsKey("pool-alpha")
	if err != nil {
		t.Fatalf("PoolBacklogTenantsKey: %v", err)
	}
	k4, err := PoolBacklogTenantKey("pool-alpha", "tenant-a")
	if err != nil {
		t.Fatalf("PoolBacklogTenantKey: %v", err)
	}
	k5, err := PoolBacklogPreemptKey("pool-alpha")
	if err != nil {
		t.Fatalf("PoolBacklogPreemptKey: %v", err)
	}
	if err := AssertSameSlot([]string{k1, k2, k3, k4, k5}); err != nil {
		t.Fatalf("backlog keys must share a single Valkey slot: %v", err)
	}
}

func TestPoolBacklogEnqueueListRemoveAndWake(t *testing.T) {
	env := newControlTestEnv(t, 4)
	es := env.entities
	ctx := context.Background()

	added, err := es.EnqueuePoolBacklog(ctx, "pool-1", "job-low", "tenant-a", 10, false)
	if err != nil || !added {
		t.Fatalf("EnqueuePoolBacklog(job-low): added=%v err=%v", added, err)
	}
	env.clock.Advance(500 * time.Millisecond)
	added, err = es.EnqueuePoolBacklog(ctx, "pool-1", "job-high", "tenant-a", 50, false)
	if err != nil || !added {
		t.Fatalf("EnqueuePoolBacklog(job-high): added=%v err=%v", added, err)
	}
	env.clock.Advance(500 * time.Millisecond)
	added, err = es.EnqueuePoolBacklog(ctx, "pool-1", "job-victim", "tenant-a", 50, true)
	if err != nil || !added {
		t.Fatalf("EnqueuePoolBacklog(job-victim): added=%v err=%v", added, err)
	}
	// Duplicate enqueue is idempotent and returns added=false.
	added, err = es.EnqueuePoolBacklog(ctx, "pool-1", "job-victim", "tenant-a", 50, true)
	if err != nil || added {
		t.Fatalf("duplicate EnqueuePoolBacklog: added=%v err=%v", added, err)
	}
	// Quiet tenant B has a single queued job.
	added, err = es.EnqueuePoolBacklog(ctx, "pool-1", "job-b1", "tenant-b", 20, false)
	if err != nil || !added {
		t.Fatalf("EnqueuePoolBacklog(job-b1): added=%v err=%v", added, err)
	}

	// Per-tenant limit=2 guarantees tenant-b is represented alongside tenant-a.
	cands, err := es.ListPoolBacklogCandidates(ctx, "pool-1", 2, 10)
	if err != nil {
		t.Fatalf("ListPoolBacklogCandidates: %v", err)
	}
	if len(cands) != 3 {
		t.Fatalf("len(cands)=%d, want 3: %+v", len(cands), cands)
	}
	if cands[0].JobID != "job-victim" || !cands[0].FrontOfTier {
		t.Fatalf("first tenant-a candidate = %+v, want front-of-tier job-victim", cands[0])
	}
	if cands[1].JobID != "job-high" {
		t.Fatalf("second tenant-a candidate = %+v, want job-high", cands[1])
	}
	if cands[2].JobID != "job-b1" || cands[2].TenantID != "tenant-b" {
		t.Fatalf("tenant-b candidate = %+v, want job-b1", cands[2])
	}

	activePools, err := es.ListActiveBacklogPools(ctx, 10)
	if err != nil || len(activePools) != 1 || activePools[0] != "pool-1" {
		t.Fatalf("ListActiveBacklogPools = %v, err=%v", activePools, err)
	}

	if err := es.SignalPoolCapacityWake(ctx, "pool-1"); err != nil {
		t.Fatalf("SignalPoolCapacityWake: %v", err)
	}
	woken, err := es.PopPoolCapacityWakes(ctx, 10)
	if err != nil || len(woken) != 1 || woken[0] != "pool-1" {
		t.Fatalf("PopPoolCapacityWakes = %v, err=%v", woken, err)
	}
	woken2, err := es.PopPoolCapacityWakes(ctx, 10)
	if err != nil || len(woken2) != 0 {
		t.Fatalf("second PopPoolCapacityWakes = %v, err=%v", woken2, err)
	}

	for _, pair := range [][2]string{
		{"job-low", "tenant-a"},
		{"job-high", "tenant-a"},
		{"job-victim", "tenant-a"},
		{"job-b1", "tenant-b"},
	} {
		removed, err := es.RemovePoolBacklog(ctx, "pool-1", pair[0], pair[1])
		if err != nil || !removed {
			t.Fatalf("RemovePoolBacklog(%s): removed=%v err=%v", pair[0], removed, err)
		}
	}
	if err := es.ClearActiveBacklogPoolIfEmpty(ctx, "pool-1"); err != nil {
		t.Fatalf("ClearActiveBacklogPoolIfEmpty: %v", err)
	}
	activePools, err = es.ListActiveBacklogPools(ctx, 10)
	if err != nil || len(activePools) != 0 {
		t.Fatalf("ListActiveBacklogPools after clear = %v, err=%v", activePools, err)
	}
}

func TestPoolBacklogPreemptionMetadataLifecycle(t *testing.T) {
	env := newControlTestEnv(t, 4)
	es := env.entities
	ctx := context.Background()

	rec := PreemptionRecord{
		AttemptID:      "att-1",
		JobID:          "job-1",
		PreemptorJobID: "job-high",
		NextGeneration: 1,
		PreemptCount:   1,
		RequestedAtMs:  1000,
	}
	created, err := es.RecordAttemptPreemption(ctx, "pool-1", "att-1", rec)
	if err != nil || !created {
		t.Fatalf("RecordAttemptPreemption: created=%v err=%v", created, err)
	}
	// Second concurrent preemption on the same attempt is rejected via HSETNX.
	dup, err := es.RecordAttemptPreemption(ctx, "pool-1", "att-1", rec)
	if err != nil || dup {
		t.Fatalf("duplicate RecordAttemptPreemption: dup=%v err=%v", dup, err)
	}

	loaded, found, err := es.LoadAttemptPreemption(ctx, "pool-1", "att-1")
	if err != nil || !found || loaded.PreemptorJobID != "job-high" || loaded.NextGeneration != 1 {
		t.Fatalf("LoadAttemptPreemption: loaded=%+v found=%v err=%v", loaded, found, err)
	}

	if err := es.CompleteAttemptPreemption(ctx, "pool-1", "att-1", "job-1", 1, 1); err != nil {
		t.Fatalf("CompleteAttemptPreemption: %v", err)
	}
	_, found, err = es.LoadAttemptPreemption(ctx, "pool-1", "att-1")
	if err != nil || found {
		t.Fatalf("LoadAttemptPreemption after complete: found=%v err=%v", found, err)
	}
	st, err := es.LoadJobBacklogState(ctx, "pool-1", "job-1")
	if err != nil {
		t.Fatalf("LoadJobBacklogState: %v", err)
	}
	if st.AttemptGeneration != 1 || st.PreemptionCount != 1 || !st.FrontOfTier {
		t.Fatalf("LoadJobBacklogState = %+v, want gen=1 count=1 front=true", st)
	}
}
