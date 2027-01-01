package redisstore

import (
	"strconv"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type drainTestClock struct {
	now time.Time
}

func (c *drainTestClock) Now() time.Time { return c.now }

func TestReapDrainingSystemLeasesFencesActiveAndSettlesOffered(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	fake := newFakeServer(t)
	client := redis.NewClient(&redis.Options{Addr: fake.Addr})
	t.Cleanup(func() { _ = client.Close() })
	clk := &drainTestClock{now: time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)}
	store, err := NewStore(NewStandalonePin(client), clk)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	poolID := "pool_drain_1"
	sysID := "sys_drain_1"
	otherSysID := "sys_other_1"

	seedSys := func(id string, status domain.SystemStatus) {
		k, err := PoolSystemKey(poolID, id)
		if err != nil {
			t.Fatalf("PoolSystemKey: %v", err)
		}
		fake.Mu.Lock()
		h := fake.Hash(k)
		h["status"] = string(status)
		h["max_concurrency"] = "4"
		h["capacity_cpu_millis"] = "4000"
		h["capacity_memory_bytes"] = "4096"
		h["hm:jit_ephemeral"] = "1"
		h["iso:moby-rootless"] = "1"
		h["inflight"] = "0"
		fake.Mu.Unlock()
	}
	seedSys(sysID, domain.SystemOnline)
	seedSys(otherSysID, domain.SystemOnline)

	// Offer and claim att_running on sys_drain_1.
	if _, err := store.OfferAttempt(ctx, OfferAttemptInput{
		PoolID: poolID, SystemID: sysID, AttemptID: "att_running", JobID: "job_running",
		BudgetID: "bud_1", HandoffMode: domain.HandoffJITEphemeral, Isolation: "moby-rootless",
		EstimatedUnits: 1, Resources: domain.Resources{CPUMillis: 500, MemoryBytes: 512},
		AcceptTTL: 30 * time.Second,
	}, Pin{}); err != nil {
		t.Fatalf("OfferAttempt(running): %v", err)
	}
	oldFence, _, err := store.ClaimAttemptWithRecoveryAt(ctx, poolID, sysID, "att_running", clk.now.Add(time.Minute).UnixMilli(), "claim-1", Pin{})
	if err != nil {
		t.Fatalf("ClaimAttemptWithRecoveryAt: %v", err)
	}

	// Offer att_offered and att_offered_cancel on sys_drain_1.
	if _, err := store.OfferAttempt(ctx, OfferAttemptInput{
		PoolID: poolID, SystemID: sysID, AttemptID: "att_offered", JobID: "job_offered",
		BudgetID: "bud_1", HandoffMode: domain.HandoffJITEphemeral, Isolation: "moby-rootless",
		EstimatedUnits: 1, Resources: domain.Resources{CPUMillis: 500, MemoryBytes: 512},
		AcceptTTL: 30 * time.Second,
	}, Pin{}); err != nil {
		t.Fatalf("OfferAttempt(offered): %v", err)
	}
	if _, err := store.OfferAttempt(ctx, OfferAttemptInput{
		PoolID: poolID, SystemID: sysID, AttemptID: "att_offered_cancel", JobID: "job_offered_cancel",
		BudgetID: "bud_1", HandoffMode: domain.HandoffJITEphemeral, Isolation: "moby-rootless",
		EstimatedUnits: 1, Resources: domain.Resources{CPUMillis: 500, MemoryBytes: 512},
		AcceptTTL: 30 * time.Second,
	}, Pin{}); err != nil {
		t.Fatalf("OfferAttempt(offered_cancel): %v", err)
	}
	attOffCancelKey, _ := PoolAttemptKey(poolID, "att_offered_cancel")
	fake.Mu.Lock()
	fake.Hash(attOffCancelKey)["cancel_requested"] = "1"
	fake.Mu.Unlock()

	// Offer and claim att_other on otherSysID to verify isolation.
	if _, err := store.OfferAttempt(ctx, OfferAttemptInput{
		PoolID: poolID, SystemID: otherSysID, AttemptID: "att_other", JobID: "job_other",
		BudgetID: "bud_1", HandoffMode: domain.HandoffJITEphemeral, Isolation: "moby-rootless",
		EstimatedUnits: 1, Resources: domain.Resources{CPUMillis: 500, MemoryBytes: 512},
		AcceptTTL: 30 * time.Second,
	}, Pin{}); err != nil {
		t.Fatalf("OfferAttempt(other): %v", err)
	}
	if _, _, err := store.ClaimAttemptWithRecoveryAt(ctx, poolID, otherSysID, "att_other", clk.now.Add(time.Minute).UnixMilli(), "claim-other", Pin{}); err != nil {
		t.Fatalf("ClaimAttemptWithRecoveryAt(other): %v", err)
	}

	// Must fail closed (no-op, 0 reaped) while system is still online.
	if got, err := store.ReapDrainingSystemLeases(ctx, poolID, sysID, 100, Pin{}); err != nil || len(got) != 0 {
		t.Fatalf("ReapDrainingSystemLeases(online) got=%v err=%v; want empty slice and nil err", got, err)
	}

	// Transition sys_drain_1 to draining.
	sysKey, _ := PoolSystemKey(poolID, sysID)
	fake.Mu.Lock()
	fake.Hash(sysKey)["status"] = string(domain.SystemDraining)
	fake.Mu.Unlock()

	reaped, err := store.ReapDrainingSystemLeases(ctx, poolID, sysID, 100, Pin{})
	if err != nil {
		t.Fatalf("ReapDrainingSystemLeases(draining): %v", err)
	}
	if len(reaped) != 3 {
		t.Fatalf("reaped=%v; want 3 attempts", reaped)
	}

	attRunKey, _ := PoolAttemptKey(poolID, "att_running")
	ctrKey := "{pool:" + poolID + "}:ctr"
	fake.Mu.Lock()
	runHash := fake.DB[attRunKey]
	offHash := fake.DB["{pool:"+poolID+"}:att:att_offered"]
	offCancelHash := fake.DB[attOffCancelKey]
	otherHash := fake.DB["{pool:"+poolID+"}:att:att_other"]
	ctrHash := fake.DB[ctrKey]
	fake.Mu.Unlock()

	if runHash["state"] != string(domain.AttemptReconciling) || runHash["drain_reaped"] != "1" {
		t.Fatalf("att_running state=%q drain_reaped=%q; want reconciling/1", runHash["state"], runHash["drain_reaped"])
	}
	newFence, _ := strconv.ParseInt(runHash["fence"], 10, 64)
	if newFence <= oldFence {
		t.Fatalf("att_running fence=%d; want > %d", newFence, oldFence)
	}
	if runHash["budget_action"] != "release" || runHash["capacity_reserved"] != "" {
		t.Fatalf("att_running budget_action=%q capacity_reserved=%q; want release/empty", runHash["budget_action"], runHash["capacity_reserved"])
	}
	if offHash["state"] != string(domain.AttemptCancelled) || offHash["outcome_class"] != string(domain.OutcomeClassEvicted) {
		t.Fatalf("att_offered state=%q outcome_class=%q; want cancelled/evicted", offHash["state"], offHash["outcome_class"])
	}
	if offCancelHash["state"] != string(domain.AttemptCancelled) || offCancelHash["outcome_class"] != string(domain.OutcomeClassCancelled) {
		t.Fatalf("att_offered_cancel state=%q outcome_class=%q; want cancelled/cancelled", offCancelHash["state"], offCancelHash["outcome_class"])
	}
	if otherHash["state"] != string(domain.AttemptClaimed) {
		t.Fatalf("att_other state=%q; want claimed (untouched)", otherHash["state"])
	}
	if ctrHash["inflight"] != "1" {
		t.Fatalf("pool ctr inflight=%q; want 1 (only att_other)", ctrHash["inflight"])
	}

	// Old fence token must be rejected on RenewLeaseAt.
	if _, err := store.RenewLeaseAt(ctx, poolID, sysID, "att_running", oldFence, clk.now.Add(2*time.Minute).UnixMilli(), Pin{}); err == nil {
		t.Fatal("RenewLeaseAt with old fence token succeeded; want conflict/fence error")
	}
}
