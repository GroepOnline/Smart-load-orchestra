package nodeapi

import (
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func TestReapDrainingSystemLeasesZeroScansWhenIdleAndZeroHGetSysWhenIndexed(t *testing.T) {
	ctx := t.Context()
	env := newNodeTestEnv(t)
	poolID, healthySys := env.createSystem(t, domain.SystemOnline)
	seedBenchmarkOnlineSystems(t, env, poolID, 25)
	seedBusyPoolActiveLeases(t, env, poolID, healthySys, 50)

	if err := env.entities.BackfillControlPlaneSecondaryIndexes(ctx, 256); err != nil {
		t.Fatalf("BackfillControlPlaneSecondaryIndexes: %v", err)
	}
	if _, err := env.entities.BackfillPoolSystemLeases(ctx, poolID, 256); err != nil {
		t.Fatalf("BackfillPoolSystemLeases: %v", err)
	}

	// Warm one tick so readiness flags are cached.
	if total, err := env.svc.reapDrainingSystemLeases(ctx); err != nil || total != 0 {
		t.Fatalf("warm idle reap=(%d, %v), want (0, nil)", total, err)
	}

	var scanCmds, hgetSysCmds, zrangePoolLeasesCmds atomic.Int64
	leasesKey, _ := redisstore.PoolLeasesKey(poolID)
	env.fake.OnCommand = func(args []string) {
		if len(args) == 0 {
			return
		}
		cmd := strings.ToUpper(args[0])
		if cmd == "SCAN" || cmd == "ZSCAN" || cmd == "HSCAN" {
			scanCmds.Add(1)
		}
		if cmd == "HGET" && len(args) >= 3 && args[2] == "sys" {
			hgetSysCmds.Add(1)
		}
		if cmd == "ZRANGE" && len(args) >= 2 && args[1] == leasesKey {
			zrangePoolLeasesCmds.Add(1)
		}
	}

	// 1. Idle tick: zero SCANs, zero HGET sys, zero ZRANGE pool:leases.
	if total, err := env.svc.reapDrainingSystemLeases(ctx); err != nil || total != 0 {
		t.Fatalf("idle reap=(%d, %v), want (0, nil)", total, err)
	}
	if scanCmds.Load() != 0 || hgetSysCmds.Load() != 0 || zrangePoolLeasesCmds.Load() != 0 {
		t.Fatalf("idle tick unexpected reads: scan=%d hgetSys=%d zrangePoolLeases=%d, want all 0",
			scanCmds.Load(), hgetSysCmds.Load(), zrangePoolLeasesCmds.Load())
	}

	// 2. Active drain tick: evicts draining system leases with zero HGET sys and zero ZRANGE pool:leases.
	drainingSys := env.createSystemInPool(t, domain.SystemOnline, poolID)
	pastDeadline := env.clock.Now().Add(-time.Second)
	futureExp := env.clock.Now().Add(time.Hour).UnixMilli()
	seedDrainingSystemLeasesDirect(t, env, poolID, drainingSys, 4, futureExp)
	markBenchmarkSystemDraining(t, env, poolID, drainingSys, pastDeadline)
	if err := env.entities.SyncSystemDrainingIndex(ctx, drainingSys, domain.SystemDraining, &pastDeadline); err != nil {
		t.Fatalf("SyncSystemDrainingIndex: %v", err)
	}

	scanCmds.Store(0)
	hgetSysCmds.Store(0)
	zrangePoolLeasesCmds.Store(0)
	total, err := env.svc.reapDrainingSystemLeases(ctx)
	if err != nil || total != 4 {
		t.Fatalf("active drain reap=(%d, %v), want (4, nil)", total, err)
	}
	if hgetSysCmds.Load() != 0 || zrangePoolLeasesCmds.Load() != 0 {
		t.Fatalf("active drain unexpected reads: hgetSys=%d zrangePoolLeases=%d, want all 0",
			hgetSysCmds.Load(), zrangePoolLeasesCmds.Load())
	}
}

func TestReapDrainingSystemLeasesPrunesStaleDrainingIndexEntries(t *testing.T) {
	ctx := t.Context()
	env := newNodeTestEnv(t)
	poolID, onlineSys := env.createSystem(t, domain.SystemOnline)
	_ = poolID
	if err := env.entities.BackfillControlPlaneSecondaryIndexes(ctx, 256); err != nil {
		t.Fatalf("BackfillControlPlaneSecondaryIndexes: %v", err)
	}

	// Inject stale index entries for an online system and a deleted system.
	pastDeadline := env.clock.Now().Add(-time.Second)
	if err := env.entities.SyncSystemDrainingIndex(ctx, onlineSys, domain.SystemDraining, &pastDeadline); err != nil {
		t.Fatalf("SyncSystemDrainingIndex online: %v", err)
	}
	if err := env.entities.SyncSystemDrainingIndex(ctx, "sys_ghost_deleted", domain.SystemDraining, &pastDeadline); err != nil {
		t.Fatalf("SyncSystemDrainingIndex ghost: %v", err)
	}

	if total, err := env.svc.reapDrainingSystemLeases(ctx); err != nil || total != 0 {
		t.Fatalf("reapDrainingSystemLeases=(%d, %v), want (0, nil)", total, err)
	}
	due, err := env.entities.ListDueDrainingSystemIDs(ctx, env.clock.Now(), 0, 10)
	if err != nil || len(due) != 0 {
		t.Fatalf("stale draining index entries were not pruned: due=%v err=%v", due, err)
	}
}

func TestReapDrainingSystemLeasesPreBackfillRollingUpgradeFallback(t *testing.T) {
	ctx := t.Context()
	env := newNodeTestEnv(t)
	poolID, drainingSys := env.createSystem(t, domain.SystemOnline)

	// Seed lease directly into {pool:<pid>}:leases only (simulating pre-upgrade state before backfill).
	leasesKey, _ := redisstore.PoolLeasesKey(poolID)
	attKey, _ := redisstore.PoolAttemptKey(poolID, "att_legacy_1")
	futureExp := env.clock.Now().Add(time.Hour).UnixMilli()
	env.fake.Mu.Lock()
	env.fake.ZSet(leasesKey)["att_legacy_1"] = futureExp
	h := env.fake.Hash(attKey)
	h["state"] = "offered"
	h["sys"] = drainingSys
	h["job"] = "job_legacy_1"
	h["fence"] = "1"
	h["lease_exp"] = "9999999999999"
	h["revision"] = "1"
	h["capacity_reserved"] = "1"
	env.fake.Mu.Unlock()

	pastDeadline := env.clock.Now().Add(-time.Second)
	markBenchmarkSystemDraining(t, env, poolID, drainingSys, pastDeadline)

	// Neither backfill marker is set: reaper must still discover the draining system and evict its legacy lease.
	total, err := env.svc.reapDrainingSystemLeases(ctx)
	if err != nil || total != 1 {
		t.Fatalf("pre-backfill reapDrainingSystemLeases=(%d, %v), want (1, nil)", total, err)
	}
}
