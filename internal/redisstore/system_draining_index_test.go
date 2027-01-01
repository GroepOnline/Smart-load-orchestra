package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestSystemDrainingAndPerSystemLeaseKeysSameSlot(t *testing.T) {
	t.Parallel()
	sysIdx, err := EntityIndexKey(domain.KindSystem)
	if err != nil {
		t.Fatal(err)
	}
	sysEnt, err := EntitySlotKey(domain.KindSystem, "sys_01J00000000000000000000001")
	if err != nil {
		t.Fatal(err)
	}
	if err := AssertSameSlot([]string{
		sysIdx,
		sysEnt,
		SystemDrainingIndexKey(),
		SystemDrainingIndexBackfillCompleteKey(),
	}); err != nil {
		t.Fatalf("system draining index keys cross slots: %v", err)
	}

	poolBase, err := PoolBase("pool_1")
	if err != nil {
		t.Fatal(err)
	}
	poolLeases, err := PoolLeasesKey("pool_1")
	if err != nil {
		t.Fatal(err)
	}
	sysLeases, err := PoolSystemLeasesKey("pool_1", "sys_1")
	if err != nil {
		t.Fatal(err)
	}
	sysLeasesDone, err := PoolSystemLeasesBackfillCompleteKey("pool_1")
	if err != nil {
		t.Fatal(err)
	}
	if err := AssertSameSlot([]string{poolBase, poolLeases, sysLeases, sysLeasesDone}); err != nil {
		t.Fatalf("pool system leases keys cross slots: %v", err)
	}
	for _, bad := range []string{"", "bad{id}", "bad}id"} {
		if _, err := PoolSystemLeasesKey(bad, "sys_1"); !errors.Is(err, ErrKey) {
			t.Fatalf("PoolSystemLeasesKey(%q, sys_1) err=%v, want ErrKey", bad, err)
		}
		if _, err := PoolSystemLeasesKey("pool_1", bad); !errors.Is(err, ErrKey) {
			t.Fatalf("PoolSystemLeasesKey(pool_1, %q) err=%v, want ErrKey", bad, err)
		}
		if _, err := PoolSystemLeasesBackfillCompleteKey(bad); !errors.Is(err, ErrKey) {
			t.Fatalf("PoolSystemLeasesBackfillCompleteKey(%q) err=%v, want ErrKey", bad, err)
		}
	}
}

func makeDrainingTestSystem(t *testing.T, id, poolID string, status domain.SystemStatus, deadline *time.Time) json.RawMessage {
	t.Helper()
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	sys := domain.System{
		ID:              id,
		SchemaVersion:   domain.SchemaV1,
		Revision:        1,
		CreatedAt:       now,
		UpdatedAt:       now,
		AdapterTypeID:   "adt_01J00000000000000000000001",
		PoolID:          poolID,
		Tier:            1,
		Status:          status,
		DrainDeadlineAt: deadline,
		Resources:       domain.Resources{CPUMillis: 4000, MemoryBytes: 4096},
	}
	raw, err := json.Marshal(sys)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestSystemDrainingIndexTransitionsEscalationResumeDeleteAndPrune(t *testing.T) {
	t.Parallel()
	env := newControlTestEnv(t, 1)
	ctx := context.Background()

	baseNow := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	t1 := baseNow.Add(-10 * time.Second)
	t2 := baseNow.Add(30 * time.Second)
	tEscalated := baseNow.Add(-5 * time.Second)
	poolID := "pool_01J00000000000000000000001"
	sys1 := "sys_01J00000000000000000000001"
	sys2 := "sys_01J00000000000000000000002"
	sysGhost := "sys_01J00000000000000000000099"

	if err := env.entities.Create(ctx, domain.KindSystem, makeDrainingTestSystem(t, sys1, poolID, domain.SystemDraining, &t1)); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindSystem, makeDrainingTestSystem(t, sys2, poolID, domain.SystemDraining, &t2)); err != nil {
		t.Fatal(err)
	}

	// Sync drain transitions.
	if err := env.entities.SyncSystemDrainingIndex(ctx, sys1, domain.SystemDraining, &t1); err != nil {
		t.Fatalf("SyncSystemDrainingIndex(sys1): %v", err)
	}
	if err := env.entities.SyncSystemDrainingIndex(ctx, sys2, domain.SystemDraining, &t2); err != nil {
		t.Fatalf("SyncSystemDrainingIndex(sys2): %v", err)
	}
	due, err := env.entities.ListDueDrainingSystemIDs(ctx, baseNow, 0, 10)
	if err != nil || !slices.Equal(due, []string{sys1}) {
		t.Fatalf("due=%v err=%v, want [%s]", due, err, sys1)
	}

	// Deadline escalation on sys2 moves it into due window.
	if err := env.entities.SyncSystemDrainingIndex(ctx, sys2, domain.SystemDraining, &tEscalated); err != nil {
		t.Fatalf("SyncSystemDrainingIndex(sys2 escalate): %v", err)
	}
	due, err = env.entities.ListDueDrainingSystemIDs(ctx, baseNow, 0, 10)
	if err != nil || !slices.Equal(due, []string{sys1, sys2}) {
		t.Fatalf("after escalation due=%v err=%v, want [%s %s]", due, err, sys1, sys2)
	}

	// Resume / recover clears sys1 from index.
	if err := env.entities.SyncSystemDrainingIndex(ctx, sys1, domain.SystemOnline, nil); err != nil {
		t.Fatalf("SyncSystemDrainingIndex(sys1 online): %v", err)
	}
	due, err = env.entities.ListDueDrainingSystemIDs(ctx, baseNow, 0, 10)
	if err != nil || !slices.Equal(due, []string{sys2}) {
		t.Fatalf("after resume due=%v err=%v, want [%s]", due, err, sys2)
	}

	// System deletion clears sys2 from index.
	if err := env.entities.SyncSystemDrainingIndex(ctx, sys2, domain.SystemDecommissioned, nil); err != nil {
		t.Fatalf("SyncSystemDrainingIndex(sys2 delete): %v", err)
	}
	due, err = env.entities.ListDueDrainingSystemIDs(ctx, baseNow, 0, 10)
	if err != nil || len(due) != 0 {
		t.Fatalf("after delete due=%v err=%v, want empty", due, err)
	}

	// Atomic prune removes missing/non-draining entries while preserving live draining entries.
	if err := env.entities.SyncSystemDrainingIndex(ctx, sys1, domain.SystemDraining, &t1); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.SyncSystemDrainingIndex(ctx, sysGhost, domain.SystemDraining, &t1); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.PruneSystemDrainingIDs(ctx, sys1, sysGhost); err != nil {
		t.Fatalf("PruneSystemDrainingIDs: %v", err)
	}
	due, err = env.entities.ListDueDrainingSystemIDs(ctx, baseNow, 0, 10)
	if err != nil || !slices.Equal(due, []string{sys1}) {
		t.Fatalf("after prune due=%v err=%v, want [%s]", due, err, sys1)
	}

	// Input validation.
	if err := env.entities.SyncSystemDrainingIndex(ctx, "bad{id}", domain.SystemDraining, &t1); !errors.Is(err, ErrBadInput) {
		t.Fatalf("SyncSystemDrainingIndex(bad) err=%v, want ErrBadInput", err)
	}
	if _, err := env.entities.ListDueDrainingSystemIDs(ctx, baseNow, -1, 10); !errors.Is(err, ErrBadInput) {
		t.Fatalf("ListDueDrainingSystemIDs(offset=-1) err=%v, want ErrBadInput", err)
	}
	if _, err := env.entities.ListDueDrainingSystemIDs(ctx, baseNow, 0, 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("ListDueDrainingSystemIDs(limit=0) err=%v, want ErrBadInput", err)
	}
}

func TestBackfillSystemDrainingIndexAndPoolSystemLeasesIdempotent(t *testing.T) {
	t.Parallel()
	env := newControlTestEnv(t, 1)
	ctx := context.Background()

	baseNow := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	past := baseNow.Add(-5 * time.Second)
	poolID := "pool_01J00000000000000000000010"
	sysOnline := "sys_01J00000000000000000000011"
	sysDraining := "sys_01J00000000000000000000012"

	poolRaw, _ := json.Marshal(domain.Pool{
		ID: poolID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: baseNow, UpdatedAt: baseNow,
		Name: "p-backfill", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
	})
	if err := env.entities.Create(ctx, domain.KindPool, poolRaw); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindSystem, makeDrainingTestSystem(t, sysOnline, poolID, domain.SystemOnline, nil)); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindSystem, makeDrainingTestSystem(t, sysDraining, poolID, domain.SystemDraining, &past)); err != nil {
		t.Fatal(err)
	}

	// Seed a legacy lease in {pool:<pid>}:leases without {pool:<pid>}:sys:<sid>:leases.
	leasesKey, _ := PoolLeasesKey(poolID)
	attKey, _ := PoolAttemptKey(poolID, "att_legacy_1")
	expMs := baseNow.Add(time.Minute).UnixMilli()
	env.fake.Mu.Lock()
	env.fake.ZSet(leasesKey)["att_legacy_1"] = expMs
	env.fake.Hash(attKey)["sys"] = sysDraining
	env.fake.Hash(attKey)["state"] = "running"
	env.fake.Mu.Unlock()

	if done, err := env.entities.SystemDrainingIndexBackfillCompleted(ctx); err != nil || done {
		t.Fatalf("before backfill completed=(%v, %v), want (false, nil)", done, err)
	}

	drainingReport, err := env.entities.BackfillSystemDrainingIndex(ctx, 1)
	if err != nil {
		t.Fatalf("BackfillSystemDrainingIndex: %v", err)
	}
	if drainingReport.ScannedSystems != 2 || drainingReport.IndexedSystems != 1 || drainingReport.AlreadyCompleted {
		t.Fatalf("drainingReport=%+v, want scanned=2 indexed=1", drainingReport)
	}
	secondDraining, err := env.entities.BackfillSystemDrainingIndex(ctx, 10)
	if err != nil || !secondDraining.AlreadyCompleted {
		t.Fatalf("second BackfillSystemDrainingIndex=(%+v, %v), want AlreadyCompleted=true", secondDraining, err)
	}
	if done, err := env.entities.SystemDrainingIndexBackfillCompleted(ctx); err != nil || !done {
		t.Fatalf("after backfill completed=(%v, %v), want (true, nil)", done, err)
	}

	leasesReport, err := env.entities.BackfillPoolSystemLeasesIndexes(ctx, 10)
	if err != nil {
		t.Fatalf("BackfillPoolSystemLeasesIndexes: %v", err)
	}
	if leasesReport.ScannedPools != 1 || leasesReport.BackfilledPools != 1 || leasesReport.IndexedLeases != 1 || leasesReport.AlreadyCompleted {
		t.Fatalf("leasesReport=%+v, want 1 pool / 1 lease indexed", leasesReport)
	}
	sysLeasesKey, _ := PoolSystemLeasesKey(poolID, sysDraining)
	env.fake.Mu.Lock()
	gotExp, ok := env.fake.ZSets[sysLeasesKey]["att_legacy_1"]
	env.fake.Mu.Unlock()
	if !ok || gotExp != expMs {
		t.Fatalf("backfilled sys lease=(%v, %d), want (true, %d)", ok, gotExp, expMs)
	}
	secondLeases, err := env.entities.BackfillPoolSystemLeasesIndexes(ctx, 10)
	if err != nil || !secondLeases.AlreadyCompleted {
		t.Fatalf("second BackfillPoolSystemLeasesIndexes=(%+v, %v), want AlreadyCompleted=true", secondLeases, err)
	}
}

func TestPerSystemLeasesIndexLifecycleAcrossAllScripts(t *testing.T) {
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

	poolID, sysID := "pool_life_1", "sys_life_1"
	sysKey, _ := PoolSystemKey(poolID, sysID)
	sysLeasesKey, _ := PoolSystemLeasesKey(poolID, sysID)
	fake.Mu.Lock()
	h := fake.Hash(sysKey)
	h["status"] = string(domain.SystemOnline)
	h["max_concurrency"] = "8"
	h["capacity_cpu_millis"] = "8000"
	h["capacity_memory_bytes"] = "8192"
	h["hm:jit_ephemeral"] = "1"
	h["iso:moby-rootless"] = "1"
	fake.Mu.Unlock()

	hasSysLease := func(aid string) (int64, bool) {
		fake.Mu.Lock()
		defer fake.Mu.Unlock()
		v, ok := fake.ZSets[sysLeasesKey][aid]
		return v, ok
	}

	offer := func(aid, jid string) {
		t.Helper()
		if _, err := store.OfferAttempt(ctx, OfferAttemptInput{
			PoolID: poolID, SystemID: sysID, AttemptID: aid, JobID: jid,
			HandoffMode: domain.HandoffJITEphemeral, Isolation: "moby-rootless",
			EstimatedUnits: 1, Resources: domain.Resources{CPUMillis: 500, MemoryBytes: 512},
			AcceptTTL: 10 * time.Second,
		}, Pin{}); err != nil {
			t.Fatalf("OfferAttempt(%s): %v", aid, err)
		}
	}

	// 1. Offer adds -> Claim preserves/updates -> Renew preserves/updates -> Complete removes.
	offer("att_complete", "job_complete")
	if _, ok := hasSysLease("att_complete"); !ok {
		t.Fatal("offer did not add att_complete to per-system lease index")
	}
	claimExp := clk.now.Add(30 * time.Second).UnixMilli()
	fence, _, err := store.ClaimAttemptWithRecoveryAt(ctx, poolID, sysID, "att_complete", claimExp, "c1", Pin{})
	if err != nil {
		t.Fatalf("ClaimAttempt: %v", err)
	}
	if gotExp, ok := hasSysLease("att_complete"); !ok || gotExp != claimExp {
		t.Fatalf("after claim sys lease=(%d, %v), want (%d, true)", gotExp, ok, claimExp)
	}
	renewExp := clk.now.Add(60 * time.Second).UnixMilli()
	if _, err := store.RenewLeaseAt(ctx, poolID, sysID, "att_complete", fence, renewExp, Pin{}); err != nil {
		t.Fatalf("RenewLeaseAt: %v", err)
	}
	if gotExp, ok := hasSysLease("att_complete"); !ok || gotExp != renewExp {
		t.Fatalf("after renew sys lease=(%d, %v), want (%d, true)", gotExp, ok, renewExp)
	}
	if err := store.CompleteAttemptWithLegacyBudgetEvidence(ctx, poolID, sysID, "att_complete", fence, OutcomeSucceeded, domain.OutcomeClassPassed, "", "", 1, nil, nil, "", Pin{}); err != nil {
		t.Fatalf("CompleteAttempt: %v", err)
	}
	if _, ok := hasSysLease("att_complete"); ok {
		t.Fatal("complete did not remove att_complete from per-system lease index")
	}

	// 2. Cancel offered attempt removes.
	offer("att_cancel", "job_cancel")
	if _, ok := hasSysLease("att_cancel"); !ok {
		t.Fatal("offer did not add att_cancel")
	}
	if st, err := store.CancelOfferedAttempt(ctx, poolID, sysID, "att_cancel", "job_cancel", Pin{}); err != nil || st != "cancelled" {
		t.Fatalf("CancelOfferedAttempt=(%q, %v), want cancelled", st, err)
	}
	if _, ok := hasSysLease("att_cancel"); ok {
		t.Fatal("cancel did not remove att_cancel from per-system lease index")
	}

	// 3. Expiry reap removes.
	offer("att_expire", "job_expire")
	clk.now = clk.now.Add(20 * time.Second)
	reaped, err := store.ReapExpiredLeases(ctx, poolID, 10, Pin{})
	if err != nil || !slices.Equal(reaped, []string{"att_expire"}) {
		t.Fatalf("ReapExpiredLeases=(%v, %v), want [att_expire]", reaped, err)
	}
	if _, ok := hasSysLease("att_expire"); ok {
		t.Fatal("expiry reap did not remove att_expire from per-system lease index")
	}

	// 4. Drain reap removes live lease and prunes stale member from per-system lease index.
	offer("att_drain", "job_drain")
	completeKey, _ := PoolSystemLeasesBackfillCompleteKey(poolID)
	if err := client.Set(ctx, completeKey, poolIndexBackfillMarkerVersion, 0).Err(); err != nil {
		t.Fatalf("Set completeKey: %v", err)
	}
	fake.Mu.Lock()
	fake.ZSet(sysLeasesKey)["att_stale_gone"] = clk.now.UnixMilli()
	fake.Hash(sysKey)["status"] = string(domain.SystemDraining)
	var hgetSysCount int
	fake.OnCommand = func(args []string) {
		if len(args) >= 3 && strings.EqualFold(args[0], "HGET") && args[2] == "sys" {
			hgetSysCount++
		}
	}
	fake.Mu.Unlock()

	drainReaped, err := store.ReapDrainingSystemLeases(ctx, poolID, sysID, 32, Pin{})
	if err != nil || !slices.Equal(drainReaped, []string{"att_drain"}) {
		t.Fatalf("ReapDrainingSystemLeases=(%v, %v), want [att_drain]", drainReaped, err)
	}
	if hgetSysCount != 0 {
		t.Fatalf("HGET sys count=%d during indexed drain reap, want 0", hgetSysCount)
	}
	if _, ok := hasSysLease("att_drain"); ok {
		t.Fatal("drain reap did not remove att_drain from per-system lease index")
	}
	if _, ok := hasSysLease("att_stale_gone"); ok {
		t.Fatal("drain reap did not prune stale att_stale_gone from per-system lease index")
	}
	assertCachedDrainReapAndValidation(t, fake, store, poolID, sysID, sysKey, offer)
}

func assertCachedDrainReapAndValidation(
	t *testing.T,
	fake *fakeServer,
	store *Store,
	poolID, sysID, sysKey string,
	offer func(aid, jid string),
) {
	t.Helper()
	ctx := t.Context()
	fake.Mu.Lock()
	fake.Hash(sysKey)["status"] = string(domain.SystemOnline)
	fake.Mu.Unlock()
	offer("att_drain_cached", "job_drain_cached")
	fake.Mu.Lock()
	fake.Hash(sysKey)["status"] = string(domain.SystemDraining)
	fake.Mu.Unlock()
	cachedReaped, err := store.ReapDrainingSystemLeases(ctx, poolID, sysID, 32, Pin{})
	if err != nil || !slices.Equal(cachedReaped, []string{"att_drain_cached"}) {
		t.Fatalf("cached ReapDrainingSystemLeases=(%v, %v), want [att_drain_cached]", cachedReaped, err)
	}
	emptyReaped, err := store.ReapDrainingSystemLeases(ctx, poolID, sysID, 32, Pin{})
	if err != nil || len(emptyReaped) != 0 {
		t.Fatalf("empty cached ReapDrainingSystemLeases=(%v, %v), want []", emptyReaped, err)
	}
	if _, err := store.ReapDrainingSystemLeases(ctx, poolID, sysID, 0, Pin{}); !errors.Is(err, ErrBadInput) {
		t.Fatalf("ReapDrainingSystemLeases(batch=0) err=%v, want ErrBadInput", err)
	}
	if _, err := store.ReapDrainingSystemLeases(ctx, "bad{pool}", sysID, 1, Pin{}); !errors.Is(err, ErrKey) {
		t.Fatalf("ReapDrainingSystemLeases(bad pool) err=%v, want ErrKey", err)
	}
	if _, err := store.ReapDrainingSystemLeases(ctx, poolID, "bad{sys}", 1, Pin{}); !errors.Is(err, ErrKey) {
		t.Fatalf("ReapDrainingSystemLeases(bad sys) err=%v, want ErrKey", err)
	}
}

func TestSystemDrainingIndexBackfillAndPruneEdgeCases(t *testing.T) {
	t.Parallel()
	env := newControlTestEnv(t, 1)
	ctx := context.Background()

	if err := env.entities.PruneSystemDrainingIDs(ctx); err != nil {
		t.Fatalf("PruneSystemDrainingIDs(empty): %v", err)
	}
	if err := env.entities.PruneSystemDrainingIDs(ctx, "bad{id}"); !errors.Is(err, ErrBadInput) {
		t.Fatalf("PruneSystemDrainingIDs(bad) err=%v, want ErrBadInput", err)
	}
	if _, err := env.entities.BackfillSystemDrainingIndex(ctx, 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("BackfillSystemDrainingIndex(0) err=%v, want ErrBadInput", err)
	}
	if _, err := env.entities.BackfillPoolSystemLeasesIndex(ctx, "pool_1", 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("BackfillPoolSystemLeasesIndex(0) err=%v, want ErrBadInput", err)
	}
	if _, err := env.entities.BackfillPoolSystemLeasesIndex(ctx, "bad{pool}", 1); !errors.Is(err, ErrBadInput) {
		t.Fatalf("BackfillPoolSystemLeasesIndex(bad) err=%v, want ErrBadInput", err)
	}
	if _, err := env.entities.BackfillPoolSystemLeasesIndexes(ctx, 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("BackfillPoolSystemLeasesIndexes(0) err=%v, want ErrBadInput", err)
	}

	// Seed a pool with multiple leases including one missing "sys" to exercise pagination and skip paths.
	poolID := "pool_01J00000000000000000000020"
	sysID := "sys_01J00000000000000000000021"
	leasesKey, _ := PoolLeasesKey(poolID)
	att1Key, _ := PoolAttemptKey(poolID, "att_bp_1")
	att2Key, _ := PoolAttemptKey(poolID, "att_bp_2")
	env.fake.Mu.Lock()
	env.fake.ZSet(leasesKey)["att_bp_1"] = 1000
	env.fake.ZSet(leasesKey)["att_bp_2"] = 2000
	env.fake.ZSet(leasesKey)["bad{att}"] = 3000
	env.fake.Hash(att1Key)["sys"] = sysID
	env.fake.Hash(att2Key)["state"] = "running" // missing "sys" -> skipped
	env.fake.Mu.Unlock()

	rep, err := env.entities.BackfillPoolSystemLeasesIndex(ctx, poolID, 1)
	if err != nil {
		t.Fatalf("BackfillPoolSystemLeasesIndex(multi-page): %v", err)
	}
	if rep.ScannedLeases != 3 || rep.IndexedLeases != 1 || rep.SkippedLeases != 2 {
		t.Fatalf("multi-page report=%+v, want scanned=3 indexed=1 skipped=2", rep)
	}
}
