package nodeapi

import (
	"context"
	"encoding/json"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type scanCountingEntityStore struct {
	*redisstore.EntityStore
	systemScans atomic.Int64
}

func (s *scanCountingEntityStore) Scan(ctx context.Context, kind domain.EntityKind, cursor string, limit int) ([]json.RawMessage, string, error) {
	if kind == domain.KindSystem {
		s.systemScans.Add(1)
	}
	return s.EntityStore.Scan(ctx, kind, cursor, limit)
}

func TestReapDrainingSystemLeasesZeroSystemScanOnIdleAndZeroHGetSysOnDrain(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := t.Context()

	poolID, sysOnline := env.createSystem(t, domain.SystemOnline)
	_ = env.createSystemInPool(t, domain.SystemOnline, poolID)
	sysDraining := env.createSystemInPool(t, domain.SystemOnline, poolID)
	poolRaw, err := json.Marshal(domain.Pool{
		ID:            poolID,
		SchemaVersion: domain.SchemaV1,
		Revision:      1,
		CreatedAt:     env.clock.Now().UTC(),
		UpdatedAt:     env.clock.Now().UTC(),
		Name:          "regression-pool",
		Tiers:         []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindPool, poolRaw); err != nil {
		t.Fatalf("Create pool: %v", err)
	}

	// Run startup backfill so both indexes are marked complete.
	if err := env.entities.BackfillControlPlaneSecondaryIndexes(ctx, 256); err != nil {
		t.Fatalf("BackfillControlPlaneSecondaryIndexes: %v", err)
	}

	counting := &scanCountingEntityStore{EntityStore: env.entities}
	env.svc.deps.Entities = counting

	// Idle tick: zero Entities.Scan(KindSystem) calls.
	total, err := env.svc.reapDrainingSystemLeases(ctx)
	if err != nil || total != 0 {
		t.Fatalf("idle reapDrainingSystemLeases=(%d, %v), want (0, nil)", total, err)
	}
	if got := counting.systemScans.Load(); got != 0 {
		t.Fatalf("idle Entities.Scan(KindSystem) count=%d, want 0", got)
	}

	// Seed an active lease on sysDraining and transition it to draining past deadline.
	pastDeadline := env.clock.Now().Add(-time.Second)
	_, _, _ = seedDrainingSystemWithJobAndAttempt(t, env, poolID, sysDraining, "", pastDeadline, domain.JobRunning, false)
	if err := env.entities.SyncSystemDrainingIndex(ctx, sysDraining, domain.SystemDraining, &pastDeadline); err != nil {
		t.Fatalf("SyncSystemDrainingIndex: %v", err)
	}
	// Also seed a stale entry for sysOnline (not draining) and a deleted system ID to verify lazy pruning.
	if err := env.entities.SyncSystemDrainingIndex(ctx, sysOnline, domain.SystemDraining, &pastDeadline); err != nil {
		t.Fatalf("SyncSystemDrainingIndex(stale online): %v", err)
	}
	ghostID := env.id(t, domain.KindSystem)
	if err := env.entities.SyncSystemDrainingIndex(ctx, ghostID, domain.SystemDraining, &pastDeadline); err != nil {
		t.Fatalf("SyncSystemDrainingIndex(stale ghost): %v", err)
	}

	var hgetSysCount atomic.Int64
	env.fake.Mu.Lock()
	env.fake.OnCommand = func(args []string) {
		if len(args) >= 3 && strings.EqualFold(args[0], "HGET") && args[2] == "sys" {
			hgetSysCount.Add(1)
		}
	}
	env.fake.Mu.Unlock()

	total, err = env.svc.reapDrainingSystemLeases(ctx)
	if err != nil || total != 1 {
		t.Fatalf("active reapDrainingSystemLeases=(%d, %v), want (1, nil)", total, err)
	}
	if got := counting.systemScans.Load(); got != 0 {
		t.Fatalf("active Entities.Scan(KindSystem) count=%d, want 0", got)
	}
	if got := hgetSysCount.Load(); got != 0 {
		t.Fatalf("drain reap HGET sys count=%d, want 0", got)
	}

	// Verify stale online and ghost system IDs were pruned from {tenant:ctl-system}:idx:draining.
	due, err := env.entities.ListDueDrainingSystemIDs(ctx, env.clock.Now().UTC(), 0, 10)
	if err != nil {
		t.Fatalf("ListDueDrainingSystemIDs: %v", err)
	}
	if len(due) != 1 || due[0] != sysDraining {
		t.Fatalf("remaining due draining systems=%v, want [%s]", due, sysDraining)
	}
}

func TestReapDrainingSystemLeasesFallbackBeforeBackfillCompletes(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := t.Context()

	poolID, sysDraining := env.createSystem(t, domain.SystemOnline)
	pastDeadline := env.clock.Now().Add(-time.Second)
	_, attID, _ := seedDrainingSystemWithJobAndAttempt(t, env, poolID, sysDraining, "", pastDeadline, domain.JobRunning, false)

	// Simulate rolling upgrade: neither backfill marker exists, and the per-system lease
	// index does not have attID yet (pre-upgrade lease only in {pool:<pid>}:leases).
	sysLeasesKey, _ := redisstore.PoolSystemLeasesKey(poolID, sysDraining)
	env.fake.Mu.Lock()
	delete(env.fake.ZSets[sysLeasesKey], attID)
	env.fake.Mu.Unlock()

	total, err := env.svc.reapDrainingSystemLeases(ctx)
	if err != nil || total != 1 {
		t.Fatalf("pre-backfill fallback reapDrainingSystemLeases=(%d, %v), want (1, nil)", total, err)
	}
}
