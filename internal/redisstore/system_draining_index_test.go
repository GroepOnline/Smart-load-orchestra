package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func seedDrainingTestSystem(t *testing.T, env *controlTestEnv, id, poolID string, status domain.SystemStatus, deadline *time.Time) domain.System {
	t.Helper()
	now := env.clock.Now().UTC()
	sys := domain.System{
		ID:              id,
		SchemaVersion:   domain.SchemaV1,
		Revision:        1,
		CreatedAt:       now,
		UpdatedAt:       now,
		PoolID:          poolID,
		Status:          status,
		DrainDeadlineAt: deadline,
	}
	raw, err := json.Marshal(sys)
	if err != nil {
		t.Fatalf("marshal system %s: %v", id, err)
	}
	if err := env.entities.Create(context.Background(), domain.KindSystem, raw); err != nil {
		t.Fatalf("create system %s: %v", id, err)
	}
	return sys
}

func TestSystemDrainingIndexSameSlotAndSync(t *testing.T) {
	env := newControlTestEnv(t, 4)
	ctx := context.Background()

	idxKey := SystemDrainingIndexKey()
	markerKey := SystemDrainingIndexBackfillCompleteKey()
	entKey, err := EntitySlotKey(domain.KindSystem, "sys_1")
	if err != nil {
		t.Fatalf("EntitySlotKey: %v", err)
	}
	if err := AssertSameSlot([]string{idxKey, markerKey, entKey}); err != nil {
		t.Fatalf("AssertSameSlot failed: %v", err)
	}

	// Bad ID rejected.
	dl := env.clock.Now().UTC().Add(time.Minute)
	if err := env.entities.SyncSystemDrainingIndex(ctx, "bad{id}", domain.SystemDraining, &dl); !errors.Is(err, ErrKey) {
		t.Fatalf("bad id err=%v, want ErrKey", err)
	}

	// Draining with deadline adds entry.
	if err := env.entities.SyncSystemDrainingIndex(ctx, "sys_1", domain.SystemDraining, &dl); err != nil {
		t.Fatalf("SyncSystemDrainingIndex add: %v", err)
	}
	due, err := env.entities.ListDueDrainingSystemIDs(ctx, dl.Add(-time.Second), 0, 10)
	if err != nil || len(due) != 0 {
		t.Fatalf("before deadline due=%v err=%v, want empty", due, err)
	}
	due, err = env.entities.ListDueDrainingSystemIDs(ctx, dl, 0, 10)
	if err != nil || !slices.Equal(due, []string{"sys_1"}) {
		t.Fatalf("at deadline due=%v err=%v, want [sys_1]", due, err)
	}

	// Escalate deadline earlier updates score.
	earlier := env.clock.Now().UTC().Add(10 * time.Second)
	if err := env.entities.SyncSystemDrainingIndex(ctx, "sys_1", domain.SystemDraining, &earlier); err != nil {
		t.Fatalf("SyncSystemDrainingIndex escalate: %v", err)
	}
	due, err = env.entities.ListDueDrainingSystemIDs(ctx, earlier, 0, 10)
	if err != nil || !slices.Equal(due, []string{"sys_1"}) {
		t.Fatalf("at escalated deadline due=%v err=%v, want [sys_1]", due, err)
	}

	// Non-draining or nil deadline removes entry.
	if err := env.entities.SyncSystemDrainingIndex(ctx, "sys_1", domain.SystemOnline, nil); err != nil {
		t.Fatalf("SyncSystemDrainingIndex clear: %v", err)
	}
	due, err = env.entities.ListDueDrainingSystemIDs(ctx, dl.Add(time.Hour), 0, 10)
	if err != nil || len(due) != 0 {
		t.Fatalf("after clear due=%v err=%v, want empty", due, err)
	}
}

func TestSystemDrainingIndexListOrderAndAtomicPrune(t *testing.T) {
	env := newControlTestEnv(t, 4)
	ctx := context.Background()
	now := env.clock.Now().UTC()
	dl1 := now.Add(-30 * time.Second)
	dl2 := now.Add(-10 * time.Second)
	dlFuture := now.Add(5 * time.Minute)

	seedDrainingTestSystem(t, env, "sys_due_1", "pool_1", domain.SystemDraining, &dl1)
	seedDrainingTestSystem(t, env, "sys_online", "pool_1", domain.SystemOnline, nil)
	seedDrainingTestSystem(t, env, "sys_nodl", "pool_1", domain.SystemDraining, nil)

	if err := env.entities.SyncSystemDrainingIndex(ctx, "sys_due_1", domain.SystemDraining, &dl1); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.SyncSystemDrainingIndex(ctx, "sys_online", domain.SystemDraining, &dl2); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.SyncSystemDrainingIndex(ctx, "sys_nodl", domain.SystemDraining, &dl2); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.SyncSystemDrainingIndex(ctx, "sys_deleted", domain.SystemDraining, &dl2); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.SyncSystemDrainingIndex(ctx, "sys_future", domain.SystemDraining, &dlFuture); err != nil {
		t.Fatal(err)
	}

	// Limit respected and ordered by deadline ascending.
	due, err := env.entities.ListDueDrainingSystemIDs(ctx, now, 0, 1)
	if err != nil || !slices.Equal(due, []string{"sys_due_1"}) {
		t.Fatalf("limit=1 due=%v err=%v, want [sys_due_1]", due, err)
	}

	// Atomic prune removes stale entries (online, no-deadline, deleted) while preserving live draining sys_due_1.
	if err := env.entities.PruneDrainingSystemIDs(ctx, "sys_due_1", "sys_online", "sys_nodl", "sys_deleted"); err != nil {
		t.Fatalf("PruneDrainingSystemIDs: %v", err)
	}
	due, err = env.entities.ListDueDrainingSystemIDs(ctx, now, 0, 10)
	if err != nil || !slices.Equal(due, []string{"sys_due_1"}) {
		t.Fatalf("after prune due=%v err=%v, want [sys_due_1]", due, err)
	}
}

func TestSystemDrainingIndexBackfillIdempotentAndCorruptMarker(t *testing.T) {
	env := newControlTestEnv(t, 4)
	ctx := context.Background()
	now := env.clock.Now().UTC()
	dl := now.Add(-time.Second)

	ready, err := env.entities.IsSystemDrainingIndexReady(ctx)
	if err != nil || ready {
		t.Fatalf("before backfill ready=(%v, %v), want (false, nil)", ready, err)
	}

	seedDrainingTestSystem(t, env, "sys_drain", "pool_1", domain.SystemDraining, &dl)
	seedDrainingTestSystem(t, env, "sys_online", "pool_1", domain.SystemOnline, nil)
	seedDrainingTestSystem(t, env, "sys_nodl", "pool_1", domain.SystemDraining, nil)

	report, err := env.entities.BackfillSystemDrainingIndex(ctx, 2)
	if err != nil {
		t.Fatalf("BackfillSystemDrainingIndex: %v", err)
	}
	if report.AlreadyCompleted || report.ScannedSystems != 3 || report.IndexedSystems != 1 {
		t.Fatalf("report=%+v, want ScannedSystems=3 IndexedSystems=1 AlreadyCompleted=false", report)
	}
	ready, err = env.entities.IsSystemDrainingIndexReady(ctx)
	if err != nil || !ready {
		t.Fatalf("after backfill ready=(%v, %v), want (true, nil)", ready, err)
	}
	due, err := env.entities.ListDueDrainingSystemIDs(ctx, now, 0, 10)
	if err != nil || !slices.Equal(due, []string{"sys_drain"}) {
		t.Fatalf("after backfill due=%v err=%v, want [sys_drain]", due, err)
	}

	// Second backfill is idempotent no-op.
	report2, err := env.entities.BackfillSystemDrainingIndex(ctx, 2)
	if err != nil || !report2.AlreadyCompleted {
		t.Fatalf("second backfill report=%+v err=%v, want AlreadyCompleted=true", report2, err)
	}

	// Corrupt marker returns ErrBadInput.
	env2 := newControlTestEnv(t, 4)
	env2.fake.Mu.Lock()
	env2.fake.Hash(SystemDrainingIndexBackfillCompleteKey())["__str__"] = "corrupt"
	env2.fake.Mu.Unlock()
	if _, err := env2.entities.BackfillSystemDrainingIndex(ctx, 10); !errors.Is(err, ErrBadInput) {
		t.Fatalf("corrupt marker err=%v, want ErrBadInput", err)
	}

	// Corrupt system payload is skipped without aborting backfill.
	env3 := newControlTestEnv(t, 4)
	corruptSys := seedDrainingTestSystem(t, env3, "sys_corrupt", "pool_1", domain.SystemDraining, &dl)
	corruptKey, err := EntitySlotKey(domain.KindSystem, corruptSys.ID)
	if err != nil {
		t.Fatal(err)
	}
	env3.fake.Mu.Lock()
	env3.fake.Hash(corruptKey)["payload"] = "{not-json"
	env3.fake.Mu.Unlock()
	report3, err := env3.entities.BackfillSystemDrainingIndex(ctx, 10)
	if err != nil || report3.SkippedSystems != 1 {
		t.Fatalf("corrupt payload report=%+v err=%v, want SkippedSystems=1", report3, err)
	}

	// Input validation edge cases.
	if _, err := env.entities.ListDueDrainingSystemIDs(ctx, now, -1, 10); !errors.Is(err, ErrBadInput) {
		t.Fatalf("negative offset err=%v, want ErrBadInput", err)
	}
	if _, err := env.entities.ListDueDrainingSystemIDs(ctx, now, 0, 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("zero limit err=%v, want ErrBadInput", err)
	}
	if err := env.entities.PruneDrainingSystemIDs(ctx); err != nil {
		t.Fatalf("empty PruneDrainingSystemIDs err=%v, want nil", err)
	}
	if err := env.entities.PruneDrainingSystemIDs(ctx, "bad{id}"); !errors.Is(err, ErrKey) {
		t.Fatalf("bad id PruneDrainingSystemIDs err=%v, want ErrKey", err)
	}
	if _, err := env.entities.BackfillSystemDrainingIndex(ctx, 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("zero scanLimit BackfillSystemDrainingIndex err=%v, want ErrBadInput", err)
	}
}
