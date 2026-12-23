package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestPoolIndexKeysSameSlotAndValidation(t *testing.T) {
	sysIdx, err := EntityIndexKey(domain.KindSystem)
	if err != nil {
		t.Fatal(err)
	}
	sysPoolA, err := SystemPoolIndexKey("pool_01J00000000000000000000001")
	if err != nil {
		t.Fatal(err)
	}
	sysPoolB, err := SystemPoolIndexKey("pool_01J00000000000000000000002")
	if err != nil {
		t.Fatal(err)
	}
	if err := AssertSameSlot([]string{
		sysIdx,
		sysPoolA,
		sysPoolB,
		SystemPoolIndexBackfillCompleteKey(),
	}); err != nil {
		t.Fatalf("system pool index keys cross slots: %v", err)
	}

	ruleIdx, err := EntityIndexKey(domain.KindRule)
	if err != nil {
		t.Fatal(err)
	}
	rulePoolA, err := RulePoolIndexKey("pool_01J00000000000000000000001")
	if err != nil {
		t.Fatal(err)
	}
	rulePoolB, err := RulePoolIndexKey("pool_01J00000000000000000000002")
	if err != nil {
		t.Fatal(err)
	}
	if err := AssertSameSlot([]string{
		ruleIdx,
		rulePoolA,
		rulePoolB,
		RulePoolIndexBackfillCompleteKey(),
	}); err != nil {
		t.Fatalf("rule pool index keys cross slots: %v", err)
	}

	for _, badPool := range []string{"", "pool{bad}", "pool}bad"} {
		if _, err := SystemPoolIndexKey(badPool); !errors.Is(err, ErrKey) {
			t.Fatalf("SystemPoolIndexKey(%q) err=%v, want ErrKey", badPool, err)
		}
		if _, err := RulePoolIndexKey(badPool); !errors.Is(err, ErrKey) {
			t.Fatalf("RulePoolIndexKey(%q) err=%v, want ErrKey", badPool, err)
		}
	}
}

func makeTestSystemPayload(t *testing.T, id, poolID string) json.RawMessage {
	t.Helper()
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	sys := domain.System{
		Envelope:      domain.Envelope{ID: id, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		AdapterTypeID: "adt_01J00000000000000000000001",
		PoolID:        poolID,
		Tier:          1,
		Status:        domain.SystemOnline,
		Resources:     domain.Resources{CPUMillis: 4000, MemoryBytes: 4096},
	}
	raw, err := json.Marshal(sys)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func makeTestRulePayload(t *testing.T, id, poolID string) json.RawMessage {
	t.Helper()
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	r := domain.Rule{
		Envelope:     domain.Envelope{ID: id, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		When:         map[string]any{},
		Then:         map[string]any{},
		PoolID:       poolID,
		ApplyProfile: "prf_01J00000000000000000000001",
	}
	raw, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestPoolIndexSyncListPruneAndBatchLoad(t *testing.T) {
	env := newControlTestEnv(t, 1)
	ctx := context.Background()

	poolA := "pool_01J00000000000000000000001"
	poolB := "pool_01J00000000000000000000002"
	sys1 := "sys_01J00000000000000000000001"
	sys2 := "sys_01J00000000000000000000002"
	sys3 := "sys_01J00000000000000000000003"
	missingSys := "sys_01J00000000000000000000099"

	for _, id := range []string{sys1, sys2, sys3} {
		if err := env.entities.Create(ctx, domain.KindSystem, makeTestSystemPayload(t, id, poolA)); err != nil {
			t.Fatalf("create %s: %v", id, err)
		}
		if err := env.entities.SyncSystemPoolIndex(ctx, id, "", poolA); err != nil {
			t.Fatalf("sync %s: %v", id, err)
		}
	}

	// Paginated scan over poolA systems.
	p1, next1, err := env.entities.ListSystemPoolIDs(ctx, poolA, "", 2)
	if err != nil || !slices.Equal(p1, []string{sys1, sys2}) || next1 != sys2 {
		t.Fatalf("ListSystemPoolIDs page1=(%v, %q, %v)", p1, next1, err)
	}
	p2, next2, err := env.entities.ListSystemPoolIDs(ctx, poolA, next1, 2)
	if err != nil || !slices.Equal(p2, []string{sys3}) || next2 != "" {
		t.Fatalf("ListSystemPoolIDs page2=(%v, %q, %v)", p2, next2, err)
	}

	// Reassign sys1 from poolA -> poolB and delete sys2 from poolA.
	if err := env.entities.SyncSystemPoolIndex(ctx, sys1, poolA, poolB); err != nil {
		t.Fatalf("reassign sys1: %v", err)
	}
	if err := env.entities.SyncSystemPoolIndex(ctx, sys2, poolA, ""); err != nil {
		t.Fatalf("remove sys2: %v", err)
	}
	idsA, _, err := env.entities.ListSystemPoolIDs(ctx, poolA, "", 10)
	if err != nil || !slices.Equal(idsA, []string{sys3}) {
		t.Fatalf("poolA systems=(%v, %v), want [%s]", idsA, err, sys3)
	}
	idsB, _, err := env.entities.ListSystemPoolIDs(ctx, poolB, "", 10)
	if err != nil || !slices.Equal(idsB, []string{sys1}) {
		t.Fatalf("poolB systems=(%v, %v), want [%s]", idsB, err, sys1)
	}

	// Prune removes stale members explicitly.
	if err := env.entities.PruneSystemPoolIDs(ctx, poolB, sys1); err != nil {
		t.Fatalf("PruneSystemPoolIDs: %v", err)
	}
	if err := env.entities.PruneSystemPoolIDs(ctx, poolB); err != nil {
		t.Fatalf("empty PruneSystemPoolIDs: %v", err)
	}
	idsBAfter, _, err := env.entities.ListSystemPoolIDs(ctx, poolB, "", 10)
	if err != nil || len(idsBAfter) != 0 {
		t.Fatalf("poolB after prune=(%v, %v), want empty", idsBAfter, err)
	}

	// LoadSystemsBatch preserves positional order and marks missing Found=false.
	loadedSys, err := env.entities.LoadSystemsBatch(ctx, []string{sys3, missingSys, sys1})
	if err != nil {
		t.Fatalf("LoadSystemsBatch: %v", err)
	}
	if len(loadedSys) != 3 || !loadedSys[0].Found || loadedSys[0].ID != sys3 || loadedSys[1].Found || !loadedSys[2].Found || loadedSys[2].ID != sys1 {
		t.Fatalf("LoadSystemsBatch=%+v", loadedSys)
	}
	if empty, err := env.entities.LoadSystemsBatch(ctx, nil); err != nil || len(empty) != 0 {
		t.Fatalf("empty LoadSystemsBatch=(%v, %v)", empty, err)
	}

	// Rules: sync, reassign, list, prune, batch load.
	rul1 := "rul_01J00000000000000000000001"
	rul2 := "rul_01J00000000000000000000002"
	missingRule := "rul_01J00000000000000000000099"
	for _, id := range []string{rul1, rul2} {
		if err := env.entities.Create(ctx, domain.KindRule, makeTestRulePayload(t, id, poolA)); err != nil {
			t.Fatalf("create %s: %v", id, err)
		}
		if err := env.entities.SyncRulePoolIndex(ctx, id, "", poolA); err != nil {
			t.Fatalf("sync %s: %v", id, err)
		}
	}
	if err := env.entities.SyncRulePoolIndex(ctx, rul1, poolA, poolB); err != nil {
		t.Fatalf("reassign rul1: %v", err)
	}
	rIDsA, _, err := env.entities.ListRulePoolIDs(ctx, poolA, "", 10)
	if err != nil || !slices.Equal(rIDsA, []string{rul2}) {
		t.Fatalf("poolA rules=(%v, %v), want [%s]", rIDsA, err, rul2)
	}
	rIDsB, _, err := env.entities.ListRulePoolIDs(ctx, poolB, "", 10)
	if err != nil || !slices.Equal(rIDsB, []string{rul1}) {
		t.Fatalf("poolB rules=(%v, %v), want [%s]", rIDsB, err, rul1)
	}
	if err := env.entities.PruneRulePoolIDs(ctx, poolB, rul1); err != nil {
		t.Fatalf("PruneRulePoolIDs: %v", err)
	}
	if err := env.entities.PruneRulePoolIDs(ctx, poolB); err != nil {
		t.Fatalf("empty PruneRulePoolIDs: %v", err)
	}
	loadedRules, err := env.entities.LoadRulesBatch(ctx, []string{rul2, missingRule, rul1})
	if err != nil {
		t.Fatalf("LoadRulesBatch: %v", err)
	}
	if len(loadedRules) != 3 || !loadedRules[0].Found || loadedRules[0].ID != rul2 || loadedRules[1].Found || !loadedRules[2].Found || loadedRules[2].ID != rul1 {
		t.Fatalf("LoadRulesBatch=%+v", loadedRules)
	}

	// Input validation errors.
	if err := env.entities.SyncSystemPoolIndex(ctx, "", "", poolA); !errors.Is(err, ErrBadInput) {
		t.Fatalf("empty sys id err=%v", err)
	}
	if err := env.entities.SyncSystemPoolIndex(ctx, sys1, "", ""); !errors.Is(err, ErrBadInput) {
		t.Fatalf("empty prev/next pool err=%v", err)
	}
	if err := env.entities.SyncSystemPoolIndex(ctx, sys1, "bad{pool}", poolA); !errors.Is(err, ErrBadInput) {
		t.Fatalf("bad prev pool err=%v", err)
	}
	if err := env.entities.SyncRulePoolIndex(ctx, rul1, "", "bad{pool}"); !errors.Is(err, ErrBadInput) {
		t.Fatalf("bad next pool err=%v", err)
	}
	if _, _, err := env.entities.ListSystemPoolIDs(ctx, poolA, "bad{cur}", 10); !errors.Is(err, ErrBadInput) {
		t.Fatalf("bad sys cursor err=%v", err)
	}
	if _, _, err := env.entities.ListSystemPoolIDs(ctx, "", "", 10); !errors.Is(err, ErrBadInput) {
		t.Fatalf("empty sys pool err=%v", err)
	}
	if _, _, err := env.entities.ListRulePoolIDs(ctx, poolA, "bad{cur}", 10); !errors.Is(err, ErrBadInput) {
		t.Fatalf("bad rule cursor err=%v", err)
	}
	if _, _, err := env.entities.ListRulePoolIDs(ctx, "", "", 10); !errors.Is(err, ErrBadInput) {
		t.Fatalf("empty rule pool err=%v", err)
	}
	if err := env.entities.PruneSystemPoolIDs(ctx, "", sys1); !errors.Is(err, ErrBadInput) {
		t.Fatalf("prune sys empty pool err=%v", err)
	}
	if err := env.entities.PruneRulePoolIDs(ctx, "", rul1); !errors.Is(err, ErrBadInput) {
		t.Fatalf("prune rule empty pool err=%v", err)
	}
}

func TestBackfillPoolIndexesIdempotentAndPartialRecovery(t *testing.T) {
	env := newControlTestEnv(t, 1)
	ctx := context.Background()

	poolA := "pool_01J00000000000000000000001"
	poolB := "pool_01J00000000000000000000002"
	sysA := "sys_01J00000000000000000000011"
	sysB := "sys_01J00000000000000000000012"
	rulA := "rul_01J00000000000000000000011"
	rulB := "rul_01J00000000000000000000012"

	// Seed pre-existing systems and rules directly without touching pool indexes.
	for _, pair := range [][2]string{{sysA, poolA}, {sysB, poolB}} {
		if err := env.entities.Create(ctx, domain.KindSystem, makeTestSystemPayload(t, pair[0], pair[1])); err != nil {
			t.Fatal(err)
		}
	}
	for _, pair := range [][2]string{{rulA, poolA}, {rulB, poolB}} {
		if err := env.entities.Create(ctx, domain.KindRule, makeTestRulePayload(t, pair[0], pair[1])); err != nil {
			t.Fatal(err)
		}
	}

	if _, err := env.entities.BackfillPoolIndexes(ctx, 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("scanLimit=0 err=%v, want ErrBadInput", err)
	}

	report, err := env.entities.BackfillPoolIndexes(ctx, 1)
	if err != nil {
		t.Fatalf("BackfillPoolIndexes: %v", err)
	}
	if report.AlreadyCompleted || report.ScannedSystems != 2 || report.IndexedSystems != 2 || report.ScannedRules != 2 || report.IndexedRules != 2 {
		t.Fatalf("unexpected first backfill report: %+v", report)
	}

	gotSysA, _, err := env.entities.ListSystemPoolIDs(ctx, poolA, "", 10)
	if err != nil || !slices.Equal(gotSysA, []string{sysA}) {
		t.Fatalf("poolA systems=(%v, %v), want [%s]", gotSysA, err, sysA)
	}
	gotRuleB, _, err := env.entities.ListRulePoolIDs(ctx, poolB, "", 10)
	if err != nil || !slices.Equal(gotRuleB, []string{rulB}) {
		t.Fatalf("poolB rules=(%v, %v), want [%s]", gotRuleB, err, rulB)
	}

	// Second call short-circuits on durable completion markers.
	second, err := env.entities.BackfillPoolIndexes(ctx, 10)
	if err != nil {
		t.Fatalf("second BackfillPoolIndexes: %v", err)
	}
	if !second.AlreadyCompleted || second.ScannedSystems != 0 || second.ScannedRules != 0 {
		t.Fatalf("unexpected second backfill report: %+v", second)
	}

	// Partial recovery: delete only the rule completion marker and verify systems
	// are skipped while rules are backfilled cleanly.
	ruleCmd, err := env.entities.pin.Cmdable(ctx, RulePoolIndexBackfillCompleteKey())
	if err != nil {
		t.Fatal(err)
	}
	if err := ruleCmd.Del(ctx, RulePoolIndexBackfillCompleteKey()).Err(); err != nil {
		t.Fatal(err)
	}
	rulC := "rul_01J00000000000000000000013"
	if err := env.entities.Create(ctx, domain.KindRule, makeTestRulePayload(t, rulC, poolA)); err != nil {
		t.Fatal(err)
	}
	partial, err := env.entities.BackfillPoolIndexes(ctx, 2)
	if err != nil {
		t.Fatalf("partial BackfillPoolIndexes: %v", err)
	}
	if partial.AlreadyCompleted || partial.ScannedSystems != 0 || partial.ScannedRules != 3 || partial.IndexedRules != 3 {
		t.Fatalf("unexpected partial backfill report: %+v", partial)
	}

	// Malformed completion marker fails closed with ErrBadInput.
	sysCmd, err := env.entities.pin.Cmdable(ctx, SystemPoolIndexBackfillCompleteKey())
	if err != nil {
		t.Fatal(err)
	}
	if err := sysCmd.Set(ctx, SystemPoolIndexBackfillCompleteKey(), "corrupt", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := env.entities.BackfillPoolIndexes(ctx, 10); !errors.Is(err, ErrBadInput) {
		t.Fatalf("malformed marker err=%v, want ErrBadInput", err)
	}
}

func TestBackfillPoolIndexesSkipsMalformedLegacyRecords(t *testing.T) {
	env := newControlTestEnv(t, 1)
	ctx := context.Background()

	poolA := "pool_01J00000000000000000000001"
	sysValid := "sys_01J00000000000000000000021"
	sysBadJSON := "sys_01J00000000000000000000022"
	sysNoPool := "sys_01J00000000000000000000023"
	rulValid := "rul_01J00000000000000000000021"
	rulNoPool := "rul_01J00000000000000000000022"

	if err := env.entities.Create(ctx, domain.KindSystem, makeTestSystemPayload(t, sysValid, poolA)); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindRule, makeTestRulePayload(t, rulValid, poolA)); err != nil {
		t.Fatal(err)
	}

	// Inject malformed legacy records directly into the entity hashes and primary kind indexes.
	injectRaw := func(kind domain.EntityKind, id, payload string) {
		t.Helper()
		entKey, err := EntitySlotKey(kind, id)
		if err != nil {
			t.Fatal(err)
		}
		idxKey, err := EntityIndexKey(kind)
		if err != nil {
			t.Fatal(err)
		}
		env.fake.mu.Lock()
		env.fake.hash(entKey)["payload"] = payload
		env.fake.hash(entKey)["rev"] = "1"
		env.fake.zset(idxKey)[id] = 0
		env.fake.mu.Unlock()
	}
	injectRaw(domain.KindSystem, sysBadJSON, "{not-json")
	injectRaw(domain.KindSystem, sysNoPool, fmt.Sprintf(`{"id":%q,"revision":1,"status":"online"}`, sysNoPool))
	injectRaw(domain.KindRule, rulNoPool, fmt.Sprintf(`{"id":%q,"revision":1,"when":{},"then":{}}`, rulNoPool))

	report, err := env.entities.BackfillPoolIndexes(ctx, 10)
	if err != nil {
		t.Fatalf("BackfillPoolIndexes with malformed legacy records: %v", err)
	}
	if report.AlreadyCompleted || report.ScannedSystems != 3 || report.IndexedSystems != 1 || report.SkippedSystems != 2 ||
		report.ScannedRules != 2 || report.IndexedRules != 1 || report.SkippedRules != 1 {
		t.Fatalf("unexpected backfill report: %+v", report)
	}
	gotSys, _, err := env.entities.ListSystemPoolIDs(ctx, poolA, "", 10)
	if err != nil || !slices.Equal(gotSys, []string{sysValid}) {
		t.Fatalf("poolA systems=(%v, %v), want [%s]", gotSys, err, sysValid)
	}
	gotRules, _, err := env.entities.ListRulePoolIDs(ctx, poolA, "", 10)
	if err != nil || !slices.Equal(gotRules, []string{rulValid}) {
		t.Fatalf("poolA rules=(%v, %v), want [%s]", gotRules, err, rulValid)
	}
	// Completion markers must be written so subsequent startups short-circuit.
	second, err := env.entities.BackfillPoolIndexes(ctx, 10)
	if err != nil || !second.AlreadyCompleted {
		t.Fatalf("second BackfillPoolIndexes=(%+v, %v), want AlreadyCompleted=true", second, err)
	}
}

func TestBackfillPoolIndexesConcurrentMoveAndDeleteDoesNotPolluteOldPool(t *testing.T) {
	env := newControlTestEnv(t, 1)
	ctx := context.Background()

	poolA := "pool_01J00000000000000000000001"
	poolB := "pool_01J00000000000000000000002"
	sysMove := "sys_01J00000000000000000000031"
	sysDel := "sys_01J00000000000000000000032"

	if err := env.entities.Create(ctx, domain.KindSystem, makeTestSystemPayload(t, sysMove, poolA)); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindSystem, makeTestSystemPayload(t, sysDel, poolA)); err != nil {
		t.Fatal(err)
	}

	moveEntKey, err := EntitySlotKey(domain.KindSystem, sysMove)
	if err != nil {
		t.Fatal(err)
	}
	delEntKey, err := EntitySlotKey(domain.KindSystem, sysDel)
	if err != nil {
		t.Fatal(err)
	}
	movedPayload := string(makeTestSystemPayload(t, sysMove, poolB))

	// Simulate concurrent PutSystem (poolA -> poolB) and DeleteSystem landing
	// after Scan read the old poolA snapshots, right before backfill indexes them.
	var transitioned atomic.Bool
	env.fake.mu.Lock()
	env.fake.onCommand = func(args []string) {
		if transitioned.Load() || len(args) < 2 {
			return
		}
		if strings.EqualFold(args[0], "EVALSHA") && strings.EqualFold(args[1], ControlPoolIndexBackfillEntry.SHA) {
			transitioned.Store(true)
			env.fake.hash(moveEntKey)["payload"] = movedPayload
			env.fake.hash(moveEntKey)["rev"] = "2"
			delete(env.fake.db, delEntKey)
		}
	}
	env.fake.mu.Unlock()

	report, err := env.entities.BackfillPoolIndexes(ctx, 10)
	if err != nil {
		t.Fatalf("BackfillPoolIndexes: %v", err)
	}
	if !transitioned.Load() {
		t.Fatalf("expected backfill to invoke ControlPoolIndexBackfillEntry")
	}
	if report.ScannedSystems != 2 || report.IndexedSystems != 1 || report.SkippedSystems != 0 {
		t.Fatalf("unexpected backfill report after concurrent move/delete: %+v", report)
	}

	gotA, _, err := env.entities.ListSystemPoolIDs(ctx, poolA, "", 10)
	if err != nil || len(gotA) != 0 {
		t.Fatalf("poolA systems=(%v, %v), want empty (moved/deleted systems must not pollute old pool)", gotA, err)
	}
	gotB, _, err := env.entities.ListSystemPoolIDs(ctx, poolB, "", 10)
	if err != nil || !slices.Equal(gotB, []string{sysMove}) {
		t.Fatalf("poolB systems=(%v, %v), want [%s]", gotB, err, sysMove)
	}
}

func TestPrunePoolIDsSkipsLiveMemberConcurrentlyMovedBack(t *testing.T) {
	env := newControlTestEnv(t, 1)
	ctx := context.Background()

	poolA := "pool_01J00000000000000000000001"
	poolB := "pool_01J00000000000000000000002"
	sysMoveBack := "sys_01J00000000000000000000041"
	sysOther := "sys_01J00000000000000000000042"
	sysMissing := "sys_01J00000000000000000000043"

	// Seed sysMoveBack in poolB while it still has a stale entry in poolA's index.
	if err := env.entities.Create(ctx, domain.KindSystem, makeTestSystemPayload(t, sysMoveBack, poolB)); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindSystem, makeTestSystemPayload(t, sysOther, poolB)); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{sysMoveBack, sysOther, sysMissing} {
		if err := env.entities.SyncSystemPoolIndex(ctx, id, "", poolA); err != nil {
			t.Fatal(err)
		}
	}

	// Simulate the reader observing sysMoveBack while it is still in poolB and
	// therefore classifying it as stale in poolA.
	loadedSys, err := env.entities.LoadSystemsBatch(ctx, []string{sysMoveBack})
	if err != nil || len(loadedSys) != 1 || !loadedSys[0].Found || !strings.Contains(string(loadedSys[0].Payload), poolB) {
		t.Fatalf("pre-prune LoadSystemsBatch=(%+v, %v), want sysMoveBack in %s", loadedSys, err, poolB)
	}

	sysEntKey, err := EntitySlotKey(domain.KindSystem, sysMoveBack)
	if err != nil {
		t.Fatal(err)
	}
	sysMovedBackPayload := string(makeTestSystemPayload(t, sysMoveBack, poolA))

	// Simulate a concurrent PutSystem moving sysMoveBack back from poolB to poolA
	// landing right before the delayed lazy prune executes.
	var sysTransitioned atomic.Bool
	env.fake.mu.Lock()
	env.fake.onCommand = func(args []string) {
		if sysTransitioned.Load() || len(args) < 2 {
			return
		}
		if strings.EqualFold(args[0], "EVALSHA") && strings.EqualFold(args[1], ControlPoolIndexPrune.SHA) {
			sysTransitioned.Store(true)
			env.fake.hash(sysEntKey)["payload"] = sysMovedBackPayload
			env.fake.hash(sysEntKey)["rev"] = "2"
		}
	}
	env.fake.mu.Unlock()

	// PruneSystemPoolIDs must remove sysOther (belongs to poolB) and sysMissing
	// (deleted), while preserving sysMoveBack (atomically observed in poolA).
	if err := env.entities.PruneSystemPoolIDs(ctx, poolA, sysMoveBack, sysOther, sysMissing); err != nil {
		t.Fatalf("PruneSystemPoolIDs: %v", err)
	}
	if !sysTransitioned.Load() {
		t.Fatalf("expected PruneSystemPoolIDs to invoke ControlPoolIndexPrune")
	}
	gotSys, _, err := env.entities.ListSystemPoolIDs(ctx, poolA, "", 10)
	if err != nil || !slices.Equal(gotSys, []string{sysMoveBack}) {
		t.Fatalf("poolA systems after race-safe prune=(%v, %v), want [%s]", gotSys, err, sysMoveBack)
	}

	// Same concurrent move-back race for rules.
	rulMoveBack := "rul_01J00000000000000000000041"
	rulOther := "rul_01J00000000000000000000042"
	rulMissing := "rul_01J00000000000000000000043"
	if err := env.entities.Create(ctx, domain.KindRule, makeTestRulePayload(t, rulMoveBack, poolB)); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindRule, makeTestRulePayload(t, rulOther, poolB)); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{rulMoveBack, rulOther, rulMissing} {
		if err := env.entities.SyncRulePoolIndex(ctx, id, "", poolA); err != nil {
			t.Fatal(err)
		}
	}

	loadedRules, err := env.entities.LoadRulesBatch(ctx, []string{rulMoveBack})
	if err != nil || len(loadedRules) != 1 || !loadedRules[0].Found || !strings.Contains(string(loadedRules[0].Payload), poolB) {
		t.Fatalf("pre-prune LoadRulesBatch=(%+v, %v), want rulMoveBack in %s", loadedRules, err, poolB)
	}

	rulEntKey, err := EntitySlotKey(domain.KindRule, rulMoveBack)
	if err != nil {
		t.Fatal(err)
	}
	rulMovedBackPayload := string(makeTestRulePayload(t, rulMoveBack, poolA))

	var rulTransitioned atomic.Bool
	env.fake.mu.Lock()
	env.fake.onCommand = func(args []string) {
		if rulTransitioned.Load() || len(args) < 2 {
			return
		}
		if strings.EqualFold(args[0], "EVALSHA") && strings.EqualFold(args[1], ControlPoolIndexPrune.SHA) {
			rulTransitioned.Store(true)
			env.fake.hash(rulEntKey)["payload"] = rulMovedBackPayload
			env.fake.hash(rulEntKey)["rev"] = "2"
		}
	}
	env.fake.mu.Unlock()

	if err := env.entities.PruneRulePoolIDs(ctx, poolA, rulMoveBack, rulOther, rulMissing); err != nil {
		t.Fatalf("PruneRulePoolIDs: %v", err)
	}
	if !rulTransitioned.Load() {
		t.Fatalf("expected PruneRulePoolIDs to invoke ControlPoolIndexPrune")
	}
	gotRules, _, err := env.entities.ListRulePoolIDs(ctx, poolA, "", 10)
	if err != nil || !slices.Equal(gotRules, []string{rulMoveBack}) {
		t.Fatalf("poolA rules after race-safe prune=(%v, %v), want [%s]", gotRules, err, rulMoveBack)
	}
}

func seed500SystemsAnd50Rules(tb testing.TB, client *redis.Client, store *EntityStore) (targetPool string, poolSysCount int, targetRuleID string) {
	tb.Helper()
	ctx := context.Background()
	const (
		numPools     = 10
		totalSystems = 500
		totalRules   = 50
	)
	poolIDs := make([]string, numPools)
	for i := range numPools {
		poolIDs[i] = fmt.Sprintf("pool_01J00000000000000000%04d", i+1)
		poolPayload := fmt.Sprintf(`{"id":%q,"revision":1,"name":"p%d","tiers":[{"tier":1,"placement":"standard"}]}`, poolIDs[i], i)
		entKey, err := EntitySlotKey(domain.KindPool, poolIDs[i])
		if err != nil {
			tb.Fatal(err)
		}
		if err := client.HSet(ctx, entKey, "payload", poolPayload, "rev", "1").Err(); err != nil {
			tb.Fatal(err)
		}
	}
	targetPool = poolIDs[numPools-1]

	seedRawEntitiesFast(tb, client, domain.KindSystem, "sys", totalSystems, func(id string, idx int) string {
		pid := poolIDs[idx%numPools]
		if pid == targetPool {
			poolSysCount++
		}
		return fmt.Sprintf(`{"id":%q,"revision":1,"pool_id":%q,"status":"online"}`, id, pid)
	})
	ruleIDs := seedRawEntitiesFast(tb, client, domain.KindRule, "rul", totalRules, func(id string, idx int) string {
		// Place the target pool's rules at the very end so RuleOrder puts them last.
		pid := poolIDs[idx%numPools]
		if idx == totalRules-1 {
			pid = targetPool
		} else if pid == targetPool {
			pid = poolIDs[0]
		}
		return fmt.Sprintf(`{"id":%q,"revision":1,"pool_id":%q,"when":{},"then":{},"apply_profile":"prf_1"}`, id, pid)
	})
	targetRuleID = ruleIDs[totalRules-1]

	orderRaw, err := json.Marshal(map[string]any{"rule_ids": ruleIDs})
	if err != nil {
		tb.Fatal(err)
	}
	if err := store.CreateRuleOrder(ctx, orderRaw); err != nil {
		tb.Fatal(err)
	}
	if _, err := store.BackfillPoolIndexes(ctx, 256); err != nil {
		tb.Fatalf("BackfillPoolIndexes: %v", err)
	}
	return targetPool, poolSysCount, targetRuleID
}

func TestPoolScopedScheduleInputRTTReduction(t *testing.T) {
	ctx := context.Background()
	_, client, store, hook := newScanBenchStore(t)
	targetPool, wantSystems, wantRuleID := seed500SystemsAnd50Rules(t, client, store)

	// Measure baseline ("before"): load pool + scan all 500 systems (limit=100)
	// + load RuleOrder + probe ordered rules serially until matching targetPool.
	hook.reset()
	if _, _, err := store.Load(ctx, domain.KindPool, targetPool); err != nil {
		t.Fatal(err)
	}
	beforeSys := 0
	cursor := ""
	for {
		raws, next, err := store.Scan(ctx, domain.KindSystem, cursor, 100)
		if err != nil {
			t.Fatal(err)
		}
		for _, raw := range raws {
			var sys domain.System
			if err := json.Unmarshal(raw, &sys); err == nil && sys.PoolID == targetPool {
				beforeSys++
			}
		}
		if next == "" {
			break
		}
		cursor = next
	}
	orderRaw, _, err := store.LoadRuleOrder(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var order struct {
		RuleIDs []string `json:"rule_ids"`
	}
	if err := json.Unmarshal(orderRaw, &order); err != nil {
		t.Fatal(err)
	}
	beforeRule := ""
	for _, rid := range order.RuleIDs {
		raw, _, err := store.Load(ctx, domain.KindRule, rid)
		if err != nil {
			t.Fatal(err)
		}
		var r domain.Rule
		if err := json.Unmarshal(raw, &r); err == nil && r.PoolID == targetPool {
			beforeRule = r.ID
			break
		}
	}
	beforeRTTs := hook.roundTrips
	beforeCmds := hook.commands
	if beforeSys != wantSystems || beforeRule != wantRuleID {
		t.Fatalf("baseline mismatch: sys=%d/%d rule=%q/%q", beforeSys, wantSystems, beforeRule, wantRuleID)
	}

	// Measure pool-scoped path ("after"): load pool + ListSystemPoolIDs +
	// LoadSystemsBatch + LoadRuleOrder + ListRulePoolIDs + LoadRulesBatch.
	hook.reset()
	if _, _, err := store.Load(ctx, domain.KindPool, targetPool); err != nil {
		t.Fatal(err)
	}
	sysIDs, nextSys, err := store.ListSystemPoolIDs(ctx, targetPool, "", 256)
	if err != nil || nextSys != "" || len(sysIDs) != wantSystems {
		t.Fatalf("ListSystemPoolIDs len=%d next=%q err=%v", len(sysIDs), nextSys, err)
	}
	loadedSys, err := store.LoadSystemsBatch(ctx, sysIDs)
	if err != nil || len(loadedSys) != wantSystems {
		t.Fatalf("LoadSystemsBatch len=%d err=%v", len(loadedSys), err)
	}
	orderRaw2, _, err := store.LoadRuleOrder(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(orderRaw2, &order); err != nil {
		t.Fatal(err)
	}
	ruleIDs, nextRule, err := store.ListRulePoolIDs(ctx, targetPool, "", 256)
	if err != nil || nextRule != "" || len(ruleIDs) != 1 {
		t.Fatalf("ListRulePoolIDs len=%d next=%q err=%v", len(ruleIDs), nextRule, err)
	}
	loadedRules, err := store.LoadRulesBatch(ctx, ruleIDs)
	if err != nil || len(loadedRules) != 1 || !loadedRules[0].Found || loadedRules[0].ID != wantRuleID {
		t.Fatalf("LoadRulesBatch=%+v err=%v", loadedRules, err)
	}
	afterRTTs := hook.roundTrips
	afterCmds := hook.commands

	t.Logf("500 systems / 50 rules: before=%d RTTs (%d cmds), after=%d RTTs (%d cmds)", beforeRTTs, beforeCmds, afterRTTs, afterCmds)
	if beforeRTTs < 60 {
		t.Fatalf("expected baseline >= 60 RTTs, got %d", beforeRTTs)
	}
	if afterRTTs > 9 {
		t.Fatalf("pool-scoped schedule input took %d RTTs, want single-digit (<= 9)", afterRTTs)
	}
	// After path must not read any systems or rules belonging to other pools:
	// 1 pool HMGet + 1 ZRANGE + 50 system HMGet + 1 rule-order HMGet + 1 ZRANGE + 1 rule HMGet = 55 cmds.
	if afterCmds > int64(wantSystems+10) {
		t.Fatalf("pool-scoped schedule input issued %d commands, want <= %d (no unrelated pool reads)", afterCmds, wantSystems+10)
	}
}

func BenchmarkBuildScheduleInputPoolIndexes(b *testing.B) {
	ctx := context.Background()
	_, client, store, hook := newScanBenchStore(b)
	targetPool, wantSystems, wantRuleID := seed500SystemsAnd50Rules(b, client, store)

	b.Run("Before_FullScanAndSerialRuleProbes_500Sys_50Rules", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		hook.reset()
		for range b.N {
			if _, _, err := store.Load(ctx, domain.KindPool, targetPool); err != nil {
				b.Fatal(err)
			}
			cursor := ""
			count := 0
			for {
				raws, next, err := store.Scan(ctx, domain.KindSystem, cursor, 100)
				if err != nil {
					b.Fatal(err)
				}
				for _, raw := range raws {
					var sys domain.System
					if json.Unmarshal(raw, &sys) == nil && sys.PoolID == targetPool {
						count++
					}
				}
				if next == "" {
					break
				}
				cursor = next
			}
			orderRaw, _, err := store.LoadRuleOrder(ctx)
			if err != nil {
				b.Fatal(err)
			}
			var order struct {
				RuleIDs []string `json:"rule_ids"`
			}
			if err := json.Unmarshal(orderRaw, &order); err != nil {
				b.Fatal(err)
			}
			matched := ""
			for _, rid := range order.RuleIDs {
				raw, _, err := store.Load(ctx, domain.KindRule, rid)
				if err != nil {
					b.Fatal(err)
				}
				var r domain.Rule
				if json.Unmarshal(raw, &r) == nil && r.PoolID == targetPool {
					matched = r.ID
					break
				}
			}
			if count != wantSystems || matched != wantRuleID {
				b.Fatalf("count=%d/%d matched=%q/%q", count, wantSystems, matched, wantRuleID)
			}
		}
		b.ReportMetric(float64(hook.roundTrips)/float64(b.N), "roundtrips/op")
		b.ReportMetric(float64(hook.commands)/float64(b.N), "cmds/op")
	})

	b.Run("After_PoolScopedIndexesAndBatchLoad_500Sys_50Rules", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		hook.reset()
		for range b.N {
			if _, _, err := store.Load(ctx, domain.KindPool, targetPool); err != nil {
				b.Fatal(err)
			}
			sysIDs, _, err := store.ListSystemPoolIDs(ctx, targetPool, "", 256)
			if err != nil {
				b.Fatal(err)
			}
			loadedSys, err := store.LoadSystemsBatch(ctx, sysIDs)
			if err != nil || len(loadedSys) != wantSystems {
				b.Fatalf("LoadSystemsBatch len=%d err=%v", len(loadedSys), err)
			}
			if _, _, err := store.LoadRuleOrder(ctx); err != nil {
				b.Fatal(err)
			}
			ruleIDs, _, err := store.ListRulePoolIDs(ctx, targetPool, "", 256)
			if err != nil {
				b.Fatal(err)
			}
			loadedRules, err := store.LoadRulesBatch(ctx, ruleIDs)
			if err != nil || len(loadedRules) != 1 || loadedRules[0].ID != wantRuleID {
				b.Fatalf("LoadRulesBatch=%+v err=%v", loadedRules, err)
			}
		}
		b.ReportMetric(float64(hook.roundTrips)/float64(b.N), "roundtrips/op")
		b.ReportMetric(float64(hook.commands)/float64(b.N), "cmds/op")
	})
}
