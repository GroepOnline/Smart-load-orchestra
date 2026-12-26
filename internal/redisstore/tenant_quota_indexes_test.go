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

func TestTenantQuotaIndexKeysSameSlotAndValidation(t *testing.T) {
	qtaIdx, err := EntityIndexKey(domain.KindTenantQuota)
	if err != nil {
		t.Fatal(err)
	}
	tenantA, err := TenantQuotaTenantIndexKey("tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	tenantB, err := TenantQuotaTenantIndexKey("tenant:with{braces}")
	if err != nil {
		t.Fatal(err)
	}
	entKey, err := EntitySlotKey(domain.KindTenantQuota, "qta_01J00000000000000000000001")
	if err != nil {
		t.Fatal(err)
	}
	if err := AssertSameSlot([]string{
		qtaIdx,
		entKey,
		tenantA,
		tenantB,
		TenantQuotaTenantIndexBackfillCompleteKey(),
	}); err != nil {
		t.Fatalf("tenant quota index keys cross slots: %v", err)
	}
	if !strings.HasPrefix(tenantA, "{tenant:ctl-tenant-quota}:idx:tenant:") {
		t.Fatalf("unexpected key prefix: %q", tenantA)
	}
	if TenantQuotaTenantIndexBackfillCompleteKey() != "{tenant:ctl-tenant-quota}:idx-tenant-backfill-complete" {
		t.Fatalf("unexpected backfill complete key: %q", TenantQuotaTenantIndexBackfillCompleteKey())
	}
	if _, err := TenantQuotaTenantIndexKey(""); !errors.Is(err, ErrKey) {
		t.Fatalf("TenantQuotaTenantIndexKey(\"\") err=%v, want ErrKey", err)
	}
}

func makeTestTenantQuotaPayload(t *testing.T, id, tenantID string, maxQueued, maxConcurrent int64) json.RawMessage {
	t.Helper()
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	q := domain.TenantQuota{
		Envelope:            domain.Envelope{ID: id, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		TenantID:            tenantID,
		MaxConcurrentJobs:   maxConcurrent,
		MaxQueuedJobs:       maxQueued,
		MaxBurstSpendUSD24h: 100,
		MaxAPIRPS:           50,
		MaxActiveWSStreams:  10,
	}
	raw, err := json.Marshal(q)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestTenantQuotaIndexSyncListPruneAndBatchLoad(t *testing.T) {
	env := newControlTestEnv(t, 1)
	ctx := context.Background()

	tenantA := "tenant-alpha"
	tenantB := "tenant-beta"
	q1 := "qta_01J00000000000000000000001"
	q2 := "qta_01J00000000000000000000002"
	q3 := "qta_01J00000000000000000000003"
	missing := "qta_01J00000000000000000000099"

	for _, id := range []string{q1, q2, q3} {
		if err := env.entities.Create(ctx, domain.KindTenantQuota, makeTestTenantQuotaPayload(t, id, tenantA, 10, 5)); err != nil {
			t.Fatalf("create %s: %v", id, err)
		}
		if err := env.entities.SyncTenantQuotaTenantIndex(ctx, id, "", tenantA); err != nil {
			t.Fatalf("SyncTenantQuotaTenantIndex(%s): %v", id, err)
		}
	}

	// Lexicographic pagination.
	page1, next1, err := env.entities.ListTenantQuotaIDs(ctx, tenantA, "", 2)
	if err != nil || !slices.Equal(page1, []string{q1, q2}) || next1 != q2 {
		t.Fatalf("page1=(%v, %q, %v), want ([%s %s], %q, nil)", page1, next1, err, q1, q2, q2)
	}
	page2, next2, err := env.entities.ListTenantQuotaIDs(ctx, tenantA, next1, 2)
	if err != nil || !slices.Equal(page2, []string{q3}) || next2 != "" {
		t.Fatalf("page2=(%v, %q, %v), want ([%s], \"\", nil)", page2, next2, err, q3)
	}

	// Unconfigured tenant returns empty.
	emptyIDs, emptyNext, err := env.entities.ListTenantQuotaIDs(ctx, "unconfigured-tenant", "", 10)
	if err != nil || len(emptyIDs) != 0 || emptyNext != "" {
		t.Fatalf("unconfigured=(%v, %q, %v), want empty", emptyIDs, emptyNext, err)
	}

	// Move q1 from tenantA -> tenantB, remove q2 from tenantA.
	if err := env.entities.SyncTenantQuotaTenantIndex(ctx, q1, tenantA, tenantB); err != nil {
		t.Fatalf("move q1: %v", err)
	}
	if err := env.entities.SyncTenantQuotaTenantIndex(ctx, q2, tenantA, ""); err != nil {
		t.Fatalf("remove q2: %v", err)
	}
	idsA, _, err := env.entities.ListTenantQuotaIDs(ctx, tenantA, "", 10)
	if err != nil || !slices.Equal(idsA, []string{q3}) {
		t.Fatalf("tenantA after sync=(%v, %v), want [%s]", idsA, err, q3)
	}
	idsB, _, err := env.entities.ListTenantQuotaIDs(ctx, tenantB, "", 10)
	if err != nil || !slices.Equal(idsB, []string{q1}) {
		t.Fatalf("tenantB after sync=(%v, %v), want [%s]", idsB, err, q1)
	}

	// Batch load preserves order and reports Found=false for missing IDs.
	loaded, err := env.entities.LoadTenantQuotasBatch(ctx, []string{q3, missing, q1})
	if err != nil {
		t.Fatalf("LoadTenantQuotasBatch: %v", err)
	}
	if len(loaded) != 3 || !loaded[0].Found || loaded[0].ID != q3 || loaded[1].Found || loaded[1].ID != missing || !loaded[2].Found || loaded[2].ID != q1 {
		t.Fatalf("LoadTenantQuotasBatch=%+v", loaded)
	}

	// Validation errors.
	if err := env.entities.SyncTenantQuotaTenantIndex(ctx, "", "", tenantA); !errors.Is(err, ErrBadInput) {
		t.Fatalf("empty id err=%v, want ErrBadInput", err)
	}
	if err := env.entities.SyncTenantQuotaTenantIndex(ctx, q1, "", ""); !errors.Is(err, ErrBadInput) {
		t.Fatalf("empty prev & next err=%v, want ErrBadInput", err)
	}
	if _, _, err := env.entities.ListTenantQuotaIDs(ctx, "", "", 10); !errors.Is(err, ErrBadInput) {
		t.Fatalf("empty tenantID list err=%v, want ErrBadInput", err)
	}
	if _, _, err := env.entities.ListTenantQuotaIDs(ctx, tenantA, "bad{cursor}", 10); !errors.Is(err, ErrBadInput) {
		t.Fatalf("bad cursor list err=%v, want ErrBadInput", err)
	}
	if err := env.entities.PruneTenantQuotaIDs(ctx, "", q1); !errors.Is(err, ErrBadInput) {
		t.Fatalf("empty tenantID prune err=%v, want ErrBadInput", err)
	}
	if err := env.entities.PruneTenantQuotaIDs(ctx, tenantA); err != nil {
		t.Fatalf("empty ids prune err=%v, want nil", err)
	}
}

func TestBackfillTenantQuotaIndexesIdempotentAndPartialRecovery(t *testing.T) {
	env := newControlTestEnv(t, 1)
	ctx := context.Background()

	q1 := "qta_01J00000000000000000000011"
	q2 := "qta_01J00000000000000000000012"
	q3 := "qta_01J00000000000000000000013"
	if err := env.entities.Create(ctx, domain.KindTenantQuota, makeTestTenantQuotaPayload(t, q1, "tenant-a", 10, 2)); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindTenantQuota, makeTestTenantQuotaPayload(t, q2, "tenant-a", 20, 4)); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindTenantQuota, makeTestTenantQuotaPayload(t, q3, "tenant-b", 30, 6)); err != nil {
		t.Fatal(err)
	}

	if _, err := env.entities.BackfillTenantQuotaIndexes(ctx, 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("scanLimit=0 err=%v, want ErrBadInput", err)
	}

	report, err := env.entities.BackfillTenantQuotaIndexes(ctx, 1)
	if err != nil {
		t.Fatalf("BackfillTenantQuotaIndexes: %v", err)
	}
	if report.Scanned != 3 || report.Indexed != 3 || report.Skipped != 0 || report.AlreadyCompleted {
		t.Fatalf("unexpected report=%+v", report)
	}

	idsA, _, err := env.entities.ListTenantQuotaIDs(ctx, "tenant-a", "", 10)
	if err != nil || !slices.Equal(idsA, []string{q1, q2}) {
		t.Fatalf("tenant-a ids=(%v, %v), want [%s %s]", idsA, err, q1, q2)
	}
	idsB, _, err := env.entities.ListTenantQuotaIDs(ctx, "tenant-b", "", 10)
	if err != nil || !slices.Equal(idsB, []string{q3}) {
		t.Fatalf("tenant-b ids=(%v, %v), want [%s]", idsB, err, q3)
	}

	// Second call skips work once completion marker exists.
	second, err := env.entities.BackfillTenantQuotaIndexes(ctx, 10)
	if err != nil {
		t.Fatalf("second BackfillTenantQuotaIndexes: %v", err)
	}
	if !second.AlreadyCompleted || second.Scanned != 0 || second.Indexed != 0 {
		t.Fatalf("second report=%+v, want AlreadyCompleted=true Scanned=0", second)
	}

	// Removing completion marker simulates crash before marker write; re-running is idempotent.
	cmd, err := env.entities.pin.Cmdable(ctx, TenantQuotaTenantIndexBackfillCompleteKey())
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Del(ctx, TenantQuotaTenantIndexBackfillCompleteKey()).Err(); err != nil {
		t.Fatal(err)
	}
	partial, err := env.entities.BackfillTenantQuotaIndexes(ctx, 2)
	if err != nil || partial.Scanned != 3 || partial.Indexed != 3 || partial.AlreadyCompleted {
		t.Fatalf("partial recovery report=(%+v, %v)", partial, err)
	}

	// Malformed completion marker fails closed with ErrBadInput.
	if err := cmd.Set(ctx, TenantQuotaTenantIndexBackfillCompleteKey(), "corrupt", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := env.entities.BackfillTenantQuotaIndexes(ctx, 10); !errors.Is(err, ErrBadInput) {
		t.Fatalf("malformed marker err=%v, want ErrBadInput", err)
	}
}

func TestBackfillTenantQuotaIndexesSkipsMalformedLegacyRecords(t *testing.T) {
	env := newControlTestEnv(t, 1)
	ctx := context.Background()

	goodID := "qta_01J00000000000000000000021"
	badID := "qta_01J00000000000000000000022"
	if err := env.entities.Create(ctx, domain.KindTenantQuota, makeTestTenantQuotaPayload(t, goodID, "tenant-ok", 5, 1)); err != nil {
		t.Fatal(err)
	}
	// Seed a legacy record missing tenant_id directly in entity slot.
	badKey, err := EntitySlotKey(domain.KindTenantQuota, badID)
	if err != nil {
		t.Fatal(err)
	}
	idxKey, err := EntityIndexKey(domain.KindTenantQuota)
	if err != nil {
		t.Fatal(err)
	}
	env.fake.mu.Lock()
	env.fake.hash(badKey)["payload"] = fmt.Sprintf(`{"id":%q,"revision":1}`, badID)
	env.fake.hash(badKey)["rev"] = "1"
	env.fake.zset(idxKey)[badID] = 0
	env.fake.mu.Unlock()

	report, err := env.entities.BackfillTenantQuotaIndexes(ctx, 10)
	if err != nil {
		t.Fatalf("BackfillTenantQuotaIndexes: %v", err)
	}
	if report.Scanned != 2 || report.Indexed != 1 || report.Skipped != 1 {
		t.Fatalf("report=%+v, want Scanned=2 Indexed=1 Skipped=1", report)
	}
	ids, _, err := env.entities.ListTenantQuotaIDs(ctx, "tenant-ok", "", 10)
	if err != nil || !slices.Equal(ids, []string{goodID}) {
		t.Fatalf("tenant-ok ids=(%v, %v), want [%s]", ids, err, goodID)
	}
}

func TestBackfillTenantQuotaIndexesConcurrentMoveAndDeleteDoesNotPolluteOldTenant(t *testing.T) {
	env := newControlTestEnv(t, 1)
	ctx := context.Background()

	movedID := "qta_01J00000000000000000000031"
	deletedID := "qta_01J00000000000000000000032"
	if err := env.entities.Create(ctx, domain.KindTenantQuota, makeTestTenantQuotaPayload(t, movedID, "tenant-old", 10, 2)); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindTenantQuota, makeTestTenantQuotaPayload(t, deletedID, "tenant-old", 10, 2)); err != nil {
		t.Fatal(err)
	}

	movedKey, err := EntitySlotKey(domain.KindTenantQuota, movedID)
	if err != nil {
		t.Fatal(err)
	}
	deletedKey, err := EntitySlotKey(domain.KindTenantQuota, deletedID)
	if err != nil {
		t.Fatal(err)
	}
	newPayload := makeTestTenantQuotaPayload(t, movedID, "tenant-new", 10, 2)

	var intercepted atomic.Int32
	env.fake.mu.Lock()
	env.fake.onCommand = func(args []string) {
		if len(args) < 4 {
			return
		}
		if strings.EqualFold(args[0], "EVALSHA") && strings.EqualFold(args[1], ControlTenantQuotaIndexBackfillEntry.SHA) {
			if intercepted.Add(1) == 1 {
				// Simulate concurrent move of movedID to tenant-new and deletion of deletedID.
				env.fake.hash(movedKey)["payload"] = string(newPayload)
				env.fake.hash(movedKey)["rev"] = "2"
				delete(env.fake.db, deletedKey)
			}
		}
	}
	env.fake.mu.Unlock()
	defer func() {
		env.fake.mu.Lock()
		env.fake.onCommand = nil
		env.fake.mu.Unlock()
	}()

	report, err := env.entities.BackfillTenantQuotaIndexes(ctx, 10)
	if err != nil {
		t.Fatalf("BackfillTenantQuotaIndexes: %v", err)
	}
	if intercepted.Load() == 0 {
		t.Fatalf("expected backfill to invoke ControlTenantQuotaIndexBackfillEntry")
	}
	if report.Scanned != 2 || report.Indexed != 1 {
		t.Fatalf("report=%+v, want Scanned=2 Indexed=1", report)
	}
	oldIDs, _, err := env.entities.ListTenantQuotaIDs(ctx, "tenant-old", "", 10)
	if err != nil || len(oldIDs) != 0 {
		t.Fatalf("tenant-old polluted: ids=%v err=%v", oldIDs, err)
	}
	newIDs, _, err := env.entities.ListTenantQuotaIDs(ctx, "tenant-new", "", 10)
	if err != nil || !slices.Equal(newIDs, []string{movedID}) {
		t.Fatalf("tenant-new ids=(%v, %v), want [%s]", newIDs, err, movedID)
	}
}

func TestPruneTenantQuotaIDsPreservesLiveMatchingMemberUnderConcurrentWrite(t *testing.T) {
	env := newControlTestEnv(t, 1)
	ctx := context.Background()

	tenantA := "tenant-a"
	tenantB := "tenant-b"
	liveID := "qta_01J00000000000000000000041"
	movedID := "qta_01J00000000000000000000042"
	ghostID := "qta_01J00000000000000000000043"

	if err := env.entities.Create(ctx, domain.KindTenantQuota, makeTestTenantQuotaPayload(t, liveID, tenantA, 10, 2)); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindTenantQuota, makeTestTenantQuotaPayload(t, movedID, tenantB, 10, 2)); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{liveID, movedID, ghostID} {
		if err := env.entities.SyncTenantQuotaTenantIndex(ctx, id, "", tenantA); err != nil {
			t.Fatal(err)
		}
	}

	var pruneCalls atomic.Int32
	env.fake.mu.Lock()
	env.fake.onCommand = func(args []string) {
		if len(args) >= 2 && strings.EqualFold(args[0], "EVALSHA") && strings.EqualFold(args[1], ControlTenantQuotaIndexPrune.SHA) {
			pruneCalls.Add(1)
		}
	}
	env.fake.mu.Unlock()
	defer func() {
		env.fake.mu.Lock()
		env.fake.onCommand = nil
		env.fake.mu.Unlock()
	}()

	// Even if a stale caller attempts to prune liveID alongside movedID and ghostID,
	// atomic Lua recheck preserves liveID while removing movedID and ghostID.
	if err := env.entities.PruneTenantQuotaIDs(ctx, tenantA, liveID, movedID, ghostID); err != nil {
		t.Fatalf("PruneTenantQuotaIDs: %v", err)
	}
	if pruneCalls.Load() == 0 {
		t.Fatal("expected PruneTenantQuotaIDs to invoke ControlTenantQuotaIndexPrune")
	}
	remaining, _, err := env.entities.ListTenantQuotaIDs(ctx, tenantA, "", 10)
	if err != nil || !slices.Equal(remaining, []string{liveID}) {
		t.Fatalf("remaining tenantA ids=(%v, %v), want [%s]", remaining, err, liveID)
	}
}

func seed500TenantQuotas(tb testing.TB, client *redis.Client, store *EntityStore) (targetTenant, targetQuotaID string) {
	tb.Helper()
	ctx := context.Background()
	const totalQuotas = 500
	targetTenant = "tenant-0499"
	ids := seedRawEntitiesFast(tb, client, domain.KindTenantQuota, "qta", totalQuotas, func(id string, idx int) string {
		tenant := fmt.Sprintf("tenant-%04d", idx)
		return fmt.Sprintf(`{"id":%q,"schema_version":"1.0","revision":1,"created_at":"2026-12-22T10:00:00Z","updated_at":"2026-12-22T10:00:00Z","tenant_id":%q,"max_concurrent_jobs":10,"max_queued_jobs":50,"max_burst_spend_usd_24h":100,"max_api_rps":50,"max_active_ws_streams":10}`, id, tenant)
	})
	targetQuotaID = ids[totalQuotas-1]
	if _, err := store.BackfillTenantQuotaIndexes(ctx, 256); err != nil {
		tb.Fatalf("BackfillTenantQuotaIndexes: %v", err)
	}
	return targetTenant, targetQuotaID
}

func TestTenantQuotaLookupRTTReduction500Quotas(t *testing.T) {
	ctx := context.Background()
	_, client, store, hook := newScanBenchStore(t)
	targetTenant, wantQuotaID := seed500TenantQuotas(t, client, store)

	// Baseline ("before"): scan all 500 quotas with page size 100.
	hook.reset()
	cursor := ""
	beforeID := ""
	for {
		raws, next, err := store.Scan(ctx, domain.KindTenantQuota, cursor, 100)
		if err != nil {
			t.Fatal(err)
		}
		for _, raw := range raws {
			var q domain.TenantQuota
			if json.Unmarshal(raw, &q) == nil && q.TenantID == targetTenant {
				beforeID = q.ID
				break
			}
		}
		if beforeID != "" || next == "" {
			break
		}
		cursor = next
	}
	beforeRTTs := hook.roundTrips
	beforeCmds := hook.commands
	if beforeID != wantQuotaID {
		t.Fatalf("baseline mismatch: got %q want %q", beforeID, wantQuotaID)
	}

	// Indexed ("after") for configured tenant: 1 ZRANGE + 1 pipelined HMGet (2 RTTs, 2 cmds).
	hook.reset()
	ids, next, err := store.ListTenantQuotaIDs(ctx, targetTenant, "", 256)
	if err != nil || next != "" || !slices.Equal(ids, []string{wantQuotaID}) {
		t.Fatalf("ListTenantQuotaIDs=(%v, %q, %v), want [%s]", ids, next, err, wantQuotaID)
	}
	loaded, err := store.LoadTenantQuotasBatch(ctx, ids)
	if err != nil || len(loaded) != 1 || !loaded[0].Found || loaded[0].ID != wantQuotaID {
		t.Fatalf("LoadTenantQuotasBatch=(%+v, %v)", loaded, err)
	}
	afterConfiguredRTTs := hook.roundTrips
	afterConfiguredCmds := hook.commands

	// Indexed ("after") for unconfigured tenant: 1 ZRANGE, 0 entity loads (1 RTT, 1 cmd).
	hook.reset()
	unconfIDs, unconfNext, err := store.ListTenantQuotaIDs(ctx, "tenant-unconfigured", "", 256)
	if err != nil || len(unconfIDs) != 0 || unconfNext != "" {
		t.Fatalf("unconfigured ListTenantQuotaIDs=(%v, %q, %v)", unconfIDs, unconfNext, err)
	}
	afterUnconfRTTs := hook.roundTrips
	afterUnconfCmds := hook.commands

	t.Logf("500 quotas: before=%d RTTs (%d cmds), after_configured=%d RTTs (%d cmds), after_unconfigured=%d RTTs (%d cmds)",
		beforeRTTs, beforeCmds, afterConfiguredRTTs, afterConfiguredCmds, afterUnconfRTTs, afterUnconfCmds)

	if beforeCmds < 500 {
		t.Fatalf("expected baseline >= 500 commands, got %d", beforeCmds)
	}
	if afterConfiguredRTTs != 2 || afterConfiguredCmds != 2 {
		t.Fatalf("configured indexed lookup took %d RTTs / %d cmds, want 2 RTTs / 2 cmds", afterConfiguredRTTs, afterConfiguredCmds)
	}
	if afterUnconfRTTs != 1 || afterUnconfCmds != 1 {
		t.Fatalf("unconfigured indexed lookup took %d RTTs / %d cmds, want 1 RTT / 1 cmd", afterUnconfRTTs, afterUnconfCmds)
	}
}

func BenchmarkTenantQuotaLookup500(b *testing.B) {
	ctx := context.Background()
	_, client, store, hook := newScanBenchStore(b)
	targetTenant, wantQuotaID := seed500TenantQuotas(b, client, store)

	b.Run("Before_FullScan_Configured_500", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		hook.reset()
		for range b.N {
			cursor := ""
			matched := ""
			for {
				raws, next, err := store.Scan(ctx, domain.KindTenantQuota, cursor, 100)
				if err != nil {
					b.Fatal(err)
				}
				for _, raw := range raws {
					var q domain.TenantQuota
					if json.Unmarshal(raw, &q) == nil && q.TenantID == targetTenant {
						matched = q.ID
						break
					}
				}
				if matched != "" || next == "" {
					break
				}
				cursor = next
			}
			if matched != wantQuotaID {
				b.Fatalf("matched=%q want %q", matched, wantQuotaID)
			}
		}
		b.ReportMetric(float64(hook.roundTrips)/float64(b.N), "roundtrips/op")
		b.ReportMetric(float64(hook.commands)/float64(b.N), "cmds/op")
	})

	b.Run("Before_FullScan_Unconfigured_500", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		hook.reset()
		for range b.N {
			cursor := ""
			for {
				raws, next, err := store.Scan(ctx, domain.KindTenantQuota, cursor, 100)
				if err != nil {
					b.Fatal(err)
				}
				for _, raw := range raws {
					var q domain.TenantQuota
					_ = json.Unmarshal(raw, &q)
				}
				if next == "" {
					break
				}
				cursor = next
			}
		}
		b.ReportMetric(float64(hook.roundTrips)/float64(b.N), "roundtrips/op")
		b.ReportMetric(float64(hook.commands)/float64(b.N), "cmds/op")
	})

	b.Run("After_SecondaryIndex_Configured_500", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		hook.reset()
		for range b.N {
			ids, _, err := store.ListTenantQuotaIDs(ctx, targetTenant, "", 256)
			if err != nil {
				b.Fatal(err)
			}
			loaded, err := store.LoadTenantQuotasBatch(ctx, ids)
			if err != nil || len(loaded) != 1 || !loaded[0].Found {
				b.Fatalf("LoadTenantQuotasBatch=(%+v, %v)", loaded, err)
			}
			var q domain.TenantQuota
			if err := json.Unmarshal(loaded[0].Payload, &q); err != nil || q.ID != wantQuotaID {
				b.Fatalf("decode=%+v err=%v", q, err)
			}
		}
		b.ReportMetric(float64(hook.roundTrips)/float64(b.N), "roundtrips/op")
		b.ReportMetric(float64(hook.commands)/float64(b.N), "cmds/op")
	})

	b.Run("After_SecondaryIndex_Unconfigured_500", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		hook.reset()
		for range b.N {
			ids, _, err := store.ListTenantQuotaIDs(ctx, "tenant-unconfigured", "", 256)
			if err != nil || len(ids) != 0 {
				b.Fatalf("ListTenantQuotaIDs=(%v, %v)", ids, err)
			}
		}
		b.ReportMetric(float64(hook.roundTrips)/float64(b.N), "roundtrips/op")
		b.ReportMetric(float64(hook.commands)/float64(b.N), "cmds/op")
	})
}

func TestControlTenantQuotaIndexPruneEmptyCandidateList(t *testing.T) {
	env := newControlTestEnv(t, 1)
	ctx := context.Background()

	idxKey, err := TenantQuotaTenantIndexKey("tenant-empty")
	if err != nil {
		t.Fatal(err)
	}
	reply, err := env.entities.pin.Run(ctx, ControlTenantQuotaIndexPrune, []string{idxKey}, []any{"tenant-empty"}, env.entities.writePin)
	if err != nil {
		t.Fatalf("empty candidate list prune err=%v, want nil", err)
	}
	pruned, ok := reply.(int64)
	if !ok || pruned != 0 {
		t.Fatalf("empty candidate list prune reply=%v (%T), want int64(0)", reply, reply)
	}

	// Zero keys, empty tenant_id, or mismatched KEYS/ARGV counts still fail.
	if _, err := env.entities.pin.Run(ctx, ControlTenantQuotaIndexPrune, []string{}, []any{}, env.entities.writePin); err == nil {
		t.Fatal("zero keys err=nil, want error")
	}
	if _, err := env.entities.pin.Run(ctx, ControlTenantQuotaIndexPrune, []string{idxKey}, []any{""}, env.entities.writePin); !errors.Is(translateControl(err), ErrBadInput) {
		t.Fatalf("empty tenant_id err=%v, want ErrBadInput", err)
	}
	if _, err := env.entities.pin.Run(ctx, ControlTenantQuotaIndexPrune, []string{idxKey}, []any{"tenant-empty", "qta_01J00000000000000000000001"}, env.entities.writePin); !errors.Is(translateControl(err), ErrBadInput) {
		t.Fatalf("mismatched keys/args err=%v, want ErrBadInput", err)
	}
}

func TestTenantQuotaAtomicMutationsMaintainIndexAndRejectFailures(t *testing.T) {
	env := newControlTestEnv(t, 1)
	ctx := context.Background()

	id := "qta_01J00000000000000000000077"
	rawA := makeTestTenantQuotaPayload(t, id, "tenant-a", 10, 5)
	if err := env.entities.CreateTenantQuota(ctx, rawA, "tenant-a"); err != nil {
		t.Fatalf("CreateTenantQuota: %v", err)
	}
	idsA, _, err := env.entities.ListTenantQuotaIDs(ctx, "tenant-a", "", 10)
	if err != nil || !slices.Equal(idsA, []string{id}) {
		t.Fatalf("tenant-a after create=(%v, %v), want [%s]", idsA, err, id)
	}

	// Duplicate create fails atomically without polluting tenant-b index.
	rawB := makeTestTenantQuotaPayload(t, id, "tenant-b", 20, 5)
	if err := env.entities.CreateTenantQuota(ctx, rawB, "tenant-b"); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("duplicate CreateTenantQuota err=%v, want ErrAlreadyExists", err)
	}
	idsB, _, err := env.entities.ListTenantQuotaIDs(ctx, "tenant-b", "", 10)
	if err != nil || len(idsB) != 0 {
		t.Fatalf("tenant-b after failed create=(%v, %v), want empty", idsB, err)
	}

	// Save with wrong ifMatch fails atomically without moving index.
	_, rev, lifecycle, err := env.entities.LoadWithLifecycle(ctx, domain.KindTenantQuota, id)
	if err != nil || rev != 1 || lifecycle == "" {
		t.Fatalf("LoadWithLifecycle=(rev=%d life=%q err=%v)", rev, lifecycle, err)
	}
	if _, err := env.entities.SaveTenantQuotaWithJournal(ctx, rawB, 99, "tenant-a", "tenant-b", "mut-bad", json.RawMessage(`{"ok":1}`), time.Minute, lifecycle); !errors.Is(err, ErrRevisionMismatch) {
		t.Fatalf("bad ifMatch save err=%v, want ErrRevisionMismatch", err)
	}
	idsA, _, _ = env.entities.ListTenantQuotaIDs(ctx, "tenant-a", "", 10)
	idsB, _, _ = env.entities.ListTenantQuotaIDs(ctx, "tenant-b", "", 10)
	if !slices.Equal(idsA, []string{id}) || len(idsB) != 0 {
		t.Fatalf("indexes drifted after failed save: A=%v B=%v", idsA, idsB)
	}

	// Valid save atomically moves tenant-a -> tenant-b.
	nextRev, err := env.entities.SaveTenantQuotaWithJournal(ctx, rawB, 1, "tenant-a", "tenant-b", "mut-save", json.RawMessage(`{"ok":1}`), time.Minute, lifecycle)
	if err != nil || nextRev != 2 {
		t.Fatalf("SaveTenantQuotaWithJournal=(%d, %v), want (2, nil)", nextRev, err)
	}
	idsA, _, _ = env.entities.ListTenantQuotaIDs(ctx, "tenant-a", "", 10)
	idsB, _, _ = env.entities.ListTenantQuotaIDs(ctx, "tenant-b", "", 10)
	if len(idsA) != 0 || !slices.Equal(idsB, []string{id}) {
		t.Fatalf("indexes after save: A=%v B=%v, want [] [%s]", idsA, idsB, id)
	}

	// Remove with wrong ifMatch fails atomically without removing index member.
	if err := env.entities.RemoveTenantQuotaWithJournal(ctx, id, 1, "tenant-b", "mut-del-bad", json.RawMessage(`{"ok":1}`), time.Minute, lifecycle); !errors.Is(err, ErrRevisionMismatch) {
		t.Fatalf("bad ifMatch remove err=%v, want ErrRevisionMismatch", err)
	}
	idsB, _, _ = env.entities.ListTenantQuotaIDs(ctx, "tenant-b", "", 10)
	if !slices.Equal(idsB, []string{id}) {
		t.Fatalf("tenant-b drifted after failed remove: %v", idsB)
	}

	// Valid remove atomically deletes entity and index member.
	if err := env.entities.RemoveTenantQuotaWithJournal(ctx, id, 2, "tenant-b", "mut-del", json.RawMessage(`{"ok":1}`), time.Minute, lifecycle); err != nil {
		t.Fatalf("RemoveTenantQuotaWithJournal: %v", err)
	}
	if _, _, err := env.entities.Load(ctx, domain.KindTenantQuota, id); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Load after remove err=%v, want ErrNotFound", err)
	}
	idsB, _, _ = env.entities.ListTenantQuotaIDs(ctx, "tenant-b", "", 10)
	if len(idsB) != 0 {
		t.Fatalf("tenant-b after remove=%v, want empty", idsB)
	}
}

func TestSyncTenantQuotaTenantIndexUsesAtomicWritePinnedScript(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()

	tenantA := "tenant-sync-a"
	tenantB := "tenant-sync-b"
	id := "qta_01J00000000000000000000099"

	if err := env.entities.SyncTenantQuotaTenantIndex(ctx, id, "", tenantA); err != nil {
		t.Fatal(err)
	}

	var syncCalls atomic.Int32
	env.fake.mu.Lock()
	env.fake.onCommand = func(args []string) {
		if len(args) >= 2 && strings.EqualFold(args[0], "EVALSHA") && strings.EqualFold(args[1], ControlTenantQuotaIndexSync.SHA) {
			syncCalls.Add(1)
		}
	}
	env.fake.mu.Unlock()
	defer func() {
		env.fake.mu.Lock()
		env.fake.onCommand = nil
		env.fake.mu.Unlock()
	}()

	if err := env.entities.SyncTenantQuotaTenantIndex(ctx, id, tenantA, tenantB); err != nil {
		t.Fatalf("sync tenant index: %v", err)
	}
	if syncCalls.Load() == 0 {
		t.Fatal("expected SyncTenantQuotaTenantIndex to invoke ControlTenantQuotaIndexSync as one atomic script")
	}
	if ids, _, err := env.entities.ListTenantQuotaIDs(ctx, tenantA, "", 10); err != nil || len(ids) != 0 {
		t.Fatalf("old index still holds %v (err=%v), want empty", ids, err)
	}
	if ids, _, err := env.entities.ListTenantQuotaIDs(ctx, tenantB, "", 10); err != nil || len(ids) != 1 || ids[0] != id {
		t.Fatalf("new index = %v (err=%v), want [%s]", ids, err, id)
	}
}

func TestBackfillTenantQuotaIndexesCompleteMarkerUsesWritePinnedLua(t *testing.T) {
	f := newFakeServer(t)
	pin := NewStandalonePin(newClient(t, f.addr))
	entities, err := NewEntityStore(pin, newTestClock(), Pin{Local: 1, Replicas: 1, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	var completeCalls, waitaofCalls, plainSetCalls atomic.Int32
	f.mu.Lock()
	f.onCommand = func(args []string) {
		if len(args) == 0 {
			return
		}
		if strings.EqualFold(args[0], "EVALSHA") && len(args) >= 2 && strings.EqualFold(args[1], ControlTenantQuotaIndexBackfillComplete.SHA) {
			completeCalls.Add(1)
		}
		if strings.EqualFold(args[0], "WAITAOF") {
			waitaofCalls.Add(1)
		}
		if strings.EqualFold(args[0], "SET") && len(args) >= 2 && args[1] == TenantQuotaTenantIndexBackfillCompleteKey() {
			plainSetCalls.Add(1)
		}
	}
	f.mu.Unlock()
	defer func() {
		f.mu.Lock()
		f.onCommand = nil
		f.mu.Unlock()
	}()

	if _, err := entities.BackfillTenantQuotaIndexes(ctx, 16); err != nil {
		t.Fatalf("BackfillTenantQuotaIndexes: %v", err)
	}
	if completeCalls.Load() == 0 {
		t.Fatal("expected BackfillTenantQuotaIndexes to invoke ControlTenantQuotaIndexBackfillComplete")
	}
	if waitaofCalls.Load() == 0 {
		t.Fatal("expected writePin WAITAOF during tenant-quota backfill completion")
	}
	if plainSetCalls.Load() != 0 {
		t.Fatalf("unexpected plain SET calls on backfill marker: %d", plainSetCalls.Load())
	}

	// Verify durability failure on completion marker propagates ErrDurabilityNotMet.
	f2 := newFakeServer(t)
	f2.mu.Lock()
	f2.waitAOF = func(int, int, int64) []int64 { return []int64{0, 0} }
	f2.mu.Unlock()
	entities2, err := NewEntityStore(NewStandalonePin(newClient(t, f2.addr)), newTestClock(), Pin{Local: 1, Replicas: 1, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := entities2.BackfillTenantQuotaIndexes(ctx, 16); !errors.Is(err, ErrDurabilityNotMet) {
		t.Fatalf("BackfillTenantQuotaIndexes under WAITAOF=0,0 err=%v, want ErrDurabilityNotMet", err)
	}
}
