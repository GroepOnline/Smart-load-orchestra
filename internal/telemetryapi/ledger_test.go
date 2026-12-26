package telemetryapi

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func seedBudgetEntity(tb testing.TB, entities *memEntities, id string, updatedAt time.Time) {
	tb.Helper()
	b := domain.Budget{
		Envelope: domain.Envelope{
			ID:        id,
			Revision:  1,
			CreatedAt: updatedAt,
			UpdatedAt: updatedAt,
		},
		Limit: 1000000,
	}
	raw, err := json.Marshal(b)
	if err != nil {
		tb.Fatal(err)
	}
	if err := entities.Create(context.Background(), domain.KindBudget, raw); err != nil {
		tb.Fatal(err)
	}
}

func makeSettledMember(tsMs int64, resvID string) string {
	return fmt.Sprintf("%016d:%s", tsMs, resvID)
}

func TestListLedgerPaginationMultiBudgetIndexedAndLegacy(t *testing.T) {
	entities := newMemEntities()
	baseTime := time.UnixMilli(1700000000000).UTC()
	seedBudgetEntity(t, entities, "bud_01", baseTime)
	seedBudgetEntity(t, entities, "bud_02", baseTime)
	seedBudgetEntity(t, entities, "bud_03", baseTime)
	seedBudgetEntity(t, entities, "bud_04", baseTime)

	values := map[string]map[string]string{}
	zsets := map[string][]string{}

	addIndexed := func(budgetID string, count int, startMs int64) {
		sk, err := redisstore.BudgetSettledKey(budgetID)
		if err != nil {
			t.Fatal(err)
		}
		ik, err := redisstore.BudgetSettledIndexKey(budgetID)
		if err != nil {
			t.Fatal(err)
		}
		values[sk] = make(map[string]string, count)
		zsets[ik] = make([]string, 0, count)
		for i := range count {
			id := fmt.Sprintf("%s_r%02d", budgetID, i)
			ts := startMs + int64(i)*1000
			values[sk][id] = strconv.Itoa(i + 1)
			zsets[ik] = append(zsets[ik], makeSettledMember(ts, id))
		}
		sort.Strings(zsets[ik])
	}

	// bud_01: 5 indexed items; bud_02: empty; bud_03: 4 legacy (unindexed) items; bud_04: 3 indexed items.
	addIndexed("bud_01", 5, 1700001000000)
	legacyKey, err := redisstore.BudgetSettledKey("bud_03")
	if err != nil {
		t.Fatal(err)
	}
	values[legacyKey] = map[string]string{
		"leg_01": "11",
		"leg_02": "12",
		"leg_03": "13",
		"leg_04": "14",
	}
	addIndexed("bud_04", 3, 1700002000000)

	counts := &fakeRedisCounts{}
	slots := fakeSlots{values: values, zsets: zsets, counts: counts}
	logs, ledger, err := NewRedisReadModel(slots)
	if err != nil {
		t.Fatal(err)
	}
	svc, err := NewService(Config{
		PageLimit:                   3,
		MaxFilteredEventScanBatches: 16,
		TicketTTL:                   time.Minute,
		TicketTenant:                "telemetry",
		StreamPollInterval:          time.Millisecond,
		MutationIdempotencyTTL:      time.Minute,
		MaxBodyBytes:                1 << 20,
		LedgerMaxEntries:            10000,
		LedgerMinRetention:          24 * time.Hour,
	}, Dependencies{
		Entities:    entities,
		Logs:        logs,
		Ledger:      ledger,
		Tickets:     &memTickets{},
		Idempotency: &memIdem{},
		Clock:       fixedClock{},
	})
	if err != nil {
		t.Fatal(err)
	}
	h := authedHandler(t, svc)

	var got []telemetryhttp.LedgerRecord
	seen := map[string]bool{}
	var cursor string
	pages := 0
	for {
		path := "/v1/telemetry/ledger"
		if cursor != "" {
			path += "?cursor=" + url.QueryEscape(cursor)
		}
		rec := get(t, h, path)
		if rec.Code != http.StatusOK {
			t.Fatalf("page %d status=%d body=%s", pages, rec.Code, rec.Body.String())
		}
		var resp telemetryhttp.ListLedger200JSONResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode page %d: %v", pages, err)
		}
		if len(resp.Items) > 3 {
			t.Fatalf("page %d returned %d items, exceeds PageLimit=3", pages, len(resp.Items))
		}
		for _, item := range resp.Items {
			key := item.BudgetId + "/" + item.ItemId
			if seen[key] {
				t.Fatalf("duplicate ledger item %s", key)
			}
			seen[key] = true
			got = append(got, item)
		}
		pages++
		if resp.NextCursor == nil || *resp.NextCursor == "" {
			break
		}
		cursor = *resp.NextCursor
		if pages > 20 {
			t.Fatal("pagination did not terminate")
		}
	}

	if len(got) != 12 {
		t.Fatalf("got %d total ledger items, want 12: %+v", len(got), got)
	}
	// Verify deterministic order and OccurredAt semantics.
	if got[0].BudgetId != "bud_01" || got[0].ItemId != "bud_01_r00" || !got[0].OccurredAt.Equal(time.UnixMilli(1700001000000).UTC()) {
		t.Fatalf("unexpected first indexed record: %+v", got[0])
	}
	if got[5].BudgetId != "bud_03" || got[5].ItemId != "leg_01" || !got[5].OccurredAt.Equal(baseTime) {
		t.Fatalf("unexpected first legacy record: %+v", got[5])
	}
	if got[11].BudgetId != "bud_04" || got[11].ItemId != "bud_04_r02" || !got[11].OccurredAt.Equal(time.UnixMilli(1700002002000).UTC()) {
		t.Fatalf("unexpected last indexed record: %+v", got[11])
	}
	// HGetAll should only have been used for legacy bud_03 (2 pages touch bud_03), never for indexed bud_01/bud_04.
	if counts.hGetAll != 2 {
		t.Fatalf("unexpected hGetAll count=%d, want 2 (keys=%v)", counts.hGetAll, counts.hGetAllKeys)
	}
	for _, k := range counts.hGetAllKeys {
		if k != legacyKey {
			t.Fatalf("HGetAll called on non-legacy key %q, want only %q", k, legacyKey)
		}
	}
}

func TestListLedgerMixedIndexedAndLegacyBudget(t *testing.T) {
	t.Run("MixedMidPageAndExactBoundary", func(t *testing.T) {
		entities := newMemEntities()
		baseTime := time.UnixMilli(1700000000000).UTC()
		seedBudgetEntity(t, entities, "bud_mix_mid", baseTime)
		seedBudgetEntity(t, entities, "bud_mix_exact", baseTime)

		skMid, _ := redisstore.BudgetSettledKey("bud_mix_mid")
		ikMid, _ := redisstore.BudgetSettledIndexKey("bud_mix_mid")
		skExact, _ := redisstore.BudgetSettledKey("bud_mix_exact")
		ikExact, _ := redisstore.BudgetSettledIndexKey("bud_mix_exact")

		// bud_mix_mid: 2 indexed + 4 legacy (PageLimit=3 -> page 1 mixes indexed + legacy, page 2 continues legacy).
		// bud_mix_exact: 3 indexed + 2 legacy (PageLimit=3 -> page boundary lands right at end of index).
		values := map[string]map[string]string{
			skMid: {
				"0000_leg_01": "11",
				"leg_02":      "12",
				"leg_03":      "13",
				"leg_04":      "14",
				"new_01":      "21",
				"new_02":      "22",
			},
			skExact: {
				"0000_old_01": "31",
				"old_02":      "32",
				"idx_01":      "41",
				"idx_02":      "42",
				"idx_03":      "43",
			},
		}
		zsets := map[string][]string{
			ikMid: {
				makeSettledMember(1700001000000, "new_01"),
				makeSettledMember(1700001001000, "new_02"),
			},
			ikExact: {
				makeSettledMember(1700002000000, "idx_01"),
				makeSettledMember(1700002001000, "idx_02"),
				makeSettledMember(1700002002000, "idx_03"),
			},
		}

		logs, ledger, err := NewRedisReadModel(fakeSlots{values: values, zsets: zsets})
		if err != nil {
			t.Fatal(err)
		}
		svc, err := NewService(Config{
			PageLimit:                   3,
			MaxFilteredEventScanBatches: 16,
			TicketTTL:                   time.Minute,
			TicketTenant:                "telemetry",
			StreamPollInterval:          time.Millisecond,
			MutationIdempotencyTTL:      time.Minute,
			MaxBodyBytes:                1 << 20,
		}, Dependencies{
			Entities:    entities,
			Logs:        logs,
			Ledger:      ledger,
			Tickets:     &memTickets{},
			Idempotency: &memIdem{},
			Clock:       fixedClock{},
		})
		if err != nil {
			t.Fatal(err)
		}

		ctx := context.Background()
		var got []telemetryhttp.LedgerRecord
		seen := map[string]bool{}
		var cur *string
		for pages := 0; pages < 20; pages++ {
			p, err := svc.ListLedger(ctx, cur)
			if err != nil {
				t.Fatalf("page %d: %v", pages, err)
			}
			if len(p.Items) > 3 {
				t.Fatalf("page %d returned %d items, exceeds PageLimit=3", pages, len(p.Items))
			}
			for _, item := range p.Items {
				key := item.BudgetId + "/" + item.ItemId
				if seen[key] {
					t.Fatalf("duplicate ledger item %s", key)
				}
				seen[key] = true
				got = append(got, item)
			}
			if p.Next == nil || *p.Next == "" {
				break
			}
			cur = p.Next
		}

		wantOrder := []string{
			"bud_mix_exact/idx_01",
			"bud_mix_exact/idx_02",
			"bud_mix_exact/idx_03",
			"bud_mix_exact/0000_old_01",
			"bud_mix_exact/old_02",
			"bud_mix_mid/new_01",
			"bud_mix_mid/new_02",
			"bud_mix_mid/0000_leg_01",
			"bud_mix_mid/leg_02",
			"bud_mix_mid/leg_03",
			"bud_mix_mid/leg_04",
		}
		if len(got) != len(wantOrder) {
			t.Fatalf("got %d items, want %d: %+v", len(got), len(wantOrder), got)
		}
		for i, want := range wantOrder {
			if actual := got[i].BudgetId + "/" + got[i].ItemId; actual != want {
				t.Fatalf("item[%d]=%s, want %s", i, actual, want)
			}
		}
		if !got[0].OccurredAt.Equal(time.UnixMilli(1700002000000).UTC()) {
			t.Fatalf("indexed OccurredAt=%v, want 1700002000000", got[0].OccurredAt)
		}
		if !got[3].OccurredAt.Equal(baseTime) {
			t.Fatalf("legacy OccurredAt=%v, want %v", got[3].OccurredAt, baseTime)
		}
	})

	t.Run("NewIndexedSettlementDuringLegacyPagination", func(t *testing.T) {
		entities := newMemEntities()
		baseTime := time.UnixMilli(1700000000000).UTC()
		seedBudgetEntity(t, entities, "bud_mig", baseTime)

		sk, _ := redisstore.BudgetSettledKey("bud_mig")
		ik, _ := redisstore.BudgetSettledIndexKey("bud_mig")
		values := map[string]map[string]string{
			sk: {
				"leg_01": "1",
				"leg_02": "2",
				"leg_03": "3",
				"leg_04": "4",
			},
		}
		zsets := map[string][]string{}

		logs, ledger, err := NewRedisReadModel(fakeSlots{values: values, zsets: zsets})
		if err != nil {
			t.Fatal(err)
		}
		svc, err := NewService(Config{
			PageLimit:                   2,
			MaxFilteredEventScanBatches: 16,
			TicketTTL:                   time.Minute,
			TicketTenant:                "telemetry",
			StreamPollInterval:          time.Millisecond,
			MutationIdempotencyTTL:      time.Minute,
			MaxBodyBytes:                1 << 20,
		}, Dependencies{
			Entities:    entities,
			Logs:        logs,
			Ledger:      ledger,
			Tickets:     &memTickets{},
			Idempotency: &memIdem{},
			Clock:       fixedClock{},
		})
		if err != nil {
			t.Fatal(err)
		}

		ctx := context.Background()
		p1, err := svc.ListLedger(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(p1.Items) != 2 || p1.Items[0].ItemId != "leg_01" || p1.Items[1].ItemId != "leg_02" || p1.Next == nil {
			t.Fatalf("unexpected page 1: %+v", p1)
		}

		// A new indexed settlement arrives while the caller is mid-way through legacy pagination.
		values[sk]["new_01"] = "99"
		zsets[ik] = []string{makeSettledMember(1700003000000, "new_01")}

		p2, err := svc.ListLedger(ctx, p1.Next)
		if err != nil {
			t.Fatal(err)
		}
		if len(p2.Items) != 2 || p2.Items[0].ItemId != "leg_03" || p2.Items[1].ItemId != "leg_04" || p2.Next != nil {
			t.Fatalf("unexpected page 2 after concurrent indexed settle: %+v", p2)
		}
	})
}

func TestListLedgerMalformedCursorReturns400(t *testing.T) {
	svc, entities := env(t)
	seed(t, entities)
	h := authedHandler(t, svc)

	badCursors := []string{
		"not-valid-base64!!!",
		base64.RawURLEncoding.EncodeToString([]byte(`{}`)),
		base64.RawURLEncoding.EncodeToString([]byte(`{"b":""}`)),
		base64.RawURLEncoding.EncodeToString([]byte(`{"b":"bad{id"}`)),
		base64.RawURLEncoding.EncodeToString([]byte(`{"b":"bud_1","unknown":1}`)),
		base64.RawURLEncoding.EncodeToString([]byte(`{"b":"bud_1"}{}`)),
	}
	for _, bad := range badCursors {
		rec := get(t, h, "/v1/telemetry/ledger?cursor="+url.QueryEscape(bad))
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("cursor=%q status=%d body=%s, want 400", bad, rec.Code, rec.Body.String())
		}
		if !json.Valid(rec.Body.Bytes()) {
			t.Fatalf("cursor=%q invalid JSON body: %s", bad, rec.Body.String())
		}
		var prob map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &prob); err != nil || prob["code"] != "ERR_BAD_REQUEST" {
			t.Fatalf("cursor=%q body=%s, want ERR_BAD_REQUEST", bad, rec.Body.String())
		}
	}
}

func TestListLedgerDeletedBudgetMidCursorAndConcurrentPrune(t *testing.T) {
	entities := newMemEntities()
	baseTime := time.UnixMilli(1700000000000).UTC()
	seedBudgetEntity(t, entities, "bud_02", baseTime)

	sk2, _ := redisstore.BudgetSettledKey("bud_02")
	ik2, _ := redisstore.BudgetSettledIndexKey("bud_02")
	// Include a concurrently pruned member (missing from settled hash) followed by two live members.
	slots := fakeSlots{
		values: map[string]map[string]string{
			sk2: {"live_1": "7", "live_2": "9"},
		},
		zsets: map[string][]string{
			ik2: {
				makeSettledMember(1700000001000, "pruned_1"),
				makeSettledMember(1700000002000, "live_1"),
				makeSettledMember(1700000003000, "live_2"),
			},
		},
	}
	logs, ledger, err := NewRedisReadModel(slots)
	if err != nil {
		t.Fatal(err)
	}
	// Wrap memEntities so Load returns redisstore.ErrNotFound for deleted budgets.
	notFoundEntities := &notFoundMemEntities{memEntities: entities}
	svc, err := NewService(Config{
		PageLimit:                   2,
		MaxFilteredEventScanBatches: 16,
		TicketTTL:                   time.Minute,
		TicketTenant:                "telemetry",
		StreamPollInterval:          time.Millisecond,
		MutationIdempotencyTTL:      time.Minute,
		MaxBodyBytes:                1 << 20,
	}, Dependencies{
		Entities:    notFoundEntities,
		Logs:        logs,
		Ledger:      ledger,
		Tickets:     &memTickets{},
		Idempotency: &memIdem{},
		Clock:       fixedClock{},
	})
	if err != nil {
		t.Fatal(err)
	}
	// Cursor points mid-budget inside deleted bud_01 -> must seamlessly continue to bud_02 and skip pruned_1.
	tok := encodeLedgerCursor(ledgerCursor{BudgetID: "bud_01", Member: makeSettledMember(1700000000000, "old")})
	p, err := svc.ListLedger(context.Background(), &tok)
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Items) != 2 || p.Items[0].ItemId != "live_1" || p.Items[1].ItemId != "live_2" || p.Next != nil {
		t.Fatalf("unexpected page: %+v", p)
	}
}

type notFoundMemEntities struct {
	*memEntities
}

func (m *notFoundMemEntities) Load(ctx context.Context, kind domain.EntityKind, id string) (json.RawMessage, int64, error) {
	raw, rev, err := m.memEntities.Load(ctx, kind, id)
	if err != nil {
		return nil, 0, redisstore.ErrNotFound
	}
	return raw, rev, nil
}

func TestConfigRejectsNegativeLedgerRetention(t *testing.T) {
	entities := newMemEntities()
	deps := Dependencies{Entities: entities, Logs: memLogs{}, Ledger: memLedger{}, Tickets: &memTickets{}, Idempotency: &memIdem{}, Clock: fixedClock{}}
	base := Config{PageLimit: 2, MaxFilteredEventScanBatches: 16, TicketTTL: time.Minute, TicketTenant: "telemetry", StreamPollInterval: time.Millisecond, MutationIdempotencyTTL: time.Minute, MaxBodyBytes: 1 << 20}
	badMax := base
	badMax.LedgerMaxEntries = -1
	if _, err := NewService(badMax, deps); err == nil {
		t.Fatal("negative LedgerMaxEntries accepted")
	}
	badRet := base
	badRet.LedgerMinRetention = -time.Millisecond
	if _, err := NewService(badRet, deps); err == nil {
		t.Fatal("negative LedgerMinRetention accepted")
	}
}

func seedLargeLedgerFixture(tb testing.TB, budgets, settledPerBudget int) (*memEntities, map[string]map[string]string, map[string][]string) {
	tb.Helper()
	entities := newMemEntities()
	baseTime := time.UnixMilli(1700000000000).UTC()
	values := make(map[string]map[string]string, budgets)
	zsets := make(map[string][]string, budgets)
	for b := range budgets {
		budgetID := fmt.Sprintf("bud_%02d", b)
		seedBudgetEntity(tb, entities, budgetID, baseTime)
		sk, err := redisstore.BudgetSettledKey(budgetID)
		if err != nil {
			tb.Fatal(err)
		}
		ik, err := redisstore.BudgetSettledIndexKey(budgetID)
		if err != nil {
			tb.Fatal(err)
		}
		h := make(map[string]string, settledPerBudget)
		z := make([]string, settledPerBudget)
		for i := range settledPerBudget {
			resvID := fmt.Sprintf("r_%05d", i)
			h[resvID] = "1"
			z[i] = makeSettledMember(1700000000000+int64(i), resvID)
		}
		values[sk] = h
		zsets[ik] = z
	}
	return entities, values, zsets
}

func TestListLedgerRegression20Budgets5000Settled(t *testing.T) {
	const (
		budgets          = 20
		settledPerBudget = 5000
		pageLimit        = 20
	)
	entities, values, zsets := seedLargeLedgerFixture(t, budgets, settledPerBudget)
	counts := &fakeRedisCounts{}
	slots := fakeSlots{values: values, zsets: zsets, counts: counts}
	logs, ledger, err := NewRedisReadModel(slots)
	if err != nil {
		t.Fatal(err)
	}
	svc, err := NewService(Config{
		PageLimit:                   pageLimit,
		MaxFilteredEventScanBatches: 16,
		TicketTTL:                   time.Minute,
		TicketTenant:                "telemetry",
		StreamPollInterval:          time.Millisecond,
		MutationIdempotencyTTL:      time.Minute,
		MaxBodyBytes:                1 << 20,
	}, Dependencies{
		Entities:    entities,
		Logs:        logs,
		Ledger:      ledger,
		Tickets:     &memTickets{},
		Idempotency: &memIdem{},
		Clock:       fixedClock{},
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	p1, err := svc.ListLedger(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(p1.Items) != pageLimit {
		t.Fatalf("page 1 len=%d, want %d", len(p1.Items), pageLimit)
	}
	if p1.Next == nil || *p1.Next == "" {
		t.Fatal("page 1 missing next cursor")
	}
	if counts.hGetAll != 0 {
		t.Fatalf("expected 0 HGetAll calls on indexed budgets, got %d", counts.hGetAll)
	}
	if counts.zRangeArgs != 1 || counts.hMGet != 1 {
		t.Fatalf("expected 1 ZRangeArgs + 1 HMGet for first budget filling page, got zRangeArgs=%d hMGet=%d", counts.zRangeArgs, counts.hMGet)
	}

	// Follow next cursor and confirm page 2 starts immediately at r_00020 with 0 HGetAll.
	p2, err := svc.ListLedger(ctx, p1.Next)
	if err != nil {
		t.Fatal(err)
	}
	if len(p2.Items) != pageLimit {
		t.Fatalf("page 2 len=%d, want %d", len(p2.Items), pageLimit)
	}
	if p2.Items[0].ItemId != "r_00020" || p2.Items[pageLimit-1].ItemId != "r_00039" {
		t.Fatalf("unexpected page 2 range: first=%s last=%s", p2.Items[0].ItemId, p2.Items[pageLimit-1].ItemId)
	}
	if counts.hGetAll != 0 {
		t.Fatalf("expected 0 HGetAll calls after page 2, got %d", counts.hGetAll)
	}
}

func BenchmarkListLedger_20Budgets5000Settled(b *testing.B) {
	const (
		budgets          = 20
		settledPerBudget = 5000
		pageLimit        = 20
	)
	ctx := context.Background()
	entities, values, zsets := seedLargeLedgerFixture(b, budgets, settledPerBudget)

	b.Run("IndexedSettledPage", func(b *testing.B) {
		counts := &fakeRedisCounts{}
		slots := fakeSlots{values: values, zsets: zsets, counts: counts}
		logs, ledger, err := NewRedisReadModel(slots)
		if err != nil {
			b.Fatal(err)
		}
		svc, err := NewService(Config{
			PageLimit:                   pageLimit,
			MaxFilteredEventScanBatches: 16,
			TicketTTL:                   time.Minute,
			TicketTenant:                "telemetry",
			StreamPollInterval:          time.Millisecond,
			MutationIdempotencyTTL:      time.Minute,
			MaxBodyBytes:                1 << 20,
		}, Dependencies{
			Entities:    entities,
			Logs:        logs,
			Ledger:      ledger,
			Tickets:     &memTickets{},
			Idempotency: &memIdem{},
			Clock:       fixedClock{},
		})
		if err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			p, err := svc.ListLedger(ctx, nil)
			if err != nil {
				b.Fatal(err)
			}
			if len(p.Items) != pageLimit {
				b.Fatalf("len=%d, want %d", len(p.Items), pageLimit)
			}
		}
		b.ReportMetric(float64(counts.total())/float64(b.N), "valkey-cmds/op")
		b.ReportMetric(float64(counts.hGetAll)/float64(b.N), "hgetall/op")
	})

	b.Run("LegacyUnboundedHGetAll", func(b *testing.B) {
		counts := &fakeRedisCounts{}
		slots := fakeSlots{values: values, counts: counts}
		_, ledger, err := NewRedisReadModel(slots)
		if err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			raws, _, err := entities.Scan(ctx, domain.KindBudget, "", pageLimit)
			if err != nil {
				b.Fatal(err)
			}
			items := make([]telemetryhttp.LedgerRecord, 0)
			for _, raw := range raws {
				var budget domain.Budget
				if err := json.Unmarshal(raw, &budget); err != nil {
					b.Fatal(err)
				}
				settled, err := ledger.Settled(ctx, budget.ID)
				if err != nil {
					b.Fatal(err)
				}
				ids := make([]string, 0, len(settled))
				for id := range settled {
					ids = append(ids, id)
				}
				sort.Strings(ids)
				for _, id := range ids {
					units, err := strconv.Atoi(settled[id])
					if err != nil {
						continue
					}
					items = append(items, telemetryhttp.LedgerRecord{BudgetId: budget.ID, ItemId: id, Units: units, OccurredAt: budget.UpdatedAt})
				}
			}
			if len(items) != budgets*settledPerBudget {
				b.Fatalf("len=%d, want %d", len(items), budgets*settledPerBudget)
			}
		}
		b.ReportMetric(float64(counts.total())/float64(b.N), "valkey-cmds/op")
		b.ReportMetric(float64(counts.hGetAll)/float64(b.N), "hgetall/op")
	})
}

func TestSettledPageErrorBranches(t *testing.T) {
	ctx := context.Background()
	errBoom := errors.New("boom")

	_, ledger, err := NewRedisReadModel(fakeSlots{cmdableErr: errBoom})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := ledger.SettledPage(ctx, "bud_1", "", 10); !errors.Is(err, errBoom) {
		t.Fatalf("cmdableErr: got %v, want %v", err, errBoom)
	}
	if _, _, err := ledger.SettledPage(ctx, "bad{id", "", 10); err == nil {
		t.Fatal("bad budget id accepted")
	}
	if items, more, err := ledger.SettledPage(ctx, "bud_1", "", 0); err != nil || len(items) != 0 || more {
		t.Fatalf("limit=0: items=%v more=%v err=%v", items, more, err)
	}

	sk, _ := redisstore.BudgetSettledKey("bud_1")
	ik, _ := redisstore.BudgetSettledIndexKey("bud_1")
	for name, slots := range map[string]fakeSlots{
		"zrange":  {zrangeArgsErr: errBoom},
		"hmget":   {zsets: map[string][]string{ik: {makeSettledMember(1700000000000, "r1")}}, hmgetErr: errBoom},
		"zcard":   {zcardErr: errBoom},
		"hlen":    {hlenErr: errBoom},
		"hgetall": {values: map[string]map[string]string{sk: {"r1": "1"}}, hgetallErr: errBoom},
	} {
		_, l, err := NewRedisReadModel(slots)
		if err != nil {
			t.Fatal(err)
		}
		after := ""
		if name == "zcard" {
			after = makeSettledMember(1700000000000, "r1")
		}
		if _, _, err := l.SettledPage(ctx, "bud_1", after, 10); !errors.Is(err, errBoom) {
			t.Fatalf("%s: got %v, want %v", name, err, errBoom)
		}
	}
}
