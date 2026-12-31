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

func makeEventTriggerJSON(t *testing.T, id, tenantID string, source domain.EventTriggerSource, enabled bool) json.RawMessage {
	t.Helper()
	now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	trg := domain.EventTrigger{
		ID:            id,
		SchemaVersion: domain.SchemaV1,
		Revision:      1,
		CreatedAt:     now,
		UpdatedAt:     now,
		Name:          "trg-" + id,
		TenantID:      tenantID,
		Enabled:       enabled,
		EventSource:   source,
		EventTypes:    []string{"spoor.alert.*"},
	}
	raw, err := json.Marshal(trg)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestEventTriggerEnabledIndexSameSlotKeys(t *testing.T) {
	entKey, err := EntitySlotKey(domain.KindEventTrigger, "trg_01J00000000000000000000001")
	if err != nil {
		t.Fatalf("EntitySlotKey: %v", err)
	}
	idxKey, err := EntityIndexKey(domain.KindEventTrigger)
	if err != nil {
		t.Fatalf("EntityIndexKey: %v", err)
	}
	lifeKey, err := EntityLifecycleKey(domain.KindEventTrigger, "trg_01J00000000000000000000001")
	if err != nil {
		t.Fatalf("EntityLifecycleKey: %v", err)
	}
	whKey, err := EventTriggerEnabledIndexKey(domain.EventTriggerSourceWebhook, "tenant-a")
	if err != nil {
		t.Fatalf("EventTriggerEnabledIndexKey(webhook): %v", err)
	}
	intKey, err := EventTriggerEnabledIndexKey(domain.EventTriggerSourceInternalEvent, "tenant-a")
	if err != nil {
		t.Fatalf("EventTriggerEnabledIndexKey(internal): %v", err)
	}
	if whKey == intKey {
		t.Fatalf("expected distinct keys for webhook vs internal_event, got %q", whKey)
	}
	allKeys := []string{
		entKey,
		idxKey,
		lifeKey,
		whKey,
		intKey,
		EventTriggerEnabledNoopIndexKey(),
		EventTriggerEnabledIndexBackfillCompleteKey(),
	}
	if err := AssertSameSlot(allKeys); err != nil {
		t.Fatalf("AssertSameSlot failed: %v", err)
	}
	if _, err := EventTriggerEnabledIndexKey("invalid", "tenant-a"); !errors.Is(err, ErrKey) {
		t.Fatalf("invalid source err=%v, want ErrKey", err)
	}
	if _, err := EventTriggerEnabledIndexKey(domain.EventTriggerSourceWebhook, ""); !errors.Is(err, ErrKey) {
		t.Fatalf("empty tenant err=%v, want ErrKey", err)
	}
}

func TestEventTriggerEnabledIndexLifecycleAndTransitions(t *testing.T) {
	env := newControlTestEnv(t, 4)
	ctx := context.Background()
	id1 := "trg_01J00000000000000000000001"
	id2 := "trg_01J00000000000000000000002"
	journal := json.RawMessage(`{"ev":"mutate"}`)

	// 1. Create enabled webhook trigger for tenant-a -> indexed.
	if err := env.entities.Create(ctx, domain.KindEventTrigger, makeEventTriggerJSON(t, id1, "tenant-a", domain.EventTriggerSourceWebhook, true)); err != nil {
		t.Fatalf("Create(id1): %v", err)
	}
	// 2. Create disabled webhook trigger for tenant-a -> NOT indexed.
	if err := env.entities.Create(ctx, domain.KindEventTrigger, makeEventTriggerJSON(t, id2, "tenant-a", domain.EventTriggerSourceWebhook, false)); err != nil {
		t.Fatalf("Create(id2): %v", err)
	}

	ids, next, err := env.entities.ListEnabledEventTriggerIDs(ctx, domain.EventTriggerSourceWebhook, "tenant-a", "", 10)
	if err != nil || next != "" || !slices.Equal(ids, []string{id1}) {
		t.Fatalf("ListEnabledEventTriggerIDs initial = %v next=%q err=%v, want [%s]", ids, next, err, id1)
	}

	// 3. SaveWithJournal: disable id1 -> removed from index; CAS mismatch leaves index intact.
	if _, err := env.entities.SaveWithJournal(ctx, domain.KindEventTrigger, makeEventTriggerJSON(t, id1, "tenant-a", domain.EventTriggerSourceWebhook, false), 99, "mut_bad", journal, time.Minute, "1"); !errors.Is(err, ErrRevisionMismatch) {
		t.Fatalf("SaveWithJournal bad CAS err=%v, want ErrRevisionMismatch", err)
	}
	rev, err := env.entities.SaveWithJournal(ctx, domain.KindEventTrigger, makeEventTriggerJSON(t, id1, "tenant-a", domain.EventTriggerSourceWebhook, false), 1, "mut_dis", journal, time.Minute, "1")
	if err != nil || rev != 2 {
		t.Fatalf("SaveWithJournal disable rev=%d err=%v", rev, err)
	}
	ids, _, err = env.entities.ListEnabledEventTriggerIDs(ctx, domain.EventTriggerSourceWebhook, "tenant-a", "", 10)
	if err != nil || len(ids) != 0 {
		t.Fatalf("expected empty index after disable, got %v err=%v", ids, err)
	}

	// 4. Save (ImportConfig path): re-enable id1 and move to internal_event + tenant-b.
	rev, err = env.entities.Save(ctx, domain.KindEventTrigger, makeEventTriggerJSON(t, id1, "tenant-b", domain.EventTriggerSourceInternalEvent, true), rev)
	if err != nil || rev != 3 {
		t.Fatalf("Save move rev=%d err=%v", rev, err)
	}
	ids, _, err = env.entities.ListEnabledEventTriggerIDs(ctx, domain.EventTriggerSourceInternalEvent, "tenant-b", "", 10)
	if err != nil || !slices.Equal(ids, []string{id1}) {
		t.Fatalf("expected id1 in (internal_event, tenant-b), got %v err=%v", ids, err)
	}

	// 5. LoadEventTriggersBatch returns found + missing in positional order.
	loaded, err := env.entities.LoadEventTriggersBatch(ctx, []string{id1, "trg_01J00000000000000000000099", id2})
	if err != nil || len(loaded) != 3 {
		t.Fatalf("LoadEventTriggersBatch len=%d err=%v", len(loaded), err)
	}
	if !loaded[0].Found || loaded[1].Found || !loaded[2].Found {
		t.Fatalf("unexpected Found flags: %+v", loaded)
	}

	// 6. RemoveWithJournal removes id1 from index; Remove deletes id2 cleanly.
	if err := env.entities.RemoveWithJournal(ctx, domain.KindEventTrigger, id1, rev, "mut_rm", journal, time.Minute, "1"); err != nil {
		t.Fatalf("RemoveWithJournal(id1): %v", err)
	}
	ids, _, err = env.entities.ListEnabledEventTriggerIDs(ctx, domain.EventTriggerSourceInternalEvent, "tenant-b", "", 10)
	if err != nil || len(ids) != 0 {
		t.Fatalf("expected empty index after RemoveWithJournal, got %v err=%v", ids, err)
	}
	if err := env.entities.Remove(ctx, domain.KindEventTrigger, id2, 1); err != nil {
		t.Fatalf("Remove(id2): %v", err)
	}
}

func TestEventTriggerEnabledIndexPrune(t *testing.T) {
	env := newControlTestEnv(t, 4)
	ctx := context.Background()
	liveID := "trg_01J00000000000000000000010"
	disabledID := "trg_01J00000000000000000000011"
	missingID := "trg_01J00000000000000000000012"

	if err := env.entities.Create(ctx, domain.KindEventTrigger, makeEventTriggerJSON(t, liveID, "tenant-a", domain.EventTriggerSourceWebhook, true)); err != nil {
		t.Fatalf("Create(live): %v", err)
	}
	if err := env.entities.Create(ctx, domain.KindEventTrigger, makeEventTriggerJSON(t, disabledID, "tenant-a", domain.EventTriggerSourceWebhook, false)); err != nil {
		t.Fatalf("Create(disabled): %v", err)
	}

	// Inject stale members directly into the fake ZSET.
	idxKey, err := EventTriggerEnabledIndexKey(domain.EventTriggerSourceWebhook, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	env.fake.Mu.Lock()
	env.fake.ZSet(idxKey)[disabledID] = 0
	env.fake.ZSet(idxKey)[missingID] = 0
	env.fake.Mu.Unlock()

	if err := env.entities.PruneEnabledEventTriggerIDs(ctx, domain.EventTriggerSourceWebhook, "tenant-a", liveID, disabledID, missingID); err != nil {
		t.Fatalf("PruneEnabledEventTriggerIDs: %v", err)
	}
	ids, _, err := env.entities.ListEnabledEventTriggerIDs(ctx, domain.EventTriggerSourceWebhook, "tenant-a", "", 10)
	if err != nil || !slices.Equal(ids, []string{liveID}) {
		t.Fatalf("after prune got %v err=%v, want [%s]", ids, err, liveID)
	}
}

func TestBackfillEventTriggerIndexesIdempotent(t *testing.T) {
	env := newControlTestEnv(t, 4)
	ctx := context.Background()
	idEnabled := "trg_01J00000000000000000000020"
	idDisabled := "trg_01J00000000000000000000021"

	if err := env.entities.Create(ctx, domain.KindEventTrigger, makeEventTriggerJSON(t, idEnabled, "tenant-a", domain.EventTriggerSourceWebhook, true)); err != nil {
		t.Fatalf("Create(enabled): %v", err)
	}
	if err := env.entities.Create(ctx, domain.KindEventTrigger, makeEventTriggerJSON(t, idDisabled, "tenant-a", domain.EventTriggerSourceWebhook, false)); err != nil {
		t.Fatalf("Create(disabled): %v", err)
	}

	// Wipe secondary index to simulate pre-existing legacy data before backfill.
	idxKey, _ := EventTriggerEnabledIndexKey(domain.EventTriggerSourceWebhook, "tenant-a")
	env.fake.Mu.Lock()
	delete(env.fake.ZSets, idxKey)
	env.fake.Mu.Unlock()

	done, err := env.entities.EventTriggerEnabledIndexBackfillCompleted(ctx)
	if err != nil || done {
		t.Fatalf("before backfill completed=%v err=%v, want false", done, err)
	}
	if _, err := env.entities.BackfillEventTriggerIndexes(ctx, 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("BackfillEventTriggerIndexes(0) err=%v, want ErrBadInput", err)
	}

	report, err := env.entities.BackfillEventTriggerIndexes(ctx, 1)
	if err != nil {
		t.Fatalf("BackfillEventTriggerIndexes: %v", err)
	}
	if report.AlreadyCompleted || report.Scanned != 2 || report.Indexed != 1 || report.Skipped != 0 {
		t.Fatalf("unexpected report: %+v", report)
	}
	ids, _, err := env.entities.ListEnabledEventTriggerIDs(ctx, domain.EventTriggerSourceWebhook, "tenant-a", "", 10)
	if err != nil || !slices.Equal(ids, []string{idEnabled}) {
		t.Fatalf("indexed ids = %v err=%v, want [%s]", ids, err, idEnabled)
	}

	done, err = env.entities.EventTriggerEnabledIndexBackfillCompleted(ctx)
	if err != nil || !done {
		t.Fatalf("after backfill completed=%v err=%v, want true", done, err)
	}
	second, err := env.entities.BackfillEventTriggerIndexes(ctx, 10)
	if err != nil || !second.AlreadyCompleted || second.Scanned != 0 {
		t.Fatalf("second backfill = %+v err=%v, want AlreadyCompleted=true", second, err)
	}

	// Malformed completion marker fails closed with ErrBadInput.
	env.fake.Mu.Lock()
	env.fake.Hash(EventTriggerEnabledIndexBackfillCompleteKey())["__str__"] = "corrupt"
	env.fake.Mu.Unlock()
	if _, err := env.entities.BackfillEventTriggerIndexes(ctx, 10); !errors.Is(err, ErrBadInput) {
		t.Fatalf("malformed marker err=%v, want ErrBadInput", err)
	}
}

func TestEventTriggerEnabledIndexValidationAndErrorPaths(t *testing.T) {
	env := newControlTestEnv(t, 4)
	ctx := context.Background()
	missingID := "trg_01J00000000000000000000030"
	liveID := "trg_01J00000000000000000000031"
	journal := json.RawMessage(`{"ev":"mutate"}`)

	// Guards reject invalid inputs and empty prune before touching s.store.
	var nilIdx *eventTriggerIndexStore
	if _, _, err := nilIdx.ListEnabledEventTriggerIDs(ctx, domain.EventTriggerSourceWebhook, "tenant-a", "{bad}", 10); !errors.Is(err, ErrBadInput) {
		t.Fatalf("nil-store ListEnabledEventTriggerIDs bad cursor err=%v, want ErrBadInput", err)
	}
	if _, _, err := nilIdx.ListEnabledEventTriggerIDs(ctx, "unknown", "tenant-a", "", 10); !errors.Is(err, ErrBadInput) {
		t.Fatalf("nil-store ListEnabledEventTriggerIDs invalid source err=%v, want ErrBadInput", err)
	}
	if err := nilIdx.PruneEnabledEventTriggerIDs(ctx, domain.EventTriggerSourceWebhook, "tenant-a"); err != nil {
		t.Fatalf("nil-store PruneEnabledEventTriggerIDs empty err=%v, want nil", err)
	}
	if err := nilIdx.PruneEnabledEventTriggerIDs(ctx, "unknown", "tenant-a", "trg_1"); !errors.Is(err, ErrBadInput) {
		t.Fatalf("nil-store PruneEnabledEventTriggerIDs invalid source err=%v, want ErrBadInput", err)
	}

	if _, _, err := env.entities.ListEnabledEventTriggerIDs(ctx, domain.EventTriggerSourceWebhook, "tenant-a", "bad{cursor}", 10); !errors.Is(err, ErrBadInput) {
		t.Fatalf("ListEnabledEventTriggerIDs bad cursor err=%v, want ErrBadInput", err)
	}
	if _, _, err := env.entities.ListEnabledEventTriggerIDs(ctx, "invalid", "tenant-a", "", 10); !errors.Is(err, ErrBadInput) {
		t.Fatalf("ListEnabledEventTriggerIDs invalid source err=%v, want ErrBadInput", err)
	}
	if err := env.entities.PruneEnabledEventTriggerIDs(ctx, domain.EventTriggerSourceWebhook, "tenant-a"); err != nil {
		t.Fatalf("PruneEnabledEventTriggerIDs empty ids err=%v, want nil", err)
	}
	if err := env.entities.PruneEnabledEventTriggerIDs(ctx, "invalid", "tenant-a", liveID); !errors.Is(err, ErrBadInput) {
		t.Fatalf("PruneEnabledEventTriggerIDs invalid source err=%v, want ErrBadInput", err)
	}
	if err := env.entities.PruneEnabledEventTriggerIDs(ctx, domain.EventTriggerSourceWebhook, "tenant-a", "bad{id}"); !errors.Is(err, ErrBadInput) {
		t.Fatalf("PruneEnabledEventTriggerIDs bad id err=%v, want ErrBadInput", err)
	}

	// Missing entity errors across Save/Remove/Journal paths.
	missingPayload := makeEventTriggerJSON(t, missingID, "tenant-a", domain.EventTriggerSourceWebhook, true)
	if _, err := env.entities.Save(ctx, domain.KindEventTrigger, missingPayload, 1); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Save missing err=%v, want ErrNotFound", err)
	}
	if err := env.entities.Remove(ctx, domain.KindEventTrigger, missingID, 1); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Remove missing err=%v, want ErrNotFound", err)
	}
	if _, err := env.entities.SaveWithJournal(ctx, domain.KindEventTrigger, missingPayload, 1, "mut_1", journal, time.Minute, "1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("SaveWithJournal missing err=%v, want ErrNotFound", err)
	}
	if err := env.entities.RemoveWithJournal(ctx, domain.KindEventTrigger, missingID, 1, "mut_2", journal, time.Minute, "1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("RemoveWithJournal missing err=%v, want ErrNotFound", err)
	}

	// CAS mismatch on Save and corrupt existing payload fallback on Save.
	livePayload := makeEventTriggerJSON(t, liveID, "tenant-a", domain.EventTriggerSourceWebhook, true)
	if err := env.entities.Create(ctx, domain.KindEventTrigger, livePayload); err != nil {
		t.Fatalf("Create(liveID): %v", err)
	}
	if _, err := env.entities.Save(ctx, domain.KindEventTrigger, livePayload, 99); !errors.Is(err, ErrRevisionMismatch) {
		t.Fatalf("Save bad CAS err=%v, want ErrRevisionMismatch", err)
	}
	entKey, err := EntitySlotKey(domain.KindEventTrigger, liveID)
	if err != nil {
		t.Fatal(err)
	}
	env.fake.Mu.Lock()
	env.fake.Hash(entKey)["payload"] = "{corrupt"
	env.fake.Mu.Unlock()
	if rev, err := env.entities.Save(ctx, domain.KindEventTrigger, livePayload, 1); err != nil || rev != 2 {
		t.Fatalf("Save after corrupt payload rev=%d err=%v, want rev=2 nil", rev, err)
	}
	// Invalid payload decoding in helper returns ErrBadInput.
	if _, err := eventTriggerIndexSpecFromPayload(json.RawMessage(`{corrupt`)); !errors.Is(err, ErrBadInput) {
		t.Fatalf("eventTriggerIndexSpecFromPayload corrupt err=%v, want ErrBadInput", err)
	}
}

func TestBackfillEventTriggerIndexesEdgeAndRetryCases(t *testing.T) {
	env := newControlTestEnv(t, 4)
	ctx := context.Background()

	// resolveEventTriggerBackfillTarget invalid shapes.
	invalidBackfillRows := []string{
		`{bad`,
		`{"id":"","tenant_id":"t","enabled":true,"event_source":"webhook"}`,
		`{"id":"trg_1","enabled":true,"event_source":"webhook"}`,
		`{"id":"trg_1","tenant_id":"tenant-a","enabled":true,"event_source":"unknown"}`,
		`{"id":"bad{id}","tenant_id":"t","enabled":true,"event_source":"webhook"}`,
	}
	for _, raw := range invalidBackfillRows {
		if _, ok := resolveEventTriggerBackfillTarget(json.RawMessage(raw)); ok {
			t.Fatalf("expected invalid row %s to fail target resolution", raw)
		}
	}

	// Unresolvable raw JSON is skipped.
	indexed, skipped, err := env.entities.backfillOneEventTriggerIndexEntry(ctx, json.RawMessage(`{bad`))
	if err != nil || indexed || !skipped {
		t.Fatalf("corrupt raw backfill = (%v,%v,%v), want (false,true,nil)", indexed, skipped, err)
	}

	// Deleted entity between scan and Lua returns unindexed without error.
	ghostRaw := makeEventTriggerJSON(t, "trg_01J00000000000000000000040", "tenant-a", domain.EventTriggerSourceWebhook, true)
	indexed, skipped, err = env.entities.backfillOneEventTriggerIndexEntry(ctx, ghostRaw)
	if err != nil || indexed || skipped {
		t.Fatalf("deleted entity backfill = (%v,%v,%v), want (false,false,nil)", indexed, skipped, err)
	}

	// Corrupt stored payload between scan and Lua returns skipped.
	corruptID := "trg_01J00000000000000000000041"
	corruptRaw := makeEventTriggerJSON(t, corruptID, "tenant-a", domain.EventTriggerSourceWebhook, true)
	if err := env.entities.Create(ctx, domain.KindEventTrigger, corruptRaw); err != nil {
		t.Fatalf("Create(corruptID): %v", err)
	}
	corruptKey, _ := EntitySlotKey(domain.KindEventTrigger, corruptID)
	env.fake.Mu.Lock()
	env.fake.Hash(corruptKey)["payload"] = "{corrupt"
	env.fake.Mu.Unlock()
	indexed, skipped, err = env.entities.backfillOneEventTriggerIndexEntry(ctx, corruptRaw)
	if err != nil || indexed || !skipped {
		t.Fatalf("corrupt stored payload backfill = (%v,%v,%v), want (false,true,nil)", indexed, skipped, err)
	}

	// Concurrent mutation between scan and Lua triggers retry, reloads latest doc, and indexes under new tenant.
	retryID := "trg_01J00000000000000000000042"
	staleRaw := makeEventTriggerJSON(t, retryID, "tenant-old", domain.EventTriggerSourceWebhook, true)
	freshRaw := makeEventTriggerJSON(t, retryID, "tenant-new", domain.EventTriggerSourceInternalEvent, true)
	if err := env.entities.Create(ctx, domain.KindEventTrigger, freshRaw); err != nil {
		t.Fatalf("Create(retryID): %v", err)
	}
	newIdxKey, _ := EventTriggerEnabledIndexKey(domain.EventTriggerSourceInternalEvent, "tenant-new")
	env.fake.Mu.Lock()
	delete(env.fake.ZSets, newIdxKey)
	env.fake.Mu.Unlock()

	indexed, skipped, err = env.entities.backfillOneEventTriggerIndexEntry(ctx, staleRaw)
	if err != nil || !indexed || skipped {
		t.Fatalf("concurrent retry backfill = (%v,%v,%v), want (true,false,nil)", indexed, skipped, err)
	}
	ids, _, err := env.entities.ListEnabledEventTriggerIDs(ctx, domain.EventTriggerSourceInternalEvent, "tenant-new", "", 10)
	if err != nil || !slices.Equal(ids, []string{retryID}) {
		t.Fatalf("after concurrent retry indexed ids = %v err=%v, want [%s]", ids, err, retryID)
	}
}
