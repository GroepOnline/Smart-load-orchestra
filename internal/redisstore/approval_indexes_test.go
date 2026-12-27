package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func makeApprovalJSON(t *testing.T, a domain.Approval) json.RawMessage {
	t.Helper()
	raw, err := json.Marshal(a)
	if err != nil {
		t.Fatalf("marshal approval: %v", err)
	}
	return raw
}

func sampleApproval(id string, action domain.ApprovalAction, resourceID string, status domain.ApprovalStatus, token string) domain.Approval {
	now := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	a := domain.Approval{
		Envelope: domain.Envelope{
			ID:            id,
			SchemaVersion: domain.SchemaV1,
			Revision:      1,
			CreatedAt:     now,
			UpdatedAt:     now,
		},
		Action:     action,
		ResourceID: resourceID,
		Status:     status,
	}
	if status == domain.ApprovalApproved || status == domain.ApprovalRejected {
		reviewer := "alice"
		a.Reviewer = &reviewer
	}
	if token != "" {
		a.Consumption = &domain.ApprovalConsumption{
			Token:      token,
			ConsumedAt: now,
		}
	}
	return a
}

func TestApprovalSecondaryIndexKeys(t *testing.T) {
	activeKey, err := ApprovalActiveIndexKey(domain.ApprovalSystemsDelete, "sys_01ARZ3NDEKTSV4RRFFQ69G5FA1")
	if err != nil {
		t.Fatalf("ApprovalActiveIndexKey: %v", err)
	}
	if !strings.HasPrefix(activeKey, "{tenant:ctl-approval}:idx:active:") {
		t.Fatalf("unexpected active key prefix: %q", activeKey)
	}
	for _, k := range []string{
		activeKey,
		ApprovalActiveNoopIndexKey(),
		ApprovalConsumedIndexKey(),
		ApprovalSecondaryIndexBackfillCompleteKey(),
	} {
		if !strings.HasPrefix(k, "{tenant:ctl-approval}:") {
			t.Fatalf("key %q does not share {tenant:ctl-approval} hash tag", k)
		}
	}
	if _, err := ApprovalActiveIndexKey(domain.ApprovalAction("invalid"), "sys_1"); !errors.Is(err, ErrKey) {
		t.Fatalf("invalid action err = %v, want ErrKey", err)
	}
	if _, err := ApprovalActiveIndexKey(domain.ApprovalSystemsDelete, ""); !errors.Is(err, ErrKey) {
		t.Fatalf("empty resourceID err = %v, want ErrKey", err)
	}
}

func TestApprovalSecondaryIndexesAtomicLifecycle(t *testing.T) {
	env := newControlTestEnv(t, 4)
	ctx := context.Background()
	action := domain.ApprovalSystemsDelete
	resID := "sys_01ARZ3NDEKTSV4RRFFQ69G5FA1"
	id1 := "apr_01ARZ3NDEKTSV4RRFFQ69G5FA1"
	id2 := "apr_01ARZ3NDEKTSV4RRFFQ69G5FA2"

	// 1. Create pending approval -> added to active index, not consumed index.
	a1 := sampleApproval(id1, action, resID, domain.ApprovalPending, "")
	if err := env.entities.Create(ctx, domain.KindApproval, makeApprovalJSON(t, a1)); err != nil {
		t.Fatalf("Create pending: %v", err)
	}
	ids, next, err := env.entities.ListActiveApprovalIDs(ctx, action, resID, "", 10)
	if err != nil || next != "" || len(ids) != 1 || ids[0] != id1 {
		t.Fatalf("ListActiveApprovalIDs after create = (%v, %q, %v), want [%s]", ids, next, err, id1)
	}

	// 2. Approve via Save -> stays in active index.
	a1.Status = domain.ApprovalApproved
	reviewer := "reviewer-1"
	a1.Reviewer = &reviewer
	rev, err := env.entities.Save(ctx, domain.KindApproval, makeApprovalJSON(t, a1), 1)
	if err != nil || rev != 2 {
		t.Fatalf("Save approve rev=%d err=%v", rev, err)
	}
	ids, _, err = env.entities.ListActiveApprovalIDs(ctx, action, resID, "", 10)
	if err != nil || len(ids) != 1 || ids[0] != id1 {
		t.Fatalf("ListActiveApprovalIDs after approve = (%v, %v), want [%s]", ids, err, id1)
	}

	// 3. CAS mismatch on SaveWithJournal must not mutate either secondary index.
	a1Consumed := a1
	a1Consumed.Consumption = &domain.ApprovalConsumption{
		Token:      "evt_01ARZ3NDEKTSV4RRFFQ69G5FA9",
		ConsumedAt: a1.UpdatedAt,
	}
	journal := json.RawMessage(`{"op":"consume"}`)
	if _, err := env.entities.SaveWithJournal(ctx, domain.KindApproval, makeApprovalJSON(t, a1Consumed), 1, "mut_bad_cas", journal, time.Minute, ""); !errors.Is(err, ErrRevisionMismatch) {
		t.Fatalf("SaveWithJournal bad CAS err = %v, want ErrRevisionMismatch", err)
	}
	if _, found, err := env.entities.LookupConsumedApprovalID(ctx, a1Consumed.Consumption.Token); err != nil || found {
		t.Fatalf("LookupConsumedApprovalID after failed CAS = (%v, %v), want not found", found, err)
	}

	// 4. Consume via SaveWithJournal -> removed from active index, mapped in consumed index.
	rev, err = env.entities.SaveWithJournal(ctx, domain.KindApproval, makeApprovalJSON(t, a1Consumed), 2, "mut_consume", journal, time.Minute, "1")
	if err != nil || rev != 3 {
		t.Fatalf("SaveWithJournal consume rev=%d err=%v", rev, err)
	}
	ids, _, err = env.entities.ListActiveApprovalIDs(ctx, action, resID, "", 10)
	if err != nil || len(ids) != 0 {
		t.Fatalf("ListActiveApprovalIDs after consume = (%v, %v), want empty", ids, err)
	}
	gotID, found, err := env.entities.LookupConsumedApprovalID(ctx, a1Consumed.Consumption.Token)
	if err != nil || !found || gotID != id1 {
		t.Fatalf("LookupConsumedApprovalID = (%q, %v, %v), want (%q, true, nil)", gotID, found, err, id1)
	}

	// Primary index still retains full audit history.
	scanned, _, err := env.entities.Scan(ctx, domain.KindApproval, "", 10)
	if err != nil || len(scanned) != 1 {
		t.Fatalf("Scan after consume len=%d err=%v, want 1", len(scanned), err)
	}

	// 5. Delete consumed approval via RemoveWithJournal -> removes consumption token mapping.
	if err := env.entities.RemoveWithJournal(ctx, domain.KindApproval, id1, 3, "mut_del_consumed", journal, time.Minute, "1"); err != nil {
		t.Fatalf("RemoveWithJournal consumed: %v", err)
	}
	if _, found, err := env.entities.LookupConsumedApprovalID(ctx, a1Consumed.Consumption.Token); err != nil || found {
		t.Fatalf("LookupConsumedApprovalID after delete = (%v, %v), want not found", found, err)
	}

	// 6. Reject via SaveWithJournal removes from active index; Remove deletes cleanly.
	a2 := sampleApproval(id2, action, resID, domain.ApprovalPending, "")
	if err := env.entities.Create(ctx, domain.KindApproval, makeApprovalJSON(t, a2)); err != nil {
		t.Fatalf("Create a2: %v", err)
	}
	a2.Status = domain.ApprovalRejected
	a2.Reviewer = &reviewer
	if _, err := env.entities.SaveWithJournal(ctx, domain.KindApproval, makeApprovalJSON(t, a2), 1, "mut_reject", journal, time.Minute, "1"); err != nil {
		t.Fatalf("SaveWithJournal reject: %v", err)
	}
	ids, _, err = env.entities.ListActiveApprovalIDs(ctx, action, resID, "", 10)
	if err != nil || len(ids) != 0 {
		t.Fatalf("ListActiveApprovalIDs after reject = (%v, %v), want empty", ids, err)
	}
	if err := env.entities.Remove(ctx, domain.KindApproval, id2, 2); err != nil {
		t.Fatalf("Remove a2: %v", err)
	}
	if err := env.entities.Remove(ctx, domain.KindApproval, id2, 2); !errors.Is(err, ErrNotFound) {
		t.Fatalf("second Remove a2 err = %v, want ErrNotFound", err)
	}
}

func TestBackfillApprovalSecondaryIndexesIdempotent(t *testing.T) {
	env := newControlTestEnv(t, 4)
	ctx := context.Background()
	action := domain.ApprovalBudgetsIncrease
	resID := "bud_01ARZ3NDEKTSV4RRFFQ69G5FA1"

	// Seed pre-existing records directly via generic ControlEntityCreateLifecycle
	// so secondary indexes are initially empty (simulating pre-migration data).
	records := []domain.Approval{
		sampleApproval("apr_01ARZ3NDEKTSV4RRFFQ69G5FA1", action, resID, domain.ApprovalPending, ""),
		sampleApproval("apr_01ARZ3NDEKTSV4RRFFQ69G5FA2", action, resID, domain.ApprovalApproved, ""),
		sampleApproval("apr_01ARZ3NDEKTSV4RRFFQ69G5FA3", action, resID, domain.ApprovalApproved, "tok-consumed-1"),
		sampleApproval("apr_01ARZ3NDEKTSV4RRFFQ69G5FA4", action, resID, domain.ApprovalRejected, ""),
	}
	idxKey, err := EntityIndexKey(domain.KindApproval)
	if err != nil {
		t.Fatalf("EntityIndexKey: %v", err)
	}
	for _, a := range records {
		entKey, err := EntitySlotKey(domain.KindApproval, a.ID)
		if err != nil {
			t.Fatalf("EntitySlotKey: %v", err)
		}
		lifeKey, err := EntityLifecycleKey(domain.KindApproval, a.ID)
		if err != nil {
			t.Fatalf("EntityLifecycleKey: %v", err)
		}
		if err := env.entities.createEntityDoc(ctx, entKey, idxKey, lifeKey, "", a.ID, makeApprovalJSON(t, a)); err != nil {
			t.Fatalf("seed legacy approval %s: %v", a.ID, err)
		}
	}

	if _, err := env.entities.BackfillApprovalSecondaryIndexes(ctx, 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("BackfillApprovalSecondaryIndexes(0) err = %v, want ErrBadInput", err)
	}

	report, err := env.entities.BackfillApprovalSecondaryIndexes(ctx, 2)
	if err != nil {
		t.Fatalf("BackfillApprovalSecondaryIndexes: %v", err)
	}
	if report.AlreadyCompleted || report.ScannedApprovals != 4 || report.IndexedActiveApprovals != 2 || report.IndexedConsumedTokens != 1 {
		t.Fatalf("unexpected backfill report: %+v", report)
	}

	ids, _, err := env.entities.ListActiveApprovalIDs(ctx, action, resID, "", 10)
	if err != nil || len(ids) != 2 || ids[0] != records[0].ID || ids[1] != records[1].ID {
		t.Fatalf("ListActiveApprovalIDs after backfill = (%v, %v), want [%s %s]", ids, err, records[0].ID, records[1].ID)
	}
	gotID, found, err := env.entities.LookupConsumedApprovalID(ctx, "tok-consumed-1")
	if err != nil || !found || gotID != records[2].ID {
		t.Fatalf("LookupConsumedApprovalID after backfill = (%q, %v, %v), want %q", gotID, found, err, records[2].ID)
	}

	// Second call is idempotent and skips scanning via durable completion marker.
	second, err := env.entities.BackfillApprovalSecondaryIndexes(ctx, 2)
	if err != nil {
		t.Fatalf("second BackfillApprovalSecondaryIndexes: %v", err)
	}
	if !second.AlreadyCompleted || second.ScannedApprovals != 0 {
		t.Fatalf("second backfill report = %+v, want AlreadyCompleted=true ScannedApprovals=0", second)
	}
}

func TestApprovalSecondaryIndexesReadHelpers(t *testing.T) {
	env := newControlTestEnv(t, 4)
	ctx := context.Background()
	action := domain.ApprovalDLQReplay
	resID := "job_01ARZ3NDEKTSV4RRFFQ69G5FA1"
	id1 := "apr_01ARZ3NDEKTSV4RRFFQ69G5FA1"
	id2 := "apr_01ARZ3NDEKTSV4RRFFQ69G5FA2"
	missingID := "apr_01ARZ3NDEKTSV4RRFFQ69G5FA9"

	if _, _, err := env.entities.LookupConsumedApprovalID(ctx, ""); !errors.Is(err, ErrBadInput) {
		t.Fatalf("empty token err = %v, want ErrBadInput", err)
	}
	for _, id := range []string{id1, id2} {
		a := sampleApproval(id, action, resID, domain.ApprovalPending, "")
		if err := env.entities.Create(ctx, domain.KindApproval, makeApprovalJSON(t, a)); err != nil {
			t.Fatalf("Create %s: %v", id, err)
		}
	}

	page1, next, err := env.entities.ListActiveApprovalIDs(ctx, action, resID, "", 1)
	if err != nil || len(page1) != 1 || page1[0] != id1 || next != id1 {
		t.Fatalf("page1 = (%v, %q, %v)", page1, next, err)
	}
	page2, next2, err := env.entities.ListActiveApprovalIDs(ctx, action, resID, next, 1)
	if err != nil || len(page2) != 1 || page2[0] != id2 || next2 != "" {
		t.Fatalf("page2 = (%v, %q, %v)", page2, next2, err)
	}

	loaded, err := env.entities.LoadApprovalsBatch(ctx, []string{id1, missingID, id2})
	if err != nil || len(loaded) != 3 {
		t.Fatalf("LoadApprovalsBatch len=%d err=%v", len(loaded), err)
	}
	if !loaded[0].Found || loaded[1].Found || !loaded[2].Found {
		t.Fatalf("LoadApprovalsBatch Found flags = [%v %v %v], want [true false true]", loaded[0].Found, loaded[1].Found, loaded[2].Found)
	}

	// Pruning a live active approval must be a no-op (prevents delete-and-recreate race).
	idxKey, err := ApprovalActiveIndexKey(action, resID)
	if err != nil {
		t.Fatalf("ApprovalActiveIndexKey: %v", err)
	}
	cmdable, err := env.pin.Cmdable(ctx, idxKey)
	if err != nil {
		t.Fatalf("Cmdable: %v", err)
	}
	if err := cmdable.ZAdd(ctx, idxKey, redis.Z{Score: 0, Member: missingID}).Err(); err != nil {
		t.Fatalf("seed stale member: %v", err)
	}
	if err := env.entities.PruneActiveApprovalIDs(ctx, action, resID, id1, missingID); err != nil {
		t.Fatalf("PruneActiveApprovalIDs: %v", err)
	}
	remaining, _, err := env.entities.ListActiveApprovalIDs(ctx, action, resID, "", 10)
	if err != nil || len(remaining) != 2 || remaining[0] != id1 || remaining[1] != id2 {
		t.Fatalf("remaining after atomic prune = (%v, %v), want [%s %s] (live id1 kept, stale missingID pruned)", remaining, err, id1, id2)
	}

	// Malformed completion marker fails closed with ErrBadInput.
	if err := cmdable.Set(ctx, ApprovalSecondaryIndexBackfillCompleteKey(), "corrupt", 0).Err(); err != nil {
		t.Fatalf("set corrupt marker: %v", err)
	}
	if _, err := env.entities.BackfillApprovalSecondaryIndexes(ctx, 10); !errors.Is(err, ErrBadInput) {
		t.Fatalf("corrupt marker err = %v, want ErrBadInput", err)
	}
}

func TestApprovalConsumedTokenCollisionRejected(t *testing.T) {
	env := newControlTestEnv(t, 4)
	ctx := context.Background()
	action := domain.ApprovalSystemsDelete
	resID := "sys_01ARZ3NDEKTSV4RRFFQ69G5FA1"
	id1 := "apr_01ARZ3NDEKTSV4RRFFQ69G5FA1"
	id2 := "apr_01ARZ3NDEKTSV4RRFFQ69G5FA2"
	id3 := "apr_01ARZ3NDEKTSV4RRFFQ69G5FA3"
	token := "tok-collision-1"

	// 1. Create an approved, already-consumed approval owning token.
	a1 := sampleApproval(id1, action, resID, domain.ApprovalApproved, token)
	if err := env.entities.Create(ctx, domain.KindApproval, makeApprovalJSON(t, a1)); err != nil {
		t.Fatalf("Create a1: %v", err)
	}

	// 2. Creating a second approval with the same consumed token must fail with ErrAlreadyExists
	//    and leave neither entity nor index mutated.
	a2 := sampleApproval(id2, action, resID, domain.ApprovalApproved, token)
	if err := env.entities.Create(ctx, domain.KindApproval, makeApprovalJSON(t, a2)); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("Create colliding token err = %v, want ErrAlreadyExists", err)
	}
	if _, _, err := env.entities.Load(ctx, domain.KindApproval, id2); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Load rejected a2 err = %v, want ErrNotFound", err)
	}
	if owner, found, err := env.entities.LookupConsumedApprovalID(ctx, token); err != nil || !found || owner != id1 {
		t.Fatalf("LookupConsumedApprovalID after Create collision = (%q, %v, %v), want (%q, true, nil)", owner, found, err, id1)
	}

	// 3. Create an unconsumed approved approval (id3), then attempt Save and SaveWithJournal
	//    with id1's consumed token; both must fail with ErrAlreadyExists without mutating id3 or the index.
	a3 := sampleApproval(id3, action, resID, domain.ApprovalApproved, "")
	if err := env.entities.Create(ctx, domain.KindApproval, makeApprovalJSON(t, a3)); err != nil {
		t.Fatalf("Create a3: %v", err)
	}
	a3Colliding := sampleApproval(id3, action, resID, domain.ApprovalApproved, token)
	if _, err := env.entities.Save(ctx, domain.KindApproval, makeApprovalJSON(t, a3Colliding), 1); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("Save colliding token err = %v, want ErrAlreadyExists", err)
	}
	journal := json.RawMessage(`{"op":"consume"}`)
	if _, err := env.entities.SaveWithJournal(ctx, domain.KindApproval, makeApprovalJSON(t, a3Colliding), 1, "mut_collide", journal, time.Minute, "1"); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("SaveWithJournal colliding token err = %v, want ErrAlreadyExists", err)
	}
	if _, rev, err := env.entities.Load(ctx, domain.KindApproval, id3); err != nil || rev != 1 {
		t.Fatalf("a3 after rejected saves rev=%d err=%v, want rev=1", rev, err)
	}
	if ids, _, err := env.entities.ListActiveApprovalIDs(ctx, action, resID, "", 10); err != nil || len(ids) != 1 || ids[0] != id3 {
		t.Fatalf("ListActiveApprovalIDs after rejected saves = (%v, %v), want [%s]", ids, err, id3)
	}
	if owner, found, err := env.entities.LookupConsumedApprovalID(ctx, token); err != nil || !found || owner != id1 {
		t.Fatalf("LookupConsumedApprovalID after Save collisions = (%q, %v, %v), want (%q, true, nil)", owner, found, err, id1)
	}

	// 4. Saving the same approval that already owns token must still succeed.
	if rev, err := env.entities.Save(ctx, domain.KindApproval, makeApprovalJSON(t, a1), 1); err != nil || rev != 2 {
		t.Fatalf("Save same owner rev=%d err=%v, want rev=2", rev, err)
	}
}
