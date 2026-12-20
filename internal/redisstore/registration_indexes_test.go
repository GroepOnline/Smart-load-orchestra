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

func TestRegistrationStatusIndexKeysSameSlotAndValidation(t *testing.T) {
	entIdx, err := EntityIndexKey(domain.KindRegistration)
	if err != nil {
		t.Fatal(err)
	}
	pendingKey, err := RegistrationStatusIndexKey(domain.RegistrationPending)
	if err != nil {
		t.Fatal(err)
	}
	approvedKey, err := RegistrationStatusIndexKey(domain.RegistrationApproved)
	if err != nil {
		t.Fatal(err)
	}
	rejectedKey, err := RegistrationStatusIndexKey(domain.RegistrationRejected)
	if err != nil {
		t.Fatal(err)
	}
	keys := []string{
		entIdx,
		pendingKey,
		approvedKey,
		rejectedKey,
		RegistrationStatusBackfillCompleteKey(),
	}
	if err := AssertSameSlot(keys); err != nil {
		t.Fatalf("registration status index keys cross slots: %v", err)
	}
	if _, err := RegistrationStatusIndexKey(domain.RegistrationStatus("bogus")); !errors.Is(err, ErrKey) {
		t.Fatalf("invalid status err=%v, want ErrKey", err)
	}
}

func makeTestRegistrationPayload(t *testing.T, id string, status domain.RegistrationStatus) json.RawMessage {
	t.Helper()
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	reg := domain.Registration{
		Envelope:     domain.Envelope{ID: id, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Status:       status,
		Resources:    domain.Resources{CPUMillis: 4000, MemoryBytes: 4096},
		Capabilities: []string{"linux"},
	}
	raw, err := json.Marshal(reg)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestRegistrationStatusIndexSyncListPruneAndBatchLoad(t *testing.T) {
	env := newControlTestEnv(t, 1)
	ctx := context.Background()

	id1 := "reg_01J00000000000000000000001"
	id2 := "reg_01J00000000000000000000002"
	id3 := "reg_01J00000000000000000000003"
	missingID := "reg_01J00000000000000000000099"

	for _, id := range []string{id1, id2, id3} {
		if err := env.entities.Create(ctx, domain.KindRegistration, makeTestRegistrationPayload(t, id, domain.RegistrationPending)); err != nil {
			t.Fatalf("create %s: %v", id, err)
		}
		if err := env.entities.SyncRegistrationStatusIndex(ctx, id, domain.RegistrationPending); err != nil {
			t.Fatalf("sync pending %s: %v", id, err)
		}
	}

	// Paginated scan over pending index.
	page1, next1, err := env.entities.ListRegistrationStatusIDs(ctx, domain.RegistrationPending, "", 2)
	if err != nil {
		t.Fatalf("ListRegistrationStatusIDs page1: %v", err)
	}
	if !slices.Equal(page1, []string{id1, id2}) || next1 != id2 {
		t.Fatalf("page1=(%v, %q), want ([%s %s], %q)", page1, next1, id1, id2, id2)
	}
	page2, next2, err := env.entities.ListRegistrationStatusIDs(ctx, domain.RegistrationPending, next1, 2)
	if err != nil {
		t.Fatalf("ListRegistrationStatusIDs page2: %v", err)
	}
	if !slices.Equal(page2, []string{id3}) || next2 != "" {
		t.Fatalf("page2=(%v, %q), want ([%s], \"\")", page2, next2, id3)
	}

	// Transition id1 -> approved, id2 -> rejected.
	if err := env.entities.SyncRegistrationStatusIndex(ctx, id1, domain.RegistrationApproved); err != nil {
		t.Fatalf("sync approved: %v", err)
	}
	if err := env.entities.SyncRegistrationStatusIndex(ctx, id2, domain.RegistrationRejected); err != nil {
		t.Fatalf("sync rejected: %v", err)
	}

	pendingIDs, _, err := env.entities.ListRegistrationStatusIDs(ctx, domain.RegistrationPending, "", 10)
	if err != nil || !slices.Equal(pendingIDs, []string{id3}) {
		t.Fatalf("pendingIDs=(%v, %v), want [%s]", pendingIDs, err, id3)
	}
	approvedIDs, _, err := env.entities.ListRegistrationStatusIDs(ctx, domain.RegistrationApproved, "", 10)
	if err != nil || !slices.Equal(approvedIDs, []string{id1}) {
		t.Fatalf("approvedIDs=(%v, %v), want [%s]", approvedIDs, err, id1)
	}
	rejectedIDs, _, err := env.entities.ListRegistrationStatusIDs(ctx, domain.RegistrationRejected, "", 10)
	if err != nil || !slices.Equal(rejectedIDs, []string{id2}) {
		t.Fatalf("rejectedIDs=(%v, %v), want [%s]", rejectedIDs, err, id2)
	}

	// Prune removes stale entries explicitly.
	if err := env.entities.PruneRegistrationStatusIDs(ctx, domain.RegistrationRejected, id2); err != nil {
		t.Fatalf("PruneRegistrationStatusIDs: %v", err)
	}
	if err := env.entities.PruneRegistrationStatusIDs(ctx, domain.RegistrationRejected); err != nil {
		t.Fatalf("empty PruneRegistrationStatusIDs: %v", err)
	}
	afterPrune, _, err := env.entities.ListRegistrationStatusIDs(ctx, domain.RegistrationRejected, "", 10)
	if err != nil || len(afterPrune) != 0 {
		t.Fatalf("afterPrune=(%v, %v), want empty", afterPrune, err)
	}

	// LoadRegistrationsBatch preserves order and marks absent IDs Found=false.
	loaded, err := env.entities.LoadRegistrationsBatch(ctx, []string{id3, missingID, id1})
	if err != nil {
		t.Fatalf("LoadRegistrationsBatch: %v", err)
	}
	if len(loaded) != 3 || !loaded[0].Found || loaded[0].ID != id3 || loaded[1].Found || loaded[1].ID != missingID || !loaded[2].Found || loaded[2].ID != id1 {
		t.Fatalf("loaded=%+v", loaded)
	}
	if empty, err := env.entities.LoadRegistrationsBatch(ctx, nil); err != nil || len(empty) != 0 {
		t.Fatalf("empty LoadRegistrationsBatch=(%v, %v)", empty, err)
	}

	// Validation errors.
	if err := env.entities.SyncRegistrationStatusIndex(ctx, "", domain.RegistrationPending); !errors.Is(err, ErrBadInput) {
		t.Fatalf("empty id err=%v, want ErrBadInput", err)
	}
	if err := env.entities.SyncRegistrationStatusIndex(ctx, id1, domain.RegistrationStatus("invalid")); !errors.Is(err, ErrBadInput) {
		t.Fatalf("invalid status err=%v, want ErrBadInput", err)
	}
	if _, _, err := env.entities.ListRegistrationStatusIDs(ctx, domain.RegistrationStatus("invalid"), "", 10); !errors.Is(err, ErrBadInput) {
		t.Fatalf("list invalid status err=%v, want ErrBadInput", err)
	}
	if _, _, err := env.entities.ListRegistrationStatusIDs(ctx, domain.RegistrationPending, "bad{cursor}", 10); !errors.Is(err, ErrBadInput) {
		t.Fatalf("list invalid cursor err=%v, want ErrBadInput", err)
	}
	if err := env.entities.PruneRegistrationStatusIDs(ctx, domain.RegistrationStatus("invalid"), id1); !errors.Is(err, ErrBadInput) {
		t.Fatalf("prune invalid status err=%v, want ErrBadInput", err)
	}
}

func TestBackfillRegistrationStatusIndexesIdempotent(t *testing.T) {
	env := newControlTestEnv(t, 1)
	ctx := context.Background()

	idPending := "reg_01J00000000000000000000101"
	idApproved := "reg_01J00000000000000000000102"
	idRejected := "reg_01J00000000000000000000103"

	// Create registrations directly without syncing status indexes (simulating pre-existing data).
	if err := env.entities.Create(ctx, domain.KindRegistration, makeTestRegistrationPayload(t, idPending, domain.RegistrationPending)); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindRegistration, makeTestRegistrationPayload(t, idApproved, domain.RegistrationApproved)); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindRegistration, makeTestRegistrationPayload(t, idRejected, domain.RegistrationRejected)); err != nil {
		t.Fatal(err)
	}

	if _, err := env.entities.BackfillRegistrationStatusIndexes(ctx, 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("scanLimit=0 err=%v, want ErrBadInput", err)
	}

	report, err := env.entities.BackfillRegistrationStatusIndexes(ctx, 2)
	if err != nil {
		t.Fatalf("BackfillRegistrationStatusIndexes: %v", err)
	}
	if report.AlreadyCompleted || report.ScannedRegistrations != 3 || report.IndexedRegistrations != 3 {
		t.Fatalf("report=%+v, want scanned=3 indexed=3 already=false", report)
	}

	// Verify all 3 status indexes populated.
	for status, want := range map[domain.RegistrationStatus][]string{
		domain.RegistrationPending:  {idPending},
		domain.RegistrationApproved: {idApproved},
		domain.RegistrationRejected: {idRejected},
	} {
		got, _, err := env.entities.ListRegistrationStatusIDs(ctx, status, "", 10)
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("status %s ids=(%v, %v), want %v", status, got, err, want)
		}
	}

	// Second call short-circuits via completion marker.
	second, err := env.entities.BackfillRegistrationStatusIndexes(ctx, 2)
	if err != nil {
		t.Fatalf("second BackfillRegistrationStatusIndexes: %v", err)
	}
	if !second.AlreadyCompleted || second.ScannedRegistrations != 0 {
		t.Fatalf("second report=%+v, want AlreadyCompleted=true", second)
	}
}
