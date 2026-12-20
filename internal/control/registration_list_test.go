package control

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func TestGetRegistrationAndListRegistrationsStatusIndex(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()

	pool, onlineSys, _, _, _ := seedBasicInfra(t, h)
	sys := createRegistrationSystem(t, h, "seed-reg-list-sys", onlineSys.AdapterTypeID, pool.ID, domain.SystemPending)

	regPending := seedRegistrationFixture(t, h, domain.Resources{CPUMillis: 8000, MemoryBytes: 8192}, []string{"linux", "moby-rootless"})
	regToApprove := seedRegistrationFixture(t, h, domain.Resources{CPUMillis: 8000, MemoryBytes: 8192}, []string{"linux", "moby-rootless"})
	regToReject := seedRegistrationFixture(t, h, domain.Resources{CPUMillis: 8000, MemoryBytes: 8192}, []string{"linux", "moby-rootless"})

	// GetRegistration returns entity and exact revision.
	got, rev, err := h.svc.GetRegistration(ctx, regPending.ID)
	if err != nil || rev != 1 || got.ID != regPending.ID || got.Status != domain.RegistrationPending {
		t.Fatalf("GetRegistration=(%+v, %d, %v)", got, rev, err)
	}
	if _, _, err := h.svc.GetRegistration(ctx, "not-a-reg-id"); true {
		requireControlStatus(t, err, 400)
	}
	if _, _, err := h.svc.GetRegistration(ctx, "reg_01J00000000000000000000999"); true {
		requireControlStatus(t, err, 404)
	}

	// First filtered list triggers one-time backfill for pre-existing registrations.
	pending := domain.RegistrationPending
	page, err := h.svc.ListRegistrations(ctx, RegistrationListFilter{Status: &pending}, "", 10)
	if err != nil {
		t.Fatalf("ListRegistrations pending: %v", err)
	}
	if len(page.Items) != 3 || page.NextCursor != "" {
		t.Fatalf("initial pending page=%+v, want 3 items", page)
	}

	// Approve regToApprove and reject regToReject -> status indexes update automatically.
	if _, err := h.svc.ApproveRegistration(ctx, MutateOptions{
		IdempotencyKey: "list-test-approve",
		Precondition:   Precondition{IfMatch: ptrStr(`"rev-1"`)},
	}, regToApprove.ID, RegistrationBinding{SystemID: sys.ID, SystemRevision: 1}); err != nil {
		t.Fatalf("ApproveRegistration: %v", err)
	}
	if _, err := h.svc.RejectRegistration(ctx, MutateOptions{
		IdempotencyKey: "list-test-reject",
		Precondition:   Precondition{IfMatch: ptrStr(`"rev-1"`)},
	}, regToReject.ID); err != nil {
		t.Fatalf("RejectRegistration: %v", err)
	}

	// Pending now contains only regPending.
	pendingPage, err := h.svc.ListRegistrations(ctx, RegistrationListFilter{Status: &pending}, "", 10)
	if err != nil {
		t.Fatalf("ListRegistrations pending after transitions: %v", err)
	}
	if len(pendingPage.Items) != 1 || pendingPage.Items[0].ID != regPending.ID {
		t.Fatalf("pendingPage=%+v, want [%s]", pendingPage.Items, regPending.ID)
	}

	// Approved contains regToApprove.
	approved := domain.RegistrationApproved
	approvedPage, err := h.svc.ListRegistrations(ctx, RegistrationListFilter{Status: &approved}, "", 10)
	if err != nil {
		t.Fatalf("ListRegistrations approved: %v", err)
	}
	if len(approvedPage.Items) != 1 || approvedPage.Items[0].ID != regToApprove.ID {
		t.Fatalf("approvedPage=%+v, want [%s]", approvedPage.Items, regToApprove.ID)
	}

	// Rejected contains regToReject.
	rejected := domain.RegistrationRejected
	rejectedPage, err := h.svc.ListRegistrations(ctx, RegistrationListFilter{Status: &rejected}, "", 10)
	if err != nil {
		t.Fatalf("ListRegistrations rejected: %v", err)
	}
	if len(rejectedPage.Items) != 1 || rejectedPage.Items[0].ID != regToReject.ID {
		t.Fatalf("rejectedPage=%+v, want [%s]", rejectedPage.Items, regToReject.ID)
	}

	// Unfiltered list returns all 3 with pagination.
	allPage1, err := h.svc.ListRegistrations(ctx, RegistrationListFilter{}, "", 2)
	if err != nil || len(allPage1.Items) != 2 || allPage1.NextCursor == "" {
		t.Fatalf("allPage1=(%+v, %v)", allPage1, err)
	}
	allPage2, err := h.svc.ListRegistrations(ctx, RegistrationListFilter{}, allPage1.NextCursor, 2)
	if err != nil || len(allPage2.Items) != 1 || allPage2.NextCursor != "" {
		t.Fatalf("allPage2=(%+v, %v)", allPage2, err)
	}

	// Invalid status filter returns 400.
	badStatus := domain.RegistrationStatus("bogus")
	if _, err := h.svc.ListRegistrations(ctx, RegistrationListFilter{Status: &badStatus}, "", 10); true {
		requireControlStatus(t, err, 400)
	}
}

func TestListRegistrationsPrunesStaleIndexEntriesWithoutFullScan(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()

	reg1 := seedRegistrationFixture(t, h, domain.Resources{CPUMillis: 4000, MemoryBytes: 4096}, []string{"linux"})
	reg2 := seedRegistrationFixture(t, h, domain.Resources{CPUMillis: 4000, MemoryBytes: 4096}, []string{"linux"})

	// Mark backfill complete and populate pending index.
	if _, err := h.store.BackfillRegistrationStatusIndexes(ctx, 10); err != nil {
		t.Fatal(err)
	}

	// Inject two stale entries into the pending index:
	// 1. reg1 mutated directly in storage to rejected without updating index
	// 2. a ghost registration ID that does not exist in entity storage
	reg1.Status = domain.RegistrationRejected
	reg1.Revision = 2
	raw1, err := json.Marshal(reg1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.store.Save(ctx, domain.KindRegistration, raw1, 1); err != nil {
		t.Fatal(err)
	}
	ghostID := "reg_01J00000000000000000000888"
	if err := h.store.SyncRegistrationStatusIndex(ctx, ghostID, domain.RegistrationPending); err != nil {
		t.Fatal(err)
	}

	pending := domain.RegistrationPending
	page, err := h.svc.ListRegistrations(ctx, RegistrationListFilter{Status: &pending}, "", 10)
	if err != nil {
		t.Fatalf("ListRegistrations with stale entries: %v", err)
	}
	if len(page.Items) != 1 || page.Items[0].ID != reg2.ID {
		t.Fatalf("page.Items=%+v, want only [%s]", page.Items, reg2.ID)
	}

	// Verify both stale IDs were lazily pruned from the pending index.
	idsAfter, _, err := h.store.ListRegistrationStatusIDs(ctx, domain.RegistrationPending, "", 50)
	if err != nil {
		t.Fatal(err)
	}
	if len(idsAfter) != 1 || idsAfter[0] != reg2.ID {
		t.Fatalf("pending index after lazy prune=%v, want [%s]", idsAfter, reg2.ID)
	}

	// Also verify pagination over filtered status index.
	reg3 := seedRegistrationFixture(t, h, domain.Resources{CPUMillis: 4000, MemoryBytes: 4096}, []string{"linux"})
	if err := h.store.SyncRegistrationStatusIndex(ctx, reg3.ID, domain.RegistrationPending); err != nil {
		t.Fatal(err)
	}
	p1, err := h.svc.ListRegistrations(ctx, RegistrationListFilter{Status: &pending}, "", 1)
	if err != nil || len(p1.Items) != 1 || p1.NextCursor == "" {
		t.Fatalf("filtered page 1=(%+v, %v)", p1, err)
	}
	p2, err := h.svc.ListRegistrations(ctx, RegistrationListFilter{Status: &pending}, p1.NextCursor, 1)
	if err != nil || len(p2.Items) != 1 || p2.NextCursor != "" {
		t.Fatalf("filtered page 2=(%+v, %v)", p2, err)
	}
	if p1.Items[0].ID == p2.Items[0].ID {
		t.Fatalf("duplicate item across pages: %s", p1.Items[0].ID)
	}

	// Verify AuxStore interface satisfies *redisstore.EntityStore.
	var _ AuxStore = (*redisstore.EntityStore)(nil)
}
