package control

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type failApprovalStatusIndexAux struct {
	AuxStore
	syncErr error
}

func (f *failApprovalStatusIndexAux) SyncApprovalStatusIndex(ctx context.Context, id string, status domain.ApprovalStatus) error {
	if f.syncErr != nil {
		return f.syncErr
	}
	return f.AuxStore.SyncApprovalStatusIndex(ctx, id, status)
}

func TestListApprovalsStatusIndexBackfillTransitionsDeleteAndParity(t *testing.T) {
	var spy *spyNoApprovalScanStore
	h := newTestControlHarness(t, func(c *Config, d *Dependencies) {
		c.ApprovalPolicy.Required = map[domain.ApprovalAction]bool{domain.ApprovalSystemsDelete: true}
		spy = &spyNoApprovalScanStore{memStore: d.Entities.(*memStore)}
		d.Entities = spy
	})
	ctx := context.Background()

	// Seed pre-existing unindexed approvals directly into storage (before backfill).
	now := h.clock.Now().UTC()
	reviewer := "alice"
	seedDirect := func(status domain.ApprovalStatus, suffix string) domain.Approval {
		t.Helper()
		id, err := h.ids.NewEntityID(domain.KindApproval)
		if err != nil {
			t.Fatal(err)
		}
		apr := domain.Approval{
			Envelope: domain.Envelope{
				ID:            id,
				SchemaVersion: domain.SchemaV1,
				Revision:      1,
				CreatedAt:     now,
				UpdatedAt:     now,
			},
			Action:     domain.ApprovalDeployProd,
			ResourceID: "deploy:prod:" + suffix,
			Status:     status,
		}
		if status != domain.ApprovalPending {
			apr.Reviewer = &reviewer
		}
		raw, err := json.Marshal(apr)
		if err != nil {
			t.Fatal(err)
		}
		if err := h.store.Create(ctx, domain.KindApproval, raw); err != nil {
			t.Fatal(err)
		}
		return apr
	}

	prePending := seedDirect(domain.ApprovalPending, "pre-pending")
	preApproved := seedDirect(domain.ApprovalApproved, "pre-approved")
	preRejected := seedDirect(domain.ApprovalRejected, "pre-rejected")

	// First filtered list triggers one-time lazy backfill for pre-existing records.
	pending := domain.ApprovalPending
	pPage, err := h.svc.ListApprovals(ctx, ApprovalListFilter{Status: &pending}, "", 10)
	if err != nil {
		t.Fatalf("ListApprovals initial pending: %v", err)
	}
	if len(pPage.Items) != 1 || pPage.Items[0].ID != prePending.ID {
		t.Fatalf("initial pending=%+v, want [%s]", pPage.Items, prePending.ID)
	}

	// Reset scan counter: after backfill, filtered ListApprovals must never scan KindApproval.
	spy.approvalScans.Store(0)

	// CreateApproval -> indexed under pending.
	c1, _, err := h.svc.CreateApproval(ctx, MutateOptions{IdempotencyKey: "k-c1"}, domain.Approval{
		Action:     domain.ApprovalDeployProd,
		ResourceID: "deploy:prod:c1",
	})
	if err != nil {
		t.Fatal(err)
	}
	c2, _, err := h.svc.CreateApproval(ctx, MutateOptions{IdempotencyKey: "k-c2"}, domain.Approval{
		Action:     domain.ApprovalDeployProd,
		ResourceID: "deploy:prod:c2",
	})
	if err != nil {
		t.Fatal(err)
	}
	c3, _, err := h.svc.CreateApproval(ctx, MutateOptions{IdempotencyKey: "k-c3"}, domain.Approval{
		Action:     domain.ApprovalDeployProd,
		ResourceID: "deploy:prod:c3",
	})
	if err != nil {
		t.Fatal(err)
	}

	// PutApproval transitions c1 -> approved.
	c1.Status = domain.ApprovalApproved
	if _, _, err := h.svc.PutApproval(ctx, c1.ID, approvalDecisionOptions(`"rev-1"`), c1); err != nil {
		t.Fatalf("PutApproval approve: %v", err)
	}
	// ApproveApproval transitions c2 -> approved; RejectApproval transitions c3 -> rejected.
	if _, _, err := h.svc.ApproveApproval(ctx, c2.ID, approvalPostDecisionOptions(`"rev-1"`, "k-app-c2")); err != nil {
		t.Fatalf("ApproveApproval: %v", err)
	}
	if _, _, err := h.svc.RejectApproval(ctx, c3.ID, approvalPostDecisionOptions(`"rev-1"`, "k-rej-c3")); err != nil {
		t.Fatalf("RejectApproval: %v", err)
	}

	// DeleteApproval removes preRejected from the rejected status index.
	if err := h.svc.DeleteApproval(ctx, preRejected.ID, MutateOptions{
		Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)},
	}); err != nil {
		t.Fatalf("DeleteApproval: %v", err)
	}

	// requireFreshApproval (via createPendingApproval) indexes the new pending approval.
	freshErr := h.svc.requireFreshApproval(ctx, domain.ApprovalSystemsDelete, "sys_01ARZ3NDEKTSV4RRFFQ69G5FA1", MutateOptions{})
	if freshErr == nil {
		t.Fatal("expected ApprovalRequiredError from requireFreshApproval")
	}
	reqErr, ok := freshErr.(*ApprovalRequiredError)
	if !ok {
		t.Fatalf("requireFreshApproval err=%T, want *ApprovalRequiredError", freshErr)
	}

	// Verify exact parity with unfiltered ListApprovals for every status and page size.
	collectFiltered := func(status domain.ApprovalStatus, limit int) []string {
		t.Helper()
		var out []string
		cursor := ""
		for {
			page, err := h.svc.ListApprovals(ctx, ApprovalListFilter{Status: &status}, cursor, limit)
			if err != nil {
				t.Fatalf("ListApprovals status=%s cursor=%q: %v", status, cursor, err)
			}
			for _, it := range page.Items {
				out = append(out, it.ID)
			}
			if page.NextCursor == "" {
				break
			}
			cursor = page.NextCursor
		}
		return out
	}

	// Check zero EntityStore.Scan(KindApproval) calls during all filtered reads.
	gotPending := collectFiltered(domain.ApprovalPending, 1)
	gotApproved := collectFiltered(domain.ApprovalApproved, 2)
	gotRejected := collectFiltered(domain.ApprovalRejected, 1)
	if scans := spy.approvalScans.Load(); scans != 0 {
		t.Fatalf("filtered ListApprovals performed %d EntityStore.Scan(KindApproval) calls; want 0", scans)
	}

	// Compare against unfiltered scan.
	allPage, err := h.svc.ListApprovals(ctx, ApprovalListFilter{}, "", 100)
	if err != nil {
		t.Fatalf("unfiltered ListApprovals: %v", err)
	}
	wantByStatus := map[domain.ApprovalStatus][]string{}
	for _, it := range allPage.Items {
		wantByStatus[it.Status] = append(wantByStatus[it.Status], it.ID)
	}
	if !slices.Equal(gotPending, wantByStatus[domain.ApprovalPending]) {
		t.Fatalf("pending parity mismatch: got=%v want=%v (fresh=%s)", gotPending, wantByStatus[domain.ApprovalPending], reqErr.Approval.ID)
	}
	if !slices.Equal(gotApproved, wantByStatus[domain.ApprovalApproved]) {
		t.Fatalf("approved parity mismatch: got=%v want=%v (pre=%s)", gotApproved, wantByStatus[domain.ApprovalApproved], preApproved.ID)
	}
	if !slices.Equal(gotRejected, wantByStatus[domain.ApprovalRejected]) {
		t.Fatalf("rejected parity mismatch: got=%v want=%v", gotRejected, wantByStatus[domain.ApprovalRejected])
	}
}

func TestListApprovalsPrunesStaleStatusIndexEntriesWithoutFullScan(t *testing.T) {
	var spy *spyNoApprovalScanStore
	h := newTestControlHarness(t, func(_ *Config, d *Dependencies) {
		spy = &spyNoApprovalScanStore{memStore: d.Entities.(*memStore)}
		d.Entities = spy
	})
	ctx := context.Background()

	a1, _, err := h.svc.CreateApproval(ctx, MutateOptions{IdempotencyKey: "stale-1"}, domain.Approval{
		Action:     domain.ApprovalDeployProd,
		ResourceID: "deploy:prod:stale-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	a2, _, err := h.svc.CreateApproval(ctx, MutateOptions{IdempotencyKey: "stale-2"}, domain.Approval{
		Action:     domain.ApprovalDeployProd,
		ResourceID: "deploy:prod:stale-2",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.store.BackfillApprovalStatusIndexes(ctx, 10); err != nil {
		t.Fatal(err)
	}

	// Inject two stale entries into the pending status index:
	// 1. a1 mutated directly in storage to rejected without updating the status index
	// 2. a ghost approval ID that does not exist in entity storage
	reviewer := "alice"
	a1.Status = domain.ApprovalRejected
	a1.Reviewer = &reviewer
	a1.Revision = 2
	raw1, err := json.Marshal(a1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.store.Save(ctx, domain.KindApproval, raw1, 1); err != nil {
		t.Fatal(err)
	}
	ghostID := "apr_01J00000000000000000000888"
	if err := h.store.SyncApprovalStatusIndex(ctx, ghostID, domain.ApprovalPending); err != nil {
		t.Fatal(err)
	}

	spy.approvalScans.Store(0)
	pending := domain.ApprovalPending
	page, err := h.svc.ListApprovals(ctx, ApprovalListFilter{Status: &pending}, "", 10)
	if err != nil {
		t.Fatalf("ListApprovals with stale entries: %v", err)
	}
	if len(page.Items) != 1 || page.Items[0].ID != a2.ID {
		t.Fatalf("page.Items=%+v, want only [%s]", page.Items, a2.ID)
	}
	if scans := spy.approvalScans.Load(); scans != 0 {
		t.Fatalf("ListApprovals with stale entries performed %d scans; want 0", scans)
	}

	// Verify both stale IDs were lazily pruned from the pending status index.
	idsAfter, _, err := h.store.ListApprovalStatusIDs(ctx, domain.ApprovalPending, "", 50)
	if err != nil {
		t.Fatal(err)
	}
	if len(idsAfter) != 1 || idsAfter[0] != a2.ID {
		t.Fatalf("pending status index after lazy prune=%v, want [%s]", idsAfter, a2.ID)
	}

	// Verify cursor pagination across multiple pages with a third pending approval.
	a3, _, err := h.svc.CreateApproval(ctx, MutateOptions{IdempotencyKey: "stale-3"}, domain.Approval{
		Action:     domain.ApprovalDeployProd,
		ResourceID: "deploy:prod:stale-3",
	})
	if err != nil {
		t.Fatal(err)
	}
	p1, err := h.svc.ListApprovals(ctx, ApprovalListFilter{Status: &pending}, "", 1)
	if err != nil || len(p1.Items) != 1 || p1.NextCursor == "" {
		t.Fatalf("filtered page 1=(%+v, %v)", p1, err)
	}
	p2, err := h.svc.ListApprovals(ctx, ApprovalListFilter{Status: &pending}, p1.NextCursor, 1)
	if err != nil || len(p2.Items) != 1 || p2.NextCursor != "" {
		t.Fatalf("filtered page 2=(%+v, %v)", p2, err)
	}
	if p1.Items[0].ID != a2.ID || p2.Items[0].ID != a3.ID {
		t.Fatalf("paginated IDs = [%s, %s], want [%s, %s]", p1.Items[0].ID, p2.Items[0].ID, a2.ID, a3.ID)
	}

	// Verify *redisstore.EntityStore satisfies AuxStore.
	var _ AuxStore = (*redisstore.EntityStore)(nil)
}

func TestApproveApprovalStatusIndexSyncFailureEmitsEventAndReconciles(t *testing.T) {
	var auxWrap *failApprovalStatusIndexAux
	h := newTestControlHarness(t, func(_ *Config, d *Dependencies) {
		auxWrap = &failApprovalStatusIndexAux{AuxStore: d.Aux}
		d.Aux = auxWrap
	})
	ctx := context.Background()

	apr, _, err := h.svc.CreateApproval(ctx, MutateOptions{IdempotencyKey: "k-sync-fail-create"}, domain.Approval{
		Action:     domain.ApprovalDeployProd,
		ResourceID: "deploy:prod:sync-fail",
	})
	if err != nil {
		t.Fatalf("CreateApproval: %v", err)
	}
	if _, err := h.store.BackfillApprovalStatusIndexes(ctx, 10); err != nil {
		t.Fatalf("BackfillApprovalStatusIndexes: %v", err)
	}

	// Inject a transient status-index failure during ApproveApproval.
	auxWrap.syncErr = errors.New("injected approval status index failure")
	opts := approvalPostDecisionOptions(`"rev-1"`, "k-sync-fail-approve")
	approved, rev, err := h.svc.ApproveApproval(ctx, apr.ID, opts)
	if err != nil {
		t.Fatalf("ApproveApproval returned error on post-save index sync failure: %v", err)
	}
	if approved.Status != domain.ApprovalApproved || rev != 2 {
		t.Fatalf("approved=(%+v, rev=%d), want approved rev=2", approved, rev)
	}

	// The approval.approve event must still have been emitted.
	wantEventID := sagaEventID(opts, "approval:"+string(domain.DecisionApprove), apr.ID)
	foundEvent := false
	events := h.store.outboxEvents("approval.approve")
	for _, ev := range events {
		if ev.ID == wantEventID {
			foundEvent = true
			break
		}
	}
	if !foundEvent {
		t.Fatalf("expected approval.approve event %q to be emitted even when status index sync failed; got %+v", wantEventID, events)
	}

	// Once status-index storage recovers, mutation journal replay reconciles the index.
	auxWrap.syncErr = nil
	if _, err := h.svc.PublishMutationJournals(ctx, 10); err != nil {
		t.Fatalf("PublishMutationJournals: %v", err)
	}
	approvedStatus := domain.ApprovalApproved
	approvedPage, err := h.svc.ListApprovals(ctx, ApprovalListFilter{Status: &approvedStatus}, "", 10)
	if err != nil {
		t.Fatalf("ListApprovals approved: %v", err)
	}
	if len(approvedPage.Items) != 1 || approvedPage.Items[0].ID != apr.ID {
		t.Fatalf("approvedPage.Items=%+v, want [%s]", approvedPage.Items, apr.ID)
	}
	pendingStatus := domain.ApprovalPending
	pendingPage, err := h.svc.ListApprovals(ctx, ApprovalListFilter{Status: &pendingStatus}, "", 10)
	if err != nil {
		t.Fatalf("ListApprovals pending: %v", err)
	}
	if len(pendingPage.Items) != 0 {
		t.Fatalf("pendingPage.Items=%+v, want empty", pendingPage.Items)
	}
}

func TestBackfillMemDecisionStatusIndexesHonorsScanLimit(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()

	const total = 5
	const scanLimit = 2
	for range total {
		seedRegistrationFixture(t, h, domain.Resources{CPUMillis: 4000, MemoryBytes: 4096}, []string{"linux"})
	}

	var totalScanned, totalIndexed int
	for pass := 1; ; pass++ {
		report, err := h.store.BackfillRegistrationStatusIndexes(ctx, scanLimit)
		if err != nil {
			t.Fatalf("pass %d BackfillRegistrationStatusIndexes: %v", pass, err)
		}
		if report.ScannedRegistrations > scanLimit {
			t.Fatalf("pass %d ScannedRegistrations=%d exceeds scanLimit=%d", pass, report.ScannedRegistrations, scanLimit)
		}
		if report.AlreadyCompleted {
			if pass < 4 {
				t.Fatalf("pass %d completed too early (totalScanned=%d)", pass, totalScanned)
			}
			break
		}
		totalScanned += report.ScannedRegistrations
		totalIndexed += report.IndexedRegistrations
		if pass > total+1 {
			t.Fatalf("backfill did not terminate after %d passes", pass)
		}
	}
	if totalScanned != total || totalIndexed != total {
		t.Fatalf("totals=(scanned=%d, indexed=%d), want (%d, %d)", totalScanned, totalIndexed, total, total)
	}
	ids, _, err := h.store.ListRegistrationStatusIDs(ctx, domain.RegistrationPending, "", 10)
	if err != nil {
		t.Fatalf("ListRegistrationStatusIDs: %v", err)
	}
	if len(ids) != total {
		t.Fatalf("indexed registration count=%d, want %d", len(ids), total)
	}
}
