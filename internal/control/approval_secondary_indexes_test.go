package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type spyNoApprovalScanStore struct {
	*memStore
	approvalScans atomic.Int64
}

func (s *spyNoApprovalScanStore) Scan(ctx context.Context, kind domain.EntityKind, cursor string, limit int) ([]json.RawMessage, string, error) {
	if kind == domain.KindApproval {
		s.approvalScans.Add(1)
	}
	return s.memStore.Scan(ctx, kind, cursor, limit)
}

func TestFindApprovalForConsumptionNeverScansApprovalHistory(t *testing.T) {
	var spy *spyNoApprovalScanStore
	h := newTestControlHarness(t, func(c *Config, d *Dependencies) {
		c.ApprovalPolicy.Required = map[domain.ApprovalAction]bool{domain.ApprovalSystemsDelete: true}
		spy = &spyNoApprovalScanStore{memStore: d.Entities.(*memStore)}
		d.Entities = spy
	})
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchShadow, domain.DedupeNone)
	_, sys, _, _, _ := seedBasicInfra(t, h)

	// Mark backfill complete as done at startup.
	if _, err := h.store.BackfillApprovalSecondaryIndexes(ctx, 100); err != nil {
		t.Fatalf("BackfillApprovalSecondaryIndexes: %v", err)
	}

	// Seed 250 historical terminal (consumed & rejected) approvals.
	now := h.clock.Now().UTC()
	reviewer := "alice"
	for i := 0; i < 250; i++ {
		id, err := h.ids.NewEntityID(domain.KindApproval)
		if err != nil {
			t.Fatal(err)
		}
		a := domain.Approval{
			Envelope: domain.Envelope{
				ID:            id,
				SchemaVersion: domain.SchemaV1,
				Revision:      2,
				CreatedAt:     now,
				UpdatedAt:     now,
			},
			Action:     domain.ApprovalSystemsDelete,
			ResourceID: fmt.Sprintf("sys_hist_%04d", i),
			Status:     domain.ApprovalApproved,
			Reviewer:   &reviewer,
			Consumption: &domain.ApprovalConsumption{
				Token:      fmt.Sprintf("tok_hist_%04d", i),
				ConsumedAt: now,
			},
		}
		if i%2 == 1 {
			a.Status = domain.ApprovalRejected
			a.Consumption = nil
		}
		raw, err := json.Marshal(a)
		if err != nil {
			t.Fatal(err)
		}
		if err := h.store.Create(ctx, domain.KindApproval, raw); err != nil {
			t.Fatalf("seed historical approval %d: %v", i, err)
		}
	}

	// Create and approve one active approval for sys.ID.
	a, _, err := h.svc.CreateApproval(ctx, MutateOptions{IdempotencyKey: "create-active"}, domain.Approval{
		Action:     domain.ApprovalSystemsDelete,
		ResourceID: sys.ID,
	})
	if err != nil {
		t.Fatalf("CreateApproval: %v", err)
	}
	a.Status = domain.ApprovalApproved
	if _, _, err := h.svc.PutApproval(ctx, a.ID, approvalDecisionOptions(`"rev-1"`), a); err != nil {
		t.Fatalf("PutApproval: %v", err)
	}

	spy.approvalScans.Store(0)
	if err := h.svc.DeleteSystem(ctx, sys.ID, MutateOptions{
		Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)},
	}); err != nil {
		t.Fatalf("DeleteSystem: %v", err)
	}
	if got := spy.approvalScans.Load(); got != 0 {
		t.Fatalf("findApprovalForConsumption performed %d EntityStore.Scan(KindApproval) calls; want 0", got)
	}
}

func TestFindApprovalForConsumptionSelectionPrecedence(t *testing.T) {
	h := newTestControlHarness(t, func(c *Config, _ *Dependencies) {
		c.ApprovalPolicy.Required = map[domain.ApprovalAction]bool{domain.ApprovalSystemsDelete: true}
	})
	ctx := context.Background()
	action := domain.ApprovalSystemsDelete
	resID := "sys_01ARZ3NDEKTSV4RRFFQ69G5FA1"
	replayToken := "evt_01ARZ3NDEKTSV4RRFFQ69G5FA9"

	// Create pending1 (earliest), approved1, approved2, pending2.
	p1, _, err := h.svc.CreateApproval(ctx, MutateOptions{IdempotencyKey: "p1"}, domain.Approval{Action: action, ResourceID: resID})
	if err != nil {
		t.Fatal(err)
	}
	a1, _, err := h.svc.CreateApproval(ctx, MutateOptions{IdempotencyKey: "a1"}, domain.Approval{Action: action, ResourceID: resID})
	if err != nil {
		t.Fatal(err)
	}
	a2, _, err := h.svc.CreateApproval(ctx, MutateOptions{IdempotencyKey: "a2"}, domain.Approval{Action: action, ResourceID: resID})
	if err != nil {
		t.Fatal(err)
	}

	// Only pending exists -> returns earliest pending (p1).
	active, consumed, err := h.svc.findApprovalForConsumption(ctx, action, resID, replayToken)
	if err != nil || consumed != nil || active == nil || active.ID != p1.ID {
		t.Fatalf("pending-only = (%+v, %+v, %v), want active=%s", active, consumed, err, p1.ID)
	}

	// Approve a1 and a2 -> returns earliest unconsumed approved (a1), even though p1 is earlier.
	a1.Status = domain.ApprovalApproved
	if _, _, err := h.svc.PutApproval(ctx, a1.ID, approvalDecisionOptions(`"rev-1"`), a1); err != nil {
		t.Fatal(err)
	}
	a2.Status = domain.ApprovalApproved
	if _, _, err := h.svc.PutApproval(ctx, a2.ID, approvalDecisionOptions(`"rev-1"`), a2); err != nil {
		t.Fatal(err)
	}
	active, consumed, err = h.svc.findApprovalForConsumption(ctx, action, resID, replayToken)
	if err != nil || consumed != nil || active == nil || active.ID != a1.ID {
		t.Fatalf("approved precedence = (%+v, %+v, %v), want active=%s", active, consumed, err, a1.ID)
	}

	// Consume a1 with replayToken -> lookup with replayToken returns consumed a1 first (even though a2 is approved).
	if err := h.svc.consumeApproval(ctx, a1, replayToken); err != nil {
		t.Fatalf("consumeApproval: %v", err)
	}
	active, consumed, err = h.svc.findApprovalForConsumption(ctx, action, resID, replayToken)
	if err != nil || active != nil || consumed == nil || consumed.ID != a1.ID {
		t.Fatalf("consumed replay precedence = (%+v, %+v, %v), want consumed=%s", active, consumed, err, a1.ID)
	}

	// Different token -> selects next earliest unconsumed approved (a2).
	active, consumed, err = h.svc.findApprovalForConsumption(ctx, action, resID, "evt_other_token")
	if err != nil || consumed != nil || active == nil || active.ID != a2.ID {
		t.Fatalf("different token = (%+v, %+v, %v), want active=%s", active, consumed, err, a2.ID)
	}

	// Inject a stale ID into the active index and verify it is skipped and lazily pruned.
	h.store.mu.Lock()
	h.store.approvalActiveIdx[memApprovalActiveKey(action, resID)]["apr_01ARZ3NDEKTSV4RRFFQ69G5F00"] = struct{}{}
	h.store.mu.Unlock()
	active, consumed, err = h.svc.findApprovalForConsumption(ctx, action, resID, "evt_other_token")
	if err != nil || consumed != nil || active == nil || active.ID != a2.ID {
		t.Fatalf("with stale member = (%+v, %+v, %v), want active=%s", active, consumed, err, a2.ID)
	}
	ids, _, err := h.store.ListActiveApprovalIDs(ctx, action, resID, "", 10)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range ids {
		if id == "apr_01ARZ3NDEKTSV4RRFFQ69G5F00" {
			t.Fatalf("stale approval ID was not lazily pruned from active index")
		}
	}
	_ = errors.New
}
