package control

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func (m *memStore) SyncSystemDrainingIndex(_ context.Context, id string, status domain.SystemStatus, deadline *time.Time) error {
	if id == "" {
		return redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.sysDrainingIdx == nil {
		m.sysDrainingIdx = make(map[string]int64)
	}
	if status == domain.SystemDraining && deadline != nil && !deadline.IsZero() {
		m.sysDrainingIdx[id] = deadline.UTC().UnixMilli()
	} else {
		delete(m.sysDrainingIdx, id)
	}
	return nil
}

func (m *memStore) drainingDeadline(id string) (int64, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.sysDrainingIdx == nil {
		return 0, false
	}
	v, ok := m.sysDrainingIdx[id]
	return v, ok
}

func TestSystemDrainingIndexControlLifecycle(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()

	_, sys, _, _, _ := seedBasicInfra(t, h)
	if _, ok := h.store.drainingDeadline(sys.ID); ok {
		t.Fatalf("new system should not be in draining index")
	}

	// Drain without deadline does not index into draining ZSET (no deadline to enforce).
	if _, err := h.svc.DrainSystem(ctx, MutateOptions{IdempotencyKey: "drain-no-dl"}, sys.ID); err != nil {
		t.Fatalf("DrainSystem no deadline: %v", err)
	}
	if _, ok := h.store.drainingDeadline(sys.ID); ok {
		t.Fatalf("draining system without deadline should not be in draining index")
	}

	// Escalate drain with deadline adds to draining index.
	dl1 := int64(120)
	if _, err := h.svc.DrainSystem(ctx, MutateOptions{IdempotencyKey: "drain-dl-1"}, sys.ID, SystemActionOptions{
		Reason:          "maintenance",
		DeadlineSeconds: &dl1,
	}); err != nil {
		t.Fatalf("DrainSystem with deadline: %v", err)
	}
	gotSys, _, err := h.svc.GetSystem(ctx, sys.ID)
	if err != nil {
		t.Fatalf("GetSystem: %v", err)
	}
	if gotSys.DrainDeadlineAt == nil {
		t.Fatalf("expected non-nil DrainDeadlineAt")
	}
	deadline1 := gotSys.DrainDeadlineAt.UTC().UnixMilli()
	if got, ok := h.store.drainingDeadline(sys.ID); !ok || got != deadline1 {
		t.Fatalf("after DrainSystem: got=(%d, %v), want=(%d, true)", got, ok, deadline1)
	}

	// Escalate drain (tighter deadline) updates deadline score in index.
	dl2 := int64(10)
	if _, err := h.svc.DrainSystem(ctx, MutateOptions{IdempotencyKey: "drain-dl-2"}, sys.ID, SystemActionOptions{
		Reason:          "urgent",
		DeadlineSeconds: &dl2,
	}); err != nil {
		t.Fatalf("DrainSystem escalate: %v", err)
	}
	gotSys, _, err = h.svc.GetSystem(ctx, sys.ID)
	if err != nil {
		t.Fatalf("GetSystem: %v", err)
	}
	deadline2 := gotSys.DrainDeadlineAt.UTC().UnixMilli()
	if deadline2 >= deadline1 {
		t.Fatalf("expected escalated deadline %d < %d", deadline2, deadline1)
	}
	if got, ok := h.store.drainingDeadline(sys.ID); !ok || got != deadline2 {
		t.Fatalf("after DrainSystem escalate: got=(%d, %v), want=(%d, true)", got, ok, deadline2)
	}

	// Decommission removes system from draining index.
	if _, err := h.svc.transitionSystem(ctx, MutateOptions{IdempotencyKey: "decommission-1"}, sys.ID, domain.SystemDecommission); err != nil {
		t.Fatalf("DecommissionSystem: %v", err)
	}
	if _, ok := h.store.drainingDeadline(sys.ID); ok {
		t.Fatalf("after DecommissionSystem: system should be removed from draining index")
	}

	// Second system: drain with deadline, then Delete removes it from draining index.
	sys2Candidate := sys
	sys2Candidate.Envelope = domain.Envelope{}
	sys2Candidate.Status = domain.SystemOnline
	sys2Candidate.DrainDeadlineAt = nil
	sys2Candidate.DrainForce = nil
	sys2Candidate.MaintenanceReason = nil
	sys2, _, err := h.svc.CreateSystem(ctx, MutateOptions{IdempotencyKey: "sys-drain-2"}, sys2Candidate)
	if err != nil {
		t.Fatalf("CreateSystem 2: %v", err)
	}
	dl4 := int64(30)
	if _, err := h.svc.DrainSystem(ctx, MutateOptions{IdempotencyKey: "drain-dl-4"}, sys2.ID, SystemActionOptions{
		Reason:          "before-delete",
		DeadlineSeconds: &dl4,
	}); err != nil {
		t.Fatalf("DrainSystem 4: %v", err)
	}
	if _, ok := h.store.drainingDeadline(sys2.ID); !ok {
		t.Fatalf("expected system 2 in draining index before delete")
	}
	gotSys, rev, err := h.svc.GetSystem(ctx, sys2.ID)
	if err != nil {
		t.Fatalf("GetSystem before delete: %v", err)
	}
	etag := fmt.Sprintf(`"rev-%d"`, rev)
	if err := h.svc.DeleteSystem(ctx, gotSys.ID, MutateOptions{Precondition: Precondition{IfMatch: &etag}}); err != nil {
		t.Fatalf("DeleteSystem: %v", err)
	}
	if _, ok := h.store.drainingDeadline(sys2.ID); ok {
		t.Fatalf("after DeleteSystem: system should be removed from draining index")
	}
}
