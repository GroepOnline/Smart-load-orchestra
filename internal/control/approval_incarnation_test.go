package control

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestDeleteSystemRecreatedIncarnationRequiresFreshApproval(t *testing.T) {
	h := newTestControlHarness(t, func(c *Config, _ *Dependencies) {
		c.ApprovalPolicy.Required = map[domain.ApprovalAction]bool{domain.ApprovalSystemsDelete: true}
	})
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchShadow, domain.DedupeNone)
	_, sys, _, _, _ := seedBasicInfra(t, h)
	deleteOpts := MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}

	err := h.svc.DeleteSystem(ctx, sys.ID, deleteOpts)
	var required *ApprovalRequiredError
	if !errors.As(err, &required) {
		t.Fatalf("first delete err=%v, want ApprovalRequiredError", err)
	}
	approval := required.Approval
	approval.Status = domain.ApprovalApproved
	if _, _, err := h.svc.PutApproval(ctx, approval.ID, approvalDecisionOptions(`"rev-1"`), approval); err != nil {
		t.Fatalf("approve first delete: %v", err)
	}
	if err := h.svc.DeleteSystem(ctx, sys.ID, deleteOpts); err != nil {
		t.Fatalf("approved first delete: %v", err)
	}

	h.clock.Advance(49 * time.Hour)
	if reaped, err := h.svc.ReapMutationJournals(ctx, 100); err != nil || reaped == 0 {
		t.Fatalf("reap first delete journal reaped=%d err=%v", reaped, err)
	}

	if _, _, err := h.svc.CreateSystem(ctx, MutateOptions{
		IdempotencyKey: "recreate-system-incarnation",
		Precondition:   Precondition{IfNoneMatch: ptrStr("*")},
	}, sys); err != nil {
		t.Fatalf("recreate system incarnation: %v", err)
	}

	err = h.svc.DeleteSystem(ctx, sys.ID, deleteOpts)
	var secondRequired *ApprovalRequiredError
	if !errors.As(err, &secondRequired) {
		t.Fatalf("second delete err=%v, want a fresh ApprovalRequiredError", err)
	}
	if secondRequired.Approval.ID == approval.ID {
		t.Fatalf("second delete reused approval %q", approval.ID)
	}
	if _, _, err := h.svc.GetSystem(ctx, sys.ID); err != nil {
		t.Fatalf("recreated system was deleted without a fresh approval: %v", err)
	}
}
