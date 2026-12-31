package control

import (
	"context"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestListApprovalFilterAndLimit(t *testing.T) {
	statusPending := ListApprovalStatusPending
	limit := 15

	filter, gotLimit, err := listApprovalFilterAndLimit(ListApprovalParams{
		Status: &statusPending,
		Limit:  &limit,
	}, 50)
	if err != nil {
		t.Fatalf("listApprovalFilterAndLimit valid: %v", err)
	}
	if gotLimit != 15 {
		t.Fatalf("limit = %d, want 15", gotLimit)
	}
	if filter.Status == nil || *filter.Status != domain.ApprovalPending {
		t.Fatalf("filter.Status = %v, want pending", filter.Status)
	}

	emptyFilter, defaultLim, err := listApprovalFilterAndLimit(ListApprovalParams{}, 50)
	if err != nil || !emptyFilter.IsEmpty() || defaultLim != 50 {
		t.Fatalf("empty params => filter=%+v limit=%d err=%v, want empty and 50", emptyFilter, defaultLim, err)
	}

	badLimit := 0
	if _, _, err := listApprovalFilterAndLimit(ListApprovalParams{Limit: &badLimit}, 50); err == nil {
		t.Fatal("limit=0 unexpectedly accepted")
	}
}

func TestApprovalTransportDecisionEndpoints(t *testing.T) {
	stub := &stubApprovalService{
		item: domain.Approval{
			Envelope: domain.Envelope{ID: "apr_01J00000000000000000000001", Revision: 2},
			Status:   domain.ApprovalApproved,
		},
		rev: 2,
	}
	adapter := NewApprovalTransport(stub, 20)
	ctx := context.Background()
	dry := true

	approveRes, err := adapter.ApproveApproval(ctx, ApproveApprovalRequestObject{
		Id: "apr_01J00000000000000000000001",
		Params: ApproveApprovalParams{
			IdempotencyKey: "idem-apr-1",
			IfMatch:        `"rev-1"`,
			DryRun:         &dry,
		},
	})
	if err != nil {
		t.Fatalf("ApproveApproval: %v", err)
	}
	approved, ok := approveRes.(ApproveApproval200JSONResponse)
	if !ok {
		t.Fatalf("approve response type=%T", approveRes)
	}
	if approved.Headers.ETag == nil || *approved.Headers.ETag != `"rev-2"` {
		t.Fatalf("approve etag=%v", approved.Headers.ETag)
	}
	if stub.lastID != "apr_01J00000000000000000000001" || stub.lastOpts.IdempotencyKey != "idem-apr-1" ||
		stub.lastOpts.Precondition.IfMatch == nil || *stub.lastOpts.Precondition.IfMatch != `"rev-1"` || !stub.lastOpts.DryRun {
		t.Fatalf("approve forwarded id=%q opts=%+v", stub.lastID, stub.lastOpts)
	}

	stub.item.Status = domain.ApprovalRejected
	rejectRes, err := adapter.RejectApproval(ctx, RejectApprovalRequestObject{
		Id: "apr_01J00000000000000000000002",
		Params: RejectApprovalParams{
			IdempotencyKey: "idem-apr-2",
			IfMatch:        `"rev-1"`,
		},
	})
	if err != nil {
		t.Fatalf("RejectApproval: %v", err)
	}
	rejected, ok := rejectRes.(RejectApproval200JSONResponse)
	if !ok {
		t.Fatalf("reject response type=%T", rejectRes)
	}
	if rejected.Headers.ETag == nil || *rejected.Headers.ETag != `"rev-2"` {
		t.Fatalf("reject etag=%v", rejected.Headers.ETag)
	}
	if stub.lastID != "apr_01J00000000000000000000002" || stub.lastOpts.IdempotencyKey != "idem-apr-2" || stub.lastOpts.DryRun {
		t.Fatalf("reject forwarded id=%q opts=%+v", stub.lastID, stub.lastOpts)
	}
}

func TestApprovalTransportJobApprovalGateAction(t *testing.T) {
	stub := &stubApprovalService{
		item: domain.Approval{
			Envelope:   domain.Envelope{ID: "apr_01J00000000000000000000010", Revision: 2},
			Action:     domain.ApprovalJobGate,
			ResourceID: "job_01J00000000000000000000010",
			Status:     domain.ApprovalApproved,
		},
		rev: 2,
	}
	adapter := NewApprovalTransport(stub, 20)
	res, err := adapter.ApproveApproval(context.Background(), ApproveApprovalRequestObject{
		Id: "apr_01J00000000000000000000010",
		Params: ApproveApprovalParams{
			IdempotencyKey: "idem-gate-1",
			IfMatch:        `"rev-1"`,
		},
	})
	if err != nil {
		t.Fatalf("ApproveApproval(job:approval_gate): %v", err)
	}
	okRes, ok := res.(ApproveApproval200JSONResponse)
	if !ok {
		t.Fatalf("response type=%T", res)
	}
	if okRes.Body.Action != JobApprovalGate {
		t.Fatalf("action = %q, want %q", okRes.Body.Action, JobApprovalGate)
	}
	if okRes.Body.ResourceId != "job_01J00000000000000000000010" {
		t.Fatalf("resource_id = %q, want job_01J00000000000000000000010", okRes.Body.ResourceId)
	}
}
