package control

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func approvalPostDecisionOptions(ifMatch, key string) MutateOptions {
	opts := approvalDecisionOptions(ifMatch)
	opts.IdempotencyKey = key
	return opts
}

func TestApproveAndRejectApprovalEndpoints(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()

	// Create two pending approvals.
	apr1, _, err := h.svc.CreateApproval(ctx, MutateOptions{IdempotencyKey: "k-apr-dec-1"}, domain.Approval{
		Action: domain.ApprovalDeployProd, ResourceID: "deploy:prod:api", Status: domain.ApprovalPending,
	})
	if err != nil {
		t.Fatalf("CreateApproval 1: %v", err)
	}
	apr2, _, err := h.svc.CreateApproval(ctx, MutateOptions{IdempotencyKey: "k-apr-dec-2"}, domain.Approval{
		Action: domain.ApprovalSystemsDelete, ResourceID: "sys_01", Status: domain.ApprovalPending,
	})
	if err != nil {
		t.Fatalf("CreateApproval 2: %v", err)
	}

	// Dry-run validates without persisting or bumping revision.
	dryOpts := approvalPostDecisionOptions(`"rev-1"`, "k-dry-1")
	dryOpts.DryRun = true
	dryRes, dryRev, err := h.svc.ApproveApproval(ctx, apr1.ID, dryOpts)
	if err != nil {
		t.Fatalf("ApproveApproval dry-run: %v", err)
	}
	if dryRes.Status != domain.ApprovalApproved || dryRev != 2 {
		t.Fatalf("dry-run result status=%q rev=%d, want approved/2", dryRes.Status, dryRev)
	}
	stillPending, stillRev, err := h.svc.GetApproval(ctx, apr1.ID)
	if err != nil {
		t.Fatalf("GetApproval after dry-run: %v", err)
	}
	if stillPending.Status != domain.ApprovalPending || stillRev != 1 {
		t.Fatalf("dry-run mutated stored approval: status=%q rev=%d", stillPending.Status, stillRev)
	}

	// Real approve succeeds, binds reviewer, and bumps revision.
	approved, rev, err := h.svc.ApproveApproval(ctx, apr1.ID, approvalPostDecisionOptions(`"rev-1"`, "k-approve-1"))
	if err != nil {
		t.Fatalf("ApproveApproval: %v", err)
	}
	if approved.Status != domain.ApprovalApproved || rev != 2 || approved.Reviewer == nil || *approved.Reviewer != "reviewer-1" {
		t.Fatalf("approved=%+v rev=%d", approved, rev)
	}

	// Idempotent replay with same key returns cached result without bumping revision.
	replayed, replayRev, err := h.svc.ApproveApproval(ctx, apr1.ID, approvalPostDecisionOptions(`"rev-1"`, "k-approve-1"))
	if err != nil {
		t.Fatalf("ApproveApproval replay: %v", err)
	}
	if replayed.Status != domain.ApprovalApproved || replayRev != 2 {
		t.Fatalf("replay=%+v rev=%d", replayed, replayRev)
	}

	// Duplicate approve with new key and current If-Match fails with 409 Conflict without bumping revision.
	if _, _, err := h.svc.ApproveApproval(ctx, apr1.ID, approvalPostDecisionOptions(`"rev-2"`, "k-approve-dup")); err == nil {
		t.Fatal("expected 409 Conflict on duplicate ApproveApproval")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 409 {
		t.Fatalf("duplicate approve err=%v, want 409", err)
	}
	// Rejecting an already-approved gate also fails with 409 Conflict.
	if _, _, err := h.svc.RejectApproval(ctx, apr1.ID, approvalPostDecisionOptions(`"rev-2"`, "k-reject-after-approve")); err == nil {
		t.Fatal("expected 409 Conflict on RejectApproval after approve")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 409 {
		t.Fatalf("reject after approve err=%v, want 409", err)
	}
	// Stale If-Match fails with 412 Precondition Failed.
	if _, _, err := h.svc.ApproveApproval(ctx, apr1.ID, approvalPostDecisionOptions(`"rev-1"`, "k-approve-stale")); err == nil {
		t.Fatal("expected 412 Precondition Failed on stale If-Match")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 412 {
		t.Fatalf("stale if-match err=%v, want 412", err)
	}
	// Verify revision never bumped beyond 2.
	if _, curRev, err := h.svc.GetApproval(ctx, apr1.ID); err != nil || curRev != 2 {
		t.Fatalf("revision after rejected retries = %d (err=%v), want 2", curRev, err)
	}

	// Reject pending approval succeeds.
	rejected, rejRev, err := h.svc.RejectApproval(ctx, apr2.ID, approvalPostDecisionOptions(`"rev-1"`, "k-reject-2"))
	if err != nil {
		t.Fatalf("RejectApproval: %v", err)
	}
	if rejected.Status != domain.ApprovalRejected || rejRev != 2 || rejected.Reviewer == nil || *rejected.Reviewer != "reviewer-1" {
		t.Fatalf("rejected=%+v rev=%d", rejected, rejRev)
	}
	// Duplicate reject fails with 409 Conflict without bumping revision.
	if _, _, err := h.svc.RejectApproval(ctx, apr2.ID, approvalPostDecisionOptions(`"rev-2"`, "k-reject-2-dup")); err == nil {
		t.Fatal("expected 409 Conflict on duplicate RejectApproval")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 409 {
		t.Fatalf("duplicate reject err=%v, want 409", err)
	}
}

func TestApproveApprovalAuthorizationAndPreconditions(t *testing.T) {
	h := newTestControlHarness(t, func(c *Config, _ *Dependencies) {
		c.ApprovalPolicy.Required = map[domain.ApprovalAction]bool{domain.ApprovalDeployProd: true}
		c.ApprovalPolicy.DeployKeyPrefixes = []string{"deploy:prod:"}
	})
	ctx := context.Background()

	apr, _, err := h.svc.CreateApproval(ctx, MutateOptions{IdempotencyKey: "k-apr-auth"}, domain.Approval{
		Action: domain.ApprovalDeployProd, ResourceID: "deploy:prod:web", Status: domain.ApprovalPending,
	})
	if err != nil {
		t.Fatalf("CreateApproval: %v", err)
	}

	// Invalid ID -> 400
	if _, _, err := h.svc.ApproveApproval(ctx, "bad-id", approvalPostDecisionOptions(`"rev-1"`, "k-1")); err == nil {
		t.Fatal("expected 400 on invalid approval id")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 400 {
		t.Fatalf("invalid id err=%v, want 400", err)
	}

	// Missing If-Match -> 428
	noMatch := approvalPostDecisionOptions(`"rev-1"`, "k-2")
	noMatch.Precondition.IfMatch = nil
	if _, _, err := h.svc.ApproveApproval(ctx, apr.ID, noMatch); err == nil {
		t.Fatal("expected 428 on missing If-Match")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 428 {
		t.Fatalf("missing if-match err=%v, want 428", err)
	}

	// Missing Idempotency-Key -> 400
	if _, _, err := h.svc.ApproveApproval(ctx, apr.ID, approvalPostDecisionOptions(`"rev-1"`, "")); err == nil {
		t.Fatal("expected 400 on missing Idempotency-Key")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 400 {
		t.Fatalf("missing key err=%v, want 400", err)
	}

	// Missing reviewer / scope -> 403
	noReviewer := approvalPostDecisionOptions(`"rev-1"`, "k-3")
	noReviewer.Reviewer = ""
	if _, _, err := h.svc.ApproveApproval(ctx, apr.ID, noReviewer); err == nil {
		t.Fatal("expected 403 on missing reviewer")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 403 {
		t.Fatalf("missing reviewer err=%v, want 403", err)
	}
	noScope := approvalPostDecisionOptions(`"rev-1"`, "k-4")
	noScope.Scopes = []string{"control:write"}
	if _, _, err := h.svc.ApproveApproval(ctx, apr.ID, noScope); err == nil {
		t.Fatal("expected 403 on unauthorized reviewer scope")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 403 {
		t.Fatalf("unauthorized scope err=%v, want 403", err)
	}

	// PutApproval unchanged status on pending gate -> 409 without revision bump.
	if _, _, err := h.svc.PutApproval(ctx, apr.ID, approvalDecisionOptions(`"rev-1"`), apr); err == nil {
		t.Fatal("expected 409 on unchanged pending PutApproval")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 409 {
		t.Fatalf("unchanged pending put err=%v, want 409", err)
	}

	// Approve, then consume, then verify ApproveApproval/RejectApproval return 409.
	if _, _, err := h.svc.ApproveApproval(ctx, apr.ID, approvalPostDecisionOptions(`"rev-1"`, "k-ok")); err != nil {
		t.Fatalf("ApproveApproval: %v", err)
	}
	if err := h.svc.requireApproval(ctx, domain.ApprovalDeployProd, apr.ResourceID, MutateOptions{IdempotencyKey: "k-consume"}, "test:consume"); err != nil {
		t.Fatalf("requireApproval consume: %v", err)
	}
	_, consumedRev, err := h.svc.GetApproval(ctx, apr.ID)
	if err != nil {
		t.Fatalf("GetApproval consumed: %v", err)
	}
	etag := fmt.Sprintf(`"rev-%d"`, consumedRev)
	if _, _, err := h.svc.ApproveApproval(ctx, apr.ID, approvalPostDecisionOptions(etag, "k-consumed-approve")); err == nil {
		t.Fatal("expected 409 on consumed ApproveApproval")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 409 {
		t.Fatalf("consumed approve err=%v, want 409", err)
	}
	// PutApproval unchanged status on approved gate -> 409 without revision bump.
	cur, _, err := h.svc.GetApproval(ctx, apr.ID)
	if err != nil {
		t.Fatalf("GetApproval before consumed put: %v", err)
	}
	if _, _, err := h.svc.PutApproval(ctx, apr.ID, approvalDecisionOptions(etag), cur); err == nil {
		t.Fatal("expected 409 on consumed/unchanged PutApproval")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 409 {
		t.Fatalf("consumed put err=%v, want 409", err)
	}
	if _, afterRev, err := h.svc.GetApproval(ctx, apr.ID); err != nil || afterRev != consumedRev {
		t.Fatalf("revision changed from %d to %d (err=%v)", consumedRev, afterRev, err)
	}
}

func TestListApprovalsStatusFilterAndPagination(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()

	// Create 9 approvals interleaved: 3 pending, 4 approved, 2 rejected.
	var wantPending, wantApproved, wantRejected []string
	for i := range 9 {
		apr, _, err := h.svc.CreateApproval(ctx, MutateOptions{IdempotencyKey: fmt.Sprintf("k-list-%d", i)}, domain.Approval{
			Action: domain.ApprovalDeployProd, ResourceID: fmt.Sprintf("deploy:prod:svc-%d", i), Status: domain.ApprovalPending,
		})
		if err != nil {
			t.Fatalf("CreateApproval %d: %v", i, err)
		}
		switch i % 3 {
		case 0:
			wantPending = append(wantPending, apr.ID)
		case 1:
			if _, _, err := h.svc.ApproveApproval(ctx, apr.ID, approvalPostDecisionOptions(`"rev-1"`, fmt.Sprintf("k-app-%d", i))); err != nil {
				t.Fatalf("ApproveApproval %d: %v", i, err)
			}
			wantApproved = append(wantApproved, apr.ID)
		case 2:
			if i == 8 {
				if _, _, err := h.svc.ApproveApproval(ctx, apr.ID, approvalPostDecisionOptions(`"rev-1"`, fmt.Sprintf("k-app-%d", i))); err != nil {
					t.Fatalf("ApproveApproval %d: %v", i, err)
				}
				wantApproved = append(wantApproved, apr.ID)
			} else {
				if _, _, err := h.svc.RejectApproval(ctx, apr.ID, approvalPostDecisionOptions(`"rev-1"`, fmt.Sprintf("k-rej-%d", i))); err != nil {
					t.Fatalf("RejectApproval %d: %v", i, err)
				}
				wantRejected = append(wantRejected, apr.ID)
			}
		}
	}

	collectAll := func(status domain.ApprovalStatus, limit int) []string {
		t.Helper()
		var got []string
		cursor := ""
		pages := 0
		for {
			page, err := h.svc.ListApprovals(ctx, ApprovalListFilter{Status: &status}, cursor, limit)
			if err != nil {
				t.Fatalf("ListApprovals status=%s cursor=%q: %v", status, cursor, err)
			}
			pages++
			if len(page.Items) > limit {
				t.Fatalf("page size %d > limit %d", len(page.Items), limit)
			}
			for _, item := range page.Items {
				if item.Status != status {
					t.Fatalf("got status %q, want %q", item.Status, status)
				}
				got = append(got, item.ID)
			}
			if page.NextCursor == "" {
				break
			}
			if len(page.Items) != limit {
				t.Fatalf("partial page (%d < %d) returned non-empty next_cursor %q", len(page.Items), limit, page.NextCursor)
			}
			cursor = page.NextCursor
		}
		if pages == 0 {
			t.Fatal("expected at least one page")
		}
		return got
	}

	if got := collectAll(domain.ApprovalPending, 2); len(got) != len(wantPending) {
		t.Fatalf("pending count=%d want=%d (%v vs %v)", len(got), len(wantPending), got, wantPending)
	}
	if got := collectAll(domain.ApprovalApproved, 2); len(got) != len(wantApproved) {
		t.Fatalf("approved count=%d want=%d (%v vs %v)", len(got), len(wantApproved), got, wantApproved)
	}
	if got := collectAll(domain.ApprovalRejected, 1); len(got) != len(wantRejected) {
		t.Fatalf("rejected count=%d want=%d (%v vs %v)", len(got), len(wantRejected), got, wantRejected)
	}

	// Invalid status filter -> 400
	badStatus := domain.ApprovalStatus("invalid")
	if _, err := h.svc.ListApprovals(ctx, ApprovalListFilter{Status: &badStatus}, "", 10); err == nil {
		t.Fatal("expected 400 on invalid approval status filter")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 400 {
		t.Fatalf("invalid status err=%v, want 400", err)
	}

	// Invalid limit -> 400
	pending := domain.ApprovalPending
	if _, err := h.svc.ListApprovals(ctx, ApprovalListFilter{Status: &pending}, "", -1); err == nil {
		t.Fatal("expected 400 on negative limit")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 400 {
		t.Fatalf("negative limit err=%v, want 400", err)
	}
}

func TestRequireApprovalModeHandlesRejectedApproval(t *testing.T) {
	h := newTestControlHarness(t, func(c *Config, _ *Dependencies) {
		c.ApprovalPolicy.Required = map[domain.ApprovalAction]bool{domain.ApprovalDeployProd: true}
		c.ApprovalPolicy.DeployKeyPrefixes = []string{"deploy:prod:"}
	})
	ctx := context.Background()

	apr, _, err := h.svc.CreateApproval(ctx, MutateOptions{IdempotencyKey: "k-apr-rej-mode"}, domain.Approval{
		Action: domain.ApprovalDeployProd, ResourceID: "deploy:prod:rej", Status: domain.ApprovalPending,
	})
	if err != nil {
		t.Fatalf("CreateApproval: %v", err)
	}
	if _, _, err := h.svc.RejectApproval(ctx, apr.ID, approvalPostDecisionOptions(`"rev-1"`, "k-apr-rej-decide")); err != nil {
		t.Fatalf("RejectApproval: %v", err)
	}
	// After rejection, requiring approval must not grant the mutation and must request a fresh pending approval.
	err = h.svc.requireApprovalMode(ctx, domain.ApprovalDeployProd, "deploy:prod:rej", MutateOptions{IdempotencyKey: "k-apr-rej-use"}, "deploy", true)
	var reqErr *ApprovalRequiredError
	if !errors.As(err, &reqErr) {
		t.Fatalf("expected ApprovalRequiredError after rejected approval, got %v", err)
	}
	if reqErr.Approval.ID == apr.ID || reqErr.Approval.Status != domain.ApprovalPending {
		t.Fatalf("expected fresh pending approval distinct from %s, got %+v", apr.ID, reqErr.Approval)
	}
}
