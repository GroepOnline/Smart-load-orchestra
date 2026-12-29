package control

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func BenchmarkListApprovalsPending(b *testing.B) {
	for _, tc := range []struct {
		name       string
		historical int
		pending    int
		pageLimit  int
	}{
		{name: "hist_200_pending_10", historical: 200, pending: 10, pageLimit: 25},
		{name: "hist_1000_pending_10", historical: 1000, pending: 10, pageLimit: 25},
	} {
		b.Run(tc.name, func(b *testing.B) {
			svc, spy, clock, ids := newBatchBenchService(b)
			ctx := context.Background()
			now := clock.Now().UTC()
			reviewer := "alice"

			for i := range tc.historical {
				id, err := ids.NewEntityID(domain.KindApproval)
				if err != nil {
					b.Fatal(err)
				}
				status := domain.ApprovalApproved
				if i%2 == 1 {
					status = domain.ApprovalRejected
				}
				a := domain.Approval{
					Envelope: domain.Envelope{
						ID:            id,
						SchemaVersion: domain.SchemaV1,
						Revision:      2,
						CreatedAt:     now,
						UpdatedAt:     now,
					},
					Action:     domain.ApprovalDeployProd,
					ResourceID: fmt.Sprintf("deploy:prod:hist-%04d", i),
					Status:     status,
					Reviewer:   &reviewer,
				}
				raw, err := json.Marshal(a)
				if err != nil {
					b.Fatal(err)
				}
				if err := spy.Create(ctx, domain.KindApproval, raw); err != nil {
					b.Fatal(err)
				}
			}

			for i := range tc.pending {
				if _, _, err := svc.CreateApproval(ctx, MutateOptions{
					IdempotencyKey: fmt.Sprintf("bench-pending-%d", i),
				}, domain.Approval{
					Action:     domain.ApprovalDeployProd,
					ResourceID: fmt.Sprintf("deploy:prod:pending-%02d", i),
				}); err != nil {
					b.Fatal(err)
				}
			}

			pendingStatus := domain.ApprovalPending
			// Warm up any one-time lazy backfill outside the timed loop.
			warm, err := svc.ListApprovals(ctx, ApprovalListFilter{Status: &pendingStatus}, "", tc.pageLimit)
			if err != nil {
				b.Fatalf("warm ListApprovals: %v", err)
			}
			if len(warm.Items) != tc.pending {
				b.Fatalf("warm ListApprovals len=%d, want %d", len(warm.Items), tc.pending)
			}

			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				page, err := svc.ListApprovals(ctx, ApprovalListFilter{Status: &pendingStatus}, "", tc.pageLimit)
				if err != nil {
					b.Fatalf("ListApprovals: %v", err)
				}
				if len(page.Items) != tc.pending {
					b.Fatalf("ListApprovals len=%d, want %d", len(page.Items), tc.pending)
				}
			}
		})
	}
}
