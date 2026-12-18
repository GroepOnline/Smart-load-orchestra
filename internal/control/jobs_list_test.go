package control

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func seedFilterTestJob(t *testing.T, h *testControlHarness, tenant, poolID, srcID, prfID string, repoID int64, state domain.JobState, idemKey string) domain.Job {
	t.Helper()
	ctx := context.Background()
	now := h.clock.Now()
	j := domain.Job{
		TenantID:       tenant,
		SourceID:       srcID,
		PoolID:         poolID,
		ProfileID:      prfID,
		HandoffMode:    domain.HandoffJITEphemeral,
		Priority:       10,
		TrustTier:      "trusted",
		State:          domain.JobQueued,
		IdempotencyKey: idemKey,
		EstimatedUnits: 1,
	}
	if repoID > 0 {
		j.Impact = &domain.JobImpact{
			WorkloadID:       "org/repo:" + idemKey,
			WorkloadVersion:  "1",
			Repo:             "org/repo",
			RepositoryID:     repoID,
			HeadSHA:          strings.Repeat("a", 40),
			TreeSHA:          strings.Repeat("b", 40),
			Command:          "go test ./...",
			LockfileDigest:   "sha256:" + strings.Repeat("c", 64),
			Platform:         "linux/amd64",
			PolicyDigest:     "sha256:" + strings.Repeat("d", 64),
			ScanFreshnessSec: 300,
			ScannedAt:        now,
			DependencyClosure: []domain.ImpactDependency{
				{Name: "go", Digest: "sha256:" + strings.Repeat("e", 64)},
			},
		}
	}
	created, rev, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-" + idemKey, TenantID: tenant}, j)
	if err != nil {
		t.Fatalf("CreateJob(%s): %v", idemKey, err)
	}
	if state != domain.JobQueued {
		created.State = state
		updated, _, err := h.svc.PutJob(ctx, created.ID, MutateOptions{
			Precondition: Precondition{IfMatch: ptrStr(formatRevETag(rev))},
			TenantID:     tenant,
		}, created)
		if err != nil {
			t.Fatalf("PutJob(%s -> %s): %v", idemKey, state, err)
		}
		return updated
	}
	return created
}

func formatRevETag(rev int64) string {
	return `"rev-` + string(rune('0'+rev)) + `"`
}

func TestListJobsFilteredSingleMultiPaginationAndLazyPrune(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchShadow, domain.DedupeNone)

	poolA, sysA, prf, src, _ := seedBasicInfra(t, h)
	poolB, _, err := h.svc.CreatePool(ctx, MutateOptions{IdempotencyKey: "p-b"}, domain.Pool{
		Name: "pool-b", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
	})
	if err != nil {
		t.Fatal(err)
	}
	sysB := sysA
	sysB.Envelope = domain.Envelope{}
	sysB.PoolID = poolB.ID
	if _, _, err := h.svc.CreateSystem(ctx, MutateOptions{IdempotencyKey: "sys-b"}, sysB); err != nil {
		t.Fatal(err)
	}

	j1 := seedFilterTestJob(t, h, "t-1", poolA.ID, src.ID, prf.ID, 1001, domain.JobQueued, "k1")
	j2 := seedFilterTestJob(t, h, "t-1", poolA.ID, src.ID, prf.ID, 1001, domain.JobRunning, "k2")
	j3 := seedFilterTestJob(t, h, "t-1", poolB.ID, src.ID, prf.ID, 1001, domain.JobSucceeded, "k3")
	j4 := seedFilterTestJob(t, h, "t-2", poolA.ID, src.ID, prf.ID, 2002, domain.JobQueued, "k4")
	j5 := seedFilterTestJob(t, h, "t-1", poolA.ID, src.ID, prf.ID, 1001, domain.JobQueued, "k5")

	// Unfiltered ListJobs still returns all 5 jobs.
	allPage, err := h.svc.ListJobs(ctx, JobListFilter{}, "", 50)
	if err != nil || len(allPage.Items) != 5 {
		t.Fatalf("unfiltered ListJobs len=%d err=%v", len(allPage.Items), err)
	}

	// Single filter: state=succeeded (terminal job included).
	stSucceeded := domain.JobSucceeded
	termPage, err := h.svc.ListJobs(ctx, JobListFilter{State: &stSucceeded}, "", 50)
	if err != nil || len(termPage.Items) != 1 || termPage.Items[0].ID != j3.ID {
		t.Fatalf("state=succeeded page=%+v err=%v", termPage, err)
	}

	// Single filter: tenant_id=t-2.
	t2 := "t-2"
	t2Page, err := h.svc.ListJobs(ctx, JobListFilter{TenantID: &t2}, "", 50)
	if err != nil || len(t2Page.Items) != 1 || t2Page.Items[0].ID != j4.ID {
		t.Fatalf("tenant_id=t-2 page=%+v err=%v", t2Page, err)
	}

	// Multi-filter intersection: repository_id=1001 & pool_id=poolA & state=queued -> j1, j5 with limit=1 pagination.
	repo1001 := int64(1001)
	stQueued := domain.JobQueued
	multiFilter := JobListFilter{
		RepositoryID: &repo1001,
		PoolID:       &poolA.ID,
		State:        &stQueued,
	}
	var collected []string
	cursor := ""
	for range 5 {
		page, err := h.svc.ListJobs(ctx, multiFilter, cursor, 1)
		if err != nil {
			t.Fatalf("multi-filter page cursor=%q: %v", cursor, err)
		}
		for _, item := range page.Items {
			collected = append(collected, item.ID)
		}
		if page.NextCursor == "" {
			break
		}
		cursor = page.NextCursor
	}
	wantMulti := []string{j1.ID, j5.ID}
	slices.Sort(wantMulti)
	if !slices.Equal(collected, wantMulti) {
		t.Fatalf("multi-filter paginated IDs = %v, want %v", collected, wantMulti)
	}

	// Inject stale primary-index members (one missing job, one drifted job j4 that belongs to repo 2002)
	// into repo 1001 index and verify lazy pruning removes both.
	repoKey, err := redisstore.JobRepositoryIndexKey(1001)
	if err != nil {
		t.Fatal(err)
	}
	h.store.mu.Lock()
	h.store.addSetMemberLocked(h.store.jobFilterIdx, repoKey, "job_01J00000000000000000009999")
	h.store.addSetMemberLocked(h.store.jobFilterIdx, repoKey, j4.ID)
	h.store.mu.Unlock()

	repoPage, err := h.svc.ListJobs(ctx, JobListFilter{RepositoryID: &repo1001}, "", 50)
	if err != nil {
		t.Fatalf("repo filter with stale entries: %v", err)
	}
	if len(repoPage.Items) != 4 {
		t.Fatalf("repo 1001 items len = %d, want 4 (j1,j2,j3,j5)", len(repoPage.Items))
	}
	_ = j2

	// Confirm both stale IDs were lazily pruned from the repository index.
	idsAfter, _, err := h.store.ListJobFilterIDs(ctx, redisstore.JobFilterIndex{Kind: redisstore.JobFilterRepository, RepositoryID: 1001}, "", 50)
	if err != nil {
		t.Fatal(err)
	}
	if slices.Contains(idsAfter, "job_01J00000000000000000009999") || slices.Contains(idsAfter, j4.ID) {
		t.Fatalf("stale members not pruned from repo index: %v", idsAfter)
	}
}

func TestListJobsValidationRejectsBadFilters(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()

	badState := domain.JobState("bogus")
	empty := "  "
	zeroRepo := int64(0)
	negRepo := int64(-10)

	cases := []struct {
		name   string
		filter JobListFilter
		limit  int
	}{
		{"unknown state", JobListFilter{State: &badState}, 10},
		{"empty tenant_id", JobListFilter{TenantID: &empty}, 10},
		{"empty pool_id", JobListFilter{PoolID: &empty}, 10},
		{"zero repository_id", JobListFilter{RepositoryID: &zeroRepo}, 10},
		{"negative repository_id", JobListFilter{RepositoryID: &negRepo}, 10},
		{"negative limit", JobListFilter{}, -1},
		{"limit above max", JobListFilter{}, 9999},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := h.svc.ListJobs(ctx, tc.filter, "", tc.limit); controlErrorCode(err) != ErrCodeBadRequest {
				t.Fatalf("ListJobs(%s) err=%v (code=%s), want bad_request", tc.name, err, controlErrorCode(err))
			}
		})
	}
}
