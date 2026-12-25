package control

import (
	"context"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func strPtr(s string) *string                     { return &s }
func statePtr(s domain.JobState) *domain.JobState { return &s }
func int64Ptr(v int64) *int64                     { return &v }

func TestBulkCancelJobsByFilterAndIdempotentReplay(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchShadow, domain.DedupeNone)
	poolA, sysA, prf, src, _ := seedBasicInfra(t, h)
	otherPool, _, err := h.svc.CreatePool(ctx, MutateOptions{IdempotencyKey: "pool-other"}, domain.Pool{
		Name: "other-pool", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
	})
	if err != nil {
		t.Fatalf("CreatePool(other): %v", err)
	}
	sysB := sysA
	sysB.Envelope = domain.Envelope{}
	sysB.PoolID = otherPool.ID
	if _, _, err := h.svc.CreateSystem(ctx, MutateOptions{IdempotencyKey: "sys-other"}, sysB); err != nil {
		t.Fatalf("CreateSystem(other): %v", err)
	}

	jQueued := seedFilterTestJob(t, h, "t-bulk", poolA.ID, src.ID, prf.ID, 0, domain.JobQueued, "k-q")
	jRunning := seedFilterTestJob(t, h, "t-bulk", poolA.ID, src.ID, prf.ID, 0, domain.JobRunning, "k-r")
	jCancelled := seedFilterTestJob(t, h, "t-bulk", poolA.ID, src.ID, prf.ID, 0, domain.JobCancelled, "k-c")
	jSucceeded := seedFilterTestJob(t, h, "t-bulk", poolA.ID, src.ID, prf.ID, 0, domain.JobSucceeded, "k-s")
	jOtherPool := seedFilterTestJob(t, h, "t-bulk", otherPool.ID, src.ID, prf.ID, 0, domain.JobRunning, "k-o")

	report, err := h.svc.BulkCancelJobs(ctx, MutateOptions{IdempotencyKey: "bulk-cancel-1"}, BulkJobRequest{
		Filter: &JobListFilter{PoolID: strPtr(poolA.ID)},
		Reason: "degraded pool eu-1",
	})
	if err != nil {
		t.Fatalf("BulkCancelJobs: %v", err)
	}
	if report.DryRun || report.Reason != "degraded pool eu-1" {
		t.Fatalf("report metadata = %+v", report)
	}
	if report.Requested != 4 || report.Matched != 4 || report.Succeeded != 2 || report.AlreadyInactive != 1 || report.Failed != 1 || report.Truncated {
		t.Fatalf("report counts = %+v; want req=4 matched=4 succ=2 already=1 failed=1 trunc=false", report)
	}
	if len(report.Results) != 4 {
		t.Fatalf("len(results) = %d; want 4", len(report.Results))
	}
	for i := 1; i < len(report.Results); i++ {
		if report.Results[i-1].JobID >= report.Results[i].JobID {
			t.Fatalf("results not strictly sorted by job_id: %+v", report.Results)
		}
	}
	byID := map[string]BulkJobResult{}
	for _, r := range report.Results {
		byID[r.JobID] = r
	}
	if byID[jQueued.ID].Status != BulkJobStatusSucceeded || byID[jRunning.ID].Status != BulkJobStatusSucceeded {
		t.Fatalf("expected active jobs succeeded: %+v", byID)
	}
	if byID[jCancelled.ID].Status != BulkJobStatusAlreadyInactive {
		t.Fatalf("expected cancelled job already_inactive: %+v", byID[jCancelled.ID])
	}
	if byID[jSucceeded.ID].Status != BulkJobStatusFailed || byID[jSucceeded.ID].ErrorCode != string(ErrCodeStateConflict) || byID[jSucceeded.ID].StatusCode != 409 {
		t.Fatalf("expected succeeded job conflict failure: %+v", byID[jSucceeded.ID])
	}
	// Job on other pool must remain running.
	otherStored, _, err := h.svc.GetJob(ctx, jOtherPool.ID)
	if err != nil || otherStored.State != domain.JobRunning {
		t.Fatalf("other pool job mutated: state=%s err=%v", otherStored.State, err)
	}

	// Replay with identical Idempotency-Key returns the exact original report.
	replayed, err := h.svc.BulkCancelJobs(ctx, MutateOptions{IdempotencyKey: "bulk-cancel-1"}, BulkJobRequest{
		Filter: &JobListFilter{PoolID: strPtr(poolA.ID)},
		Reason: "degraded pool eu-1",
	})
	if err != nil {
		t.Fatalf("replay BulkCancelJobs: %v", err)
	}
	if replayed.Succeeded != 2 || replayed.AlreadyInactive != 1 || replayed.Failed != 1 {
		t.Fatalf("replayed report = %+v; want exact original counts", replayed)
	}

	// Reusing same Idempotency-Key with different payload returns 409 mismatch.
	_, err = h.svc.BulkCancelJobs(ctx, MutateOptions{IdempotencyKey: "bulk-cancel-1"}, BulkJobRequest{
		Filter: &JobListFilter{PoolID: strPtr(otherPool.ID)},
	})
	if ce, ok := AsControlError(err); !ok || ce.Code != ErrCodeIdempotencyMismatch {
		t.Fatalf("mismatched replay err = %v; want ERR_IDEMPOTENCY_MISMATCH", err)
	}
}

func TestBulkCancelJobsByIDsPartialFailuresAndDryRun(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchShadow, domain.DedupeNone)
	poolID, sourceID, profileID := newJobFixtureDeps(t, h)

	jActive := seedFilterTestJob(t, h, "t-ids", poolID, sourceID, profileID, 0, domain.JobRunning, "id-act")
	jCancelled := seedFilterTestJob(t, h, "t-ids", poolID, sourceID, profileID, 0, domain.JobCancelled, "id-can")
	jFailed := seedFilterTestJob(t, h, "t-ids", poolID, sourceID, profileID, 0, domain.JobFailed, "id-fail")
	missingID, err := h.ids.NewEntityID(domain.KindJob)
	if err != nil {
		t.Fatal(err)
	}

	req := BulkJobRequest{
		// Include duplicate jActive.ID to verify deduplication.
		JobIDs: []string{jFailed.ID, jActive.ID, missingID, jActive.ID, jCancelled.ID},
	}

	dry, err := h.svc.BulkCancelJobs(ctx, MutateOptions{IdempotencyKey: "bulk-dry-1", DryRun: true}, req)
	if err != nil {
		t.Fatalf("dry BulkCancelJobs: %v", err)
	}
	if !dry.DryRun || dry.Requested != 4 || dry.Matched != 3 || dry.Succeeded != 1 || dry.AlreadyInactive != 1 || dry.Failed != 2 {
		t.Fatalf("dry report = %+v; want req=4 matched=3 succ=1 already=1 failed=2", dry)
	}
	// Dry run must not mutate stored job or tenant counters.
	stored, rev, err := h.svc.GetJob(ctx, jActive.ID)
	if err != nil || rev != jActive.Revision || stored.State != domain.JobRunning {
		t.Fatalf("dry run mutated active job: rev=%d state=%s err=%v", rev, stored.State, err)
	}
	if _, running, err := h.svc.countTenantJobs(ctx, "t-ids"); err != nil || running != 1 {
		t.Fatalf("dry run changed tenant counters: running=%d err=%v", running, err)
	}

	live, err := h.svc.BulkCancelJobs(ctx, MutateOptions{IdempotencyKey: "bulk-live-1"}, req)
	if err != nil {
		t.Fatalf("live BulkCancelJobs: %v", err)
	}
	if live.Requested != 4 || live.Matched != 3 || live.Succeeded != 1 || live.AlreadyInactive != 1 || live.Failed != 2 {
		t.Fatalf("live report = %+v; want req=4 matched=3 succ=1 already=1 failed=2", live)
	}
	stored, rev, err = h.svc.GetJob(ctx, jActive.ID)
	if err != nil || rev != jActive.Revision+1 || stored.State != domain.JobCancelled {
		t.Fatalf("active job not cancelled: rev=%d state=%s err=%v", rev, stored.State, err)
	}
	if queued, running, err := h.svc.countTenantJobs(ctx, "t-ids"); err != nil || queued != 0 || running != 0 {
		t.Fatalf("tenant counters after cancel queued=%d running=%d err=%v", queued, running, err)
	}
}

func TestBulkCancelJobsBatchCapTruncationAndEmptyMatch(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchShadow, domain.DedupeNone)
	poolID, sourceID, profileID := newJobFixtureDeps(t, h)

	// Empty match first.
	emptyReport, err := h.svc.BulkCancelJobs(ctx, MutateOptions{IdempotencyKey: "bulk-empty"}, BulkJobRequest{
		Filter: &JobListFilter{PoolID: strPtr(poolID)},
	})
	if err != nil {
		t.Fatalf("empty BulkCancelJobs: %v", err)
	}
	if emptyReport.Requested != 0 || emptyReport.Matched != 0 || emptyReport.Truncated || emptyReport.Results == nil || len(emptyReport.Results) != 0 {
		t.Fatalf("empty report = %+v", emptyReport)
	}

	for i := 0; i < 3; i++ {
		seedFilterTestJob(t, h, "t-cap", poolID, sourceID, profileID, 0, domain.JobQueued, "cap-"+string(rune('a'+i)))
	}

	page1, err := h.svc.BulkCancelJobs(ctx, MutateOptions{IdempotencyKey: "bulk-cap-1"}, BulkJobRequest{
		Filter: &JobListFilter{PoolID: strPtr(poolID), State: statePtr(domain.JobQueued)},
		Limit:  2,
	})
	if err != nil {
		t.Fatalf("page1 BulkCancelJobs: %v", err)
	}
	if !page1.Truncated || page1.NextCursor == "" || page1.Succeeded != 2 || page1.Requested != 2 {
		t.Fatalf("page1 = %+v; want truncated=true next_cursor!=empty succ=2", page1)
	}

	page2, err := h.svc.BulkCancelJobs(ctx, MutateOptions{IdempotencyKey: "bulk-cap-2"}, BulkJobRequest{
		Filter: &JobListFilter{PoolID: strPtr(poolID), State: statePtr(domain.JobQueued)},
		Cursor: page1.NextCursor,
		Limit:  2,
	})
	if err != nil {
		t.Fatalf("page2 BulkCancelJobs: %v", err)
	}
	if page2.Truncated || page2.NextCursor != "" || page2.Succeeded != 1 || page2.Requested != 1 {
		t.Fatalf("page2 = %+v; want truncated=false next_cursor=empty succ=1", page2)
	}
}

func TestBulkRetryJobsAdmissionDryRunPartialFailureAndReplay(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchShadow, domain.DedupeNone)
	poolID, sourceID, profileID := newJobFixtureDeps(t, h)

	jFail1 := seedFilterTestJob(t, h, "t-limited", poolID, sourceID, profileID, 42, domain.JobFailed, "rf-1")
	jFail2 := seedFilterTestJob(t, h, "t-limited", poolID, sourceID, profileID, 42, domain.JobCancelled, "rf-2")
	jActive := seedFilterTestJob(t, h, "t-other", poolID, sourceID, profileID, 42, domain.JobRunning, "ra-1")

	// Set a tenant quota of 1 queued job for t-limited so one retry succeeds and one fails with quota exceeded.
	if _, _, err := h.svc.CreateTenantQuota(ctx, MutateOptions{IdempotencyKey: "quota-t-limited"}, domain.TenantQuota{
		TenantID:          "t-limited",
		MaxConcurrentJobs: 1,
		MaxQueuedJobs:     1,
	}); err != nil {
		t.Fatalf("CreateTenantQuota: %v", err)
	}

	// Dry run with mismatched expected_dispatch_mode fails terminal jobs without writing.
	liveMode := domain.DispatchLive
	mismatch, err := h.svc.BulkRetryJobs(ctx, MutateOptions{
		IdempotencyKey:       "bulk-retry-mismatch",
		DryRun:               true,
		ExpectedDispatchMode: &liveMode,
	}, BulkJobRequest{
		Filter: &JobListFilter{RepositoryID: int64Ptr(42)},
	})
	if err != nil {
		t.Fatalf("mismatch BulkRetryJobs: %v", err)
	}
	if !mismatch.DryRun || mismatch.Requested != 3 || mismatch.Skipped != 1 || mismatch.Failed != 2 || mismatch.Succeeded != 0 {
		t.Fatalf("mismatch report = %+v; want skipped=1 failed=2 succ=0", mismatch)
	}

	// Dry run with matching dispatch mode validates candidates without persisting or changing counters.
	shadowMode := domain.DispatchShadow
	dry, err := h.svc.BulkRetryJobs(ctx, MutateOptions{
		IdempotencyKey:       "bulk-retry-dry",
		DryRun:               true,
		ExpectedDispatchMode: &shadowMode,
	}, BulkJobRequest{
		Filter: &JobListFilter{RepositoryID: int64Ptr(42)},
	})
	if err != nil {
		t.Fatalf("dry BulkRetryJobs: %v", err)
	}
	if !dry.DryRun || dry.Succeeded != 2 || dry.Skipped != 1 || dry.Failed != 0 {
		t.Fatalf("dry retry report = %+v; want succ=2 skipped=1 failed=0", dry)
	}
	for _, r := range dry.Results {
		if r.RetryJobID != "" {
			t.Fatalf("dry run should not emit retry_job_id: %+v", r)
		}
	}
	if queued, _, err := h.svc.countTenantJobs(ctx, "t-limited"); err != nil || queued != 0 {
		t.Fatalf("dry run mutated tenant queued count: %d err=%v", queued, err)
	}

	// Live retry: first terminal job for t-limited succeeds, second fails quota (429), active job is skipped.
	live, err := h.svc.BulkRetryJobs(ctx, MutateOptions{
		IdempotencyKey:       "bulk-retry-live",
		ExpectedDispatchMode: &shadowMode,
	}, BulkJobRequest{
		Filter: &JobListFilter{RepositoryID: int64Ptr(42)},
		Reason: "redeploy fixed runner image",
	})
	if err != nil {
		t.Fatalf("live BulkRetryJobs: %v", err)
	}
	if live.Requested != 3 || live.Matched != 3 || live.Succeeded != 1 || live.Skipped != 1 || live.Failed != 1 {
		t.Fatalf("live retry report = %+v; want req=3 matched=3 succ=1 skipped=1 failed=1", live)
	}
	var createdRetryID string
	for _, r := range live.Results {
		switch r.JobID {
		case jActive.ID:
			if r.Status != BulkJobStatusSkipped || r.StatusCode != 409 {
				t.Fatalf("active job result = %+v; want skipped 409", r)
			}
		case jFail1.ID, jFail2.ID:
			if r.Status == BulkJobStatusSucceeded {
				createdRetryID = r.RetryJobID
				if createdRetryID == "" {
					t.Fatalf("succeeded retry missing retry_job_id: %+v", r)
				}
			} else if r.Status != BulkJobStatusFailed || r.ErrorCode != string(ErrCodeQuotaExceeded) || r.StatusCode != 429 {
				t.Fatalf("quota-blocked job result = %+v; want failed ERR_QUOTA_EXCEEDED 429", r)
			}
		}
	}
	if createdRetryID == "" {
		t.Fatal("expected one created retry job ID")
	}
	created, _, err := h.svc.GetJob(ctx, createdRetryID)
	if err != nil || created.State != domain.JobQueued || created.RetryOfJobID == nil {
		t.Fatalf("created retry job = %+v err=%v", created, err)
	}

	// Idempotent replay returns exact same report and retry_job_id without duplicating jobs.
	replayed, err := h.svc.BulkRetryJobs(ctx, MutateOptions{
		IdempotencyKey:       "bulk-retry-live",
		ExpectedDispatchMode: &shadowMode,
	}, BulkJobRequest{
		Filter: &JobListFilter{RepositoryID: int64Ptr(42)},
		Reason: "redeploy fixed runner image",
	})
	if err != nil {
		t.Fatalf("replay BulkRetryJobs: %v", err)
	}
	if replayed.Succeeded != 1 || replayed.Skipped != 1 || replayed.Failed != 1 {
		t.Fatalf("replayed retry report = %+v", replayed)
	}
	for _, r := range replayed.Results {
		if r.Status == BulkJobStatusSucceeded && r.RetryJobID != createdRetryID {
			t.Fatalf("replayed retry_job_id = %q; want %q", r.RetryJobID, createdRetryID)
		}
	}
}

func TestBulkJobValidationRejectsInvalidSelectorsAndBounds(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	validID, err := h.ids.NewEntityID(domain.KindJob)
	if err != nil {
		t.Fatal(err)
	}
	validID2, err := h.ids.NewEntityID(domain.KindJob)
	if err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name string
		req  BulkJobRequest
	}{
		{"neither selector", BulkJobRequest{}},
		{"both selectors", BulkJobRequest{JobIDs: []string{validID}, Filter: &JobListFilter{PoolID: strPtr("p1")}}},
		{"empty job_ids", BulkJobRequest{JobIDs: []string{}}},
		{"empty filter", BulkJobRequest{Filter: &JobListFilter{}}},
		{"invalid job id", BulkJobRequest{JobIDs: []string{"not-a-job"}}},
		{"cursor with job_ids", BulkJobRequest{JobIDs: []string{validID}, Cursor: validID}},
		{"negative limit", BulkJobRequest{JobIDs: []string{validID}, Limit: -1}},
		{"limit exceeds max", BulkJobRequest{JobIDs: []string{validID}, Limit: h.svc.cfg.MaxPageLimit + 1}},
		{"job_ids exceed limit", BulkJobRequest{JobIDs: []string{validID, validID2}, Limit: 1}},
		{"reason too long", BulkJobRequest{JobIDs: []string{validID}, Reason: strings.Repeat("x", 513)}},
		{"invalid filter state", BulkJobRequest{Filter: &JobListFilter{State: statePtr(domain.JobState("bogus"))}}},
		{"empty filter pool", BulkJobRequest{Filter: &JobListFilter{PoolID: strPtr("   ")}}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := h.svc.BulkCancelJobs(ctx, MutateOptions{IdempotencyKey: "val-cancel-" + tc.name}, tc.req); err == nil {
				t.Errorf("BulkCancelJobs(%s) succeeded; want 400", tc.name)
			} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 400 {
				t.Errorf("BulkCancelJobs(%s) err = %v; want 400", tc.name, err)
			}
			if _, err := h.svc.BulkRetryJobs(ctx, MutateOptions{IdempotencyKey: "val-retry-" + tc.name}, tc.req); err == nil {
				t.Errorf("BulkRetryJobs(%s) succeeded; want 400", tc.name)
			} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 400 {
				t.Errorf("BulkRetryJobs(%s) err = %v; want 400", tc.name, err)
			}
		})
	}
}
