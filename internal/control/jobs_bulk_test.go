package control

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func TestBulkJobValidationRejectsInvalidSelectors(t *testing.T) {
	h := newTestControlHarness(t, func(cfg *Config, _ *Dependencies) {
		cfg.DefaultPageLimit = 2
		cfg.MaxPageLimit = 2
	})
	ctx := context.Background()
	id1, err := h.ids.NewEntityID(domain.KindJob)
	if err != nil {
		t.Fatal(err)
	}
	id2, err := h.ids.NewEntityID(domain.KindJob)
	if err != nil {
		t.Fatal(err)
	}
	id3, err := h.ids.NewEntityID(domain.KindJob)
	if err != nil {
		t.Fatal(err)
	}
	stateQueued := domain.JobQueued
	badMode := domain.DispatchMode("bogus")

	cases := []struct {
		name  string
		retry bool
		opts  MutateOptions
		req   BulkJobRequest
		want  string
	}{
		{
			name: "neither selector",
			opts: MutateOptions{IdempotencyKey: "k-neither"},
			req:  BulkJobRequest{},
			want: "exactly one of job_ids or filter",
		},
		{
			name: "both selectors",
			opts: MutateOptions{IdempotencyKey: "k-both"},
			req: BulkJobRequest{
				JobIDs: []string{id1},
				Filter: &JobListFilter{State: &stateQueued},
			},
			want: "exactly one of job_ids or filter",
		},
		{
			name: "empty job_ids",
			opts: MutateOptions{IdempotencyKey: "k-empty-ids"},
			req:  BulkJobRequest{JobIDs: []string{}},
			want: "job_ids must not be empty",
		},
		{
			name: "empty filter",
			opts: MutateOptions{IdempotencyKey: "k-empty-filter"},
			req:  BulkJobRequest{Filter: &JobListFilter{}},
			want: "filter must specify at least one predicate",
		},
		{
			name: "cursor with job_ids",
			opts: MutateOptions{IdempotencyKey: "k-cursor-ids"},
			req:  BulkJobRequest{JobIDs: []string{id1}, Cursor: id1},
			want: "cursor is only supported with filter",
		},
		{
			name: "invalid job_id",
			opts: MutateOptions{IdempotencyKey: "k-bad-id"},
			req:  BulkJobRequest{JobIDs: []string{"not-a-job"}},
			want: "job",
		},
		{
			name: "job_ids exceeds max batch",
			opts: MutateOptions{IdempotencyKey: "k-over-ids"},
			req:  BulkJobRequest{JobIDs: []string{id1, id2, id3}},
			want: "exceeds batch limit",
		},
		{
			name: "limit exceeds max batch",
			opts: MutateOptions{IdempotencyKey: "k-over-limit"},
			req:  BulkJobRequest{Filter: &JobListFilter{State: &stateQueued}, Limit: 3},
			want: "limit must be between 1 and 2",
		},
		{
			name: "reason too long",
			opts: MutateOptions{IdempotencyKey: "k-long-reason"},
			req:  BulkJobRequest{JobIDs: []string{id1}, Reason: strings.Repeat("a", maxBulkJobReasonLen+1)},
			want: "reason must be at most",
		},
		{
			name: "multibyte reason too long",
			opts: MutateOptions{IdempotencyKey: "k-utf8-max"},
			req:  BulkJobRequest{JobIDs: []string{id1}, Reason: strings.Repeat("é", maxBulkJobReasonLen+1)},
			want: "reason must be at most",
		},
		{
			name:  "invalid expected_dispatch_mode on retry",
			retry: true,
			opts:  MutateOptions{IdempotencyKey: "k-bad-mode", ExpectedDispatchMode: &badMode},
			req:   BulkJobRequest{JobIDs: []string{id1}},
			want:  "invalid expected_dispatch_mode",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var runErr error
			if tc.retry {
				_, runErr = h.svc.BulkRetryJobs(ctx, tc.opts, tc.req)
			} else {
				_, runErr = h.svc.BulkCancelJobs(ctx, tc.opts, tc.req)
			}
			ce, ok := AsControlError(runErr)
			if !ok || ce.StatusHint != 400 || !strings.Contains(ce.Detail, tc.want) {
				t.Fatalf("err = %v; want 400 containing %q", runErr, tc.want)
			}
		})
	}

	// Positive boundary: exact rune limit using 2-byte UTF-8 characters (1024 bytes > 512)
	// must be accepted, proving rune-based rather than byte-based length enforcement.
	maxUTF8Reason := strings.Repeat("é", maxBulkJobReasonLen)
	report, err := h.svc.BulkCancelJobs(ctx, MutateOptions{IdempotencyKey: "k-utf8-exact", DryRun: true}, BulkJobRequest{
		JobIDs: []string{id1},
		Reason: maxUTF8Reason,
	})
	if err != nil {
		t.Fatalf("exact rune-limit multibyte reason rejected: %v", err)
	}
	if report.Reason != maxUTF8Reason {
		t.Fatalf("report.Reason len=%d runes; want %d", len([]rune(report.Reason)), maxBulkJobReasonLen)
	}
}

func TestBulkCancelJobsByIDsPartialFailuresAndIdempotentReplay(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolID, sourceID, profileID := newJobFixtureDeps(t, h)

	activeJob := persistJobFixtureForTenant(t, h, poolID, sourceID, profileID, "bk-active", "t-bulk-cancel", domain.JobRunning)
	alreadyCancelled := persistTerminalJobFixture(t, h, poolID, sourceID, profileID, "bk-cancelled", "t-bulk-cancel", domain.JobCancelled)
	succeededJob := persistTerminalJobFixture(t, h, poolID, sourceID, profileID, "bk-succeeded", "t-bulk-cancel", domain.JobSucceeded)
	missingID, err := h.ids.NewEntityID(domain.KindJob)
	if err != nil {
		t.Fatal(err)
	}

	req := BulkJobRequest{
		JobIDs: []string{succeededJob.ID, activeJob.ID, alreadyCancelled.ID, missingID, activeJob.ID},
		Reason: "degraded pool incident",
	}
	report, err := h.svc.BulkCancelJobs(ctx, MutateOptions{IdempotencyKey: "bulk-cancel-1"}, req)
	if err != nil {
		t.Fatalf("BulkCancelJobs: %v", err)
	}
	if report.Action != BulkJobActionCancel || report.DryRun || report.Reason != "degraded pool incident" {
		t.Fatalf("unexpected report header: %+v", report)
	}
	if report.Requested != 4 || report.Matched != 3 || report.Succeeded != 1 || report.AlreadyInactive != 1 || report.Failed != 2 || report.Truncated {
		t.Fatalf("unexpected report counts: %+v", report)
	}

	byID := map[string]BulkJobResult{}
	for i, item := range report.Results {
		if i > 0 && report.Results[i-1].JobID >= item.JobID {
			t.Fatalf("results not strictly sorted by job_id: %+v", report.Results)
		}
		byID[item.JobID] = item
	}
	if byID[activeJob.ID].Status != BulkJobResultSucceeded || byID[activeJob.ID].State != domain.JobCancelled {
		t.Fatalf("active job result = %+v", byID[activeJob.ID])
	}
	if byID[alreadyCancelled.ID].Status != BulkJobResultAlreadyInactive || byID[alreadyCancelled.ID].State != domain.JobCancelled {
		t.Fatalf("already cancelled result = %+v", byID[alreadyCancelled.ID])
	}
	if byID[succeededJob.ID].Status != BulkJobResultFailed || byID[succeededJob.ID].ErrorCode != ErrCodeStateConflict {
		t.Fatalf("succeeded job result = %+v", byID[succeededJob.ID])
	}
	if byID[missingID].Status != BulkJobResultFailed || byID[missingID].ErrorCode != ErrCodeNotFound {
		t.Fatalf("missing job result = %+v", byID[missingID])
	}

	// Verify active job is now cancelled and tenant counters released.
	stored, rev, err := h.svc.GetJob(ctx, activeJob.ID)
	if err != nil || rev != 2 || stored.State != domain.JobCancelled {
		t.Fatalf("stored active job = %+v rev=%d err=%v", stored, rev, err)
	}
	if queued, active, err := h.svc.countTenantJobs(ctx, "t-bulk-cancel"); err != nil || queued != 0 || active != 0 {
		t.Fatalf("tenant counters after cancel = (%d, %d, %v); want (0, 0, nil)", queued, active, err)
	}

	// Replay with identical Idempotency-Key returns the exact original report.
	replayed, err := h.svc.BulkCancelJobs(ctx, MutateOptions{IdempotencyKey: "bulk-cancel-1"}, req)
	if err != nil {
		t.Fatalf("replay BulkCancelJobs: %v", err)
	}
	if replayed.Succeeded != 1 || replayed.AlreadyInactive != 1 || replayed.Failed != 2 || len(replayed.Results) != 4 {
		t.Fatalf("replayed report mismatch: %+v", replayed)
	}

	// Reusing the same Idempotency-Key with a different payload fails with 409 mismatch.
	_, err = h.svc.BulkCancelJobs(ctx, MutateOptions{IdempotencyKey: "bulk-cancel-1"}, BulkJobRequest{JobIDs: []string{activeJob.ID}})
	if ce, ok := AsControlError(err); !ok || ce.Code != ErrCodeIdempotencyMismatch {
		t.Fatalf("mismatched key err = %v; want ERR_IDEMPOTENCY_MISMATCH", err)
	}
}

func TestBulkCancelJobsByFilterDryRunTruncationAndEmptyMatch(t *testing.T) {
	h := newTestControlHarness(t, func(cfg *Config, _ *Dependencies) {
		cfg.DefaultPageLimit = 2
		cfg.MaxPageLimit = 2
	})
	ctx := context.Background()
	poolID, sourceID, profileID := newJobFixtureDeps(t, h)

	j1 := persistJobFixtureForTenant(t, h, poolID, sourceID, profileID, "f-1", "t-filter", domain.JobRunning)
	j2 := persistJobFixtureForTenant(t, h, poolID, sourceID, profileID, "f-2", "t-filter", domain.JobRunning)
	j3 := persistJobFixtureForTenant(t, h, poolID, sourceID, profileID, "f-3", "t-filter", domain.JobRunning)
	_ = j1
	_ = j2
	_ = j3

	// Empty filter match returns zero counts and empty slice.
	missingPool := "pool_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	emptyReport, err := h.svc.BulkCancelJobs(ctx, MutateOptions{IdempotencyKey: "empty-match"}, BulkJobRequest{
		Filter: &JobListFilter{PoolID: &missingPool},
	})
	if err != nil {
		t.Fatalf("empty BulkCancelJobs: %v", err)
	}
	if emptyReport.Requested != 0 || emptyReport.Matched != 0 || emptyReport.Truncated || emptyReport.Results == nil || len(emptyReport.Results) != 0 {
		t.Fatalf("unexpected empty report: %+v", emptyReport)
	}

	// Dry-run with batch cap 2 previews 2 jobs with truncated=true and mutates nothing.
	runningState := domain.JobRunning
	dryReport, err := h.svc.BulkCancelJobs(ctx, MutateOptions{IdempotencyKey: "dry-filter", DryRun: true}, BulkJobRequest{
		Filter: &JobListFilter{PoolID: &poolID, State: &runningState},
		Limit:  2,
	})
	if err != nil {
		t.Fatalf("dry-run BulkCancelJobs: %v", err)
	}
	if !dryReport.DryRun || dryReport.Matched != 2 || dryReport.Succeeded != 2 || !dryReport.Truncated || dryReport.NextCursor == "" {
		t.Fatalf("unexpected dry-run report: %+v", dryReport)
	}
	if _, active, err := h.svc.countTenantJobs(ctx, "t-filter"); err != nil || active != 3 {
		t.Fatalf("dry-run mutated tenant active count: got %d err=%v; want 3", active, err)
	}

	// Real page 1 cancels 2 jobs and returns next_cursor.
	page1, err := h.svc.BulkCancelJobs(ctx, MutateOptions{IdempotencyKey: "real-filter-p1"}, BulkJobRequest{
		Filter: &JobListFilter{PoolID: &poolID, State: &runningState},
		Limit:  2,
	})
	if err != nil {
		t.Fatalf("page1 BulkCancelJobs: %v", err)
	}
	if page1.Succeeded != 2 || !page1.Truncated || page1.NextCursor == "" {
		t.Fatalf("unexpected page1 report: %+v", page1)
	}

	// Page 2 resumes from next_cursor and cancels the remaining job.
	page2, err := h.svc.BulkCancelJobs(ctx, MutateOptions{IdempotencyKey: "real-filter-p2"}, BulkJobRequest{
		Filter: &JobListFilter{PoolID: &poolID, State: &runningState},
		Cursor: page1.NextCursor,
		Limit:  2,
	})
	if err != nil {
		t.Fatalf("page2 BulkCancelJobs: %v", err)
	}
	if page2.Succeeded != 1 || page2.Truncated || page2.NextCursor != "" {
		t.Fatalf("unexpected page2 report: %+v", page2)
	}
	if _, active, err := h.svc.countTenantJobs(ctx, "t-filter"); err != nil || active != 0 {
		t.Fatalf("tenant active count after both pages = %d err=%v; want 0", active, err)
	}
}

func TestBulkRetryJobsAdmissionQuotaExpectedModeDryRunAndReplay(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	poolID, sourceID, profileID := newJobFixtureDeps(t, h)

	// Set a tenant quota allowing at most 1 queued job for t-limited.
	if _, _, err := h.svc.CreateTenantQuota(ctx, MutateOptions{IdempotencyKey: "tq-bulk-retry"}, domain.TenantQuota{
		TenantID:            "t-limited",
		MaxConcurrentJobs:   5,
		MaxQueuedJobs:       1,
		MaxBurstSpendUSD24h: 100,
		MaxAPIRPS:           100,
		MaxActiveWSStreams:  4,
	}); err != nil {
		t.Fatalf("CreateTenantQuota: %v", err)
	}

	failedA := persistTerminalJobFixture(t, h, poolID, sourceID, profileID, "rt-a", "t-limited", domain.JobFailed)
	failedB := persistTerminalJobFixture(t, h, poolID, sourceID, profileID, "rt-b", "t-limited", domain.JobFailed)
	activeJob := persistJobFixtureForTenant(t, h, poolID, sourceID, profileID, "rt-active", "t-other", domain.JobRunning)

	// Dry-run evaluates eligibility without persisting new jobs or spending quota.
	liveMode := domain.DispatchLive
	dryReport, err := h.svc.BulkRetryJobs(ctx, MutateOptions{
		IdempotencyKey:       "bulk-retry-dry",
		DryRun:               true,
		ExpectedDispatchMode: &liveMode,
	}, BulkJobRequest{
		JobIDs: []string{failedA.ID, activeJob.ID},
	})
	if err != nil {
		t.Fatalf("dry-run BulkRetryJobs: %v", err)
	}
	if !dryReport.DryRun || dryReport.Succeeded != 1 || dryReport.Failed != 1 {
		t.Fatalf("unexpected dry-run retry report: %+v", dryReport)
	}
	for _, r := range dryReport.Results {
		if r.JobID == failedA.ID && r.NewJobID != "" {
			t.Fatalf("dry-run should not emit persisted new_job_id: %+v", r)
		}
	}
	if queued, _, err := h.svc.countTenantJobs(ctx, "t-limited"); err != nil || queued != 0 {
		t.Fatalf("dry-run mutated t-limited queued count: %d err=%v", queued, err)
	}

	// Mismatched expected_dispatch_mode reports per-job conflict without aborting response.
	shadowMode := domain.DispatchShadow
	mismatchReport, err := h.svc.BulkRetryJobs(ctx, MutateOptions{
		IdempotencyKey:       "bulk-retry-mismatch",
		ExpectedDispatchMode: &shadowMode,
	}, BulkJobRequest{
		JobIDs: []string{failedA.ID},
	})
	if err != nil {
		t.Fatalf("mismatch BulkRetryJobs: %v", err)
	}
	if mismatchReport.Failed != 1 || mismatchReport.Results[0].ErrorCode != ErrCodeStateConflict {
		t.Fatalf("unexpected mismatch report: %+v", mismatchReport)
	}

	// Real bulk retry: first failed job succeeds, second hits tenant quota (429 ERR_QUOTA_EXCEEDED),
	// active job fails with ERR_STATE_CONFLICT.
	req := BulkJobRequest{
		JobIDs: []string{failedA.ID, failedB.ID, activeJob.ID},
		Reason: "post-fix replay",
	}
	report, err := h.svc.BulkRetryJobs(ctx, MutateOptions{
		IdempotencyKey:       "bulk-retry-real",
		ExpectedDispatchMode: &liveMode,
	}, req)
	if err != nil {
		t.Fatalf("BulkRetryJobs: %v", err)
	}
	if report.Succeeded != 1 || report.Failed != 2 {
		t.Fatalf("unexpected retry report counts: %+v", report)
	}
	var createdJobID string
	var sawQuotaErr, sawStateErr bool
	for _, r := range report.Results {
		switch {
		case r.Status == BulkJobResultSucceeded:
			createdJobID = r.NewJobID
		case r.ErrorCode == ErrCodeQuotaExceeded:
			sawQuotaErr = true
		case r.ErrorCode == ErrCodeStateConflict:
			sawStateErr = true
		}
	}
	if createdJobID == "" || !sawQuotaErr || !sawStateErr {
		t.Fatalf("unexpected retry results: %+v", report.Results)
	}
	created, _, err := h.svc.GetJob(ctx, createdJobID)
	if err != nil || created.State != domain.JobQueued || created.RetryOfJobID == nil {
		t.Fatalf("created retry job = %+v err=%v", created, err)
	}

	// Idempotent replay returns identical new_job_id and does not create a second retry job.
	replayed, err := h.svc.BulkRetryJobs(ctx, MutateOptions{
		IdempotencyKey:       "bulk-retry-real",
		ExpectedDispatchMode: &liveMode,
	}, req)
	if err != nil {
		t.Fatalf("replay BulkRetryJobs: %v", err)
	}
	if replayed.Succeeded != 1 || replayed.Failed != 2 {
		t.Fatalf("replayed report mismatch: %+v", replayed)
	}
	for _, r := range replayed.Results {
		if r.Status == BulkJobResultSucceeded && r.NewJobID != createdJobID {
			t.Fatalf("replayed new_job_id = %q; want %q", r.NewJobID, createdJobID)
		}
	}
	if queued, _, err := h.svc.countTenantJobs(ctx, "t-limited"); err != nil || queued != 1 {
		t.Fatalf("tenant queued count after replay = %d err=%v; want 1", queued, err)
	}
	limitedTenant := "t-limited"
	listed, err := h.svc.ListJobs(ctx, JobListFilter{TenantID: &limitedTenant}, "", 10)
	if err != nil {
		t.Fatalf("ListJobs(t-limited): %v", err)
	}
	if len(listed.Items) != 1 || listed.Items[0].ID != createdJobID {
		t.Fatalf("t-limited indexed jobs after replay = %+v; want only [%s]", listed.Items, createdJobID)
	}
}

func TestBulkCancelJobsDryRunAndRealWithSameIdempotencyKeyAndUTF8Reason(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolID, sourceID, profileID := newJobFixtureDeps(t, h)

	activeJob := persistJobFixtureForTenant(t, h, poolID, sourceID, profileID, "dry-real-1", "t-dry-real", domain.JobRunning)
	utf8Reason := strings.Repeat("é", maxBulkJobReasonLen)
	req := BulkJobRequest{
		JobIDs: []string{activeJob.ID},
		Reason: utf8Reason,
	}

	dryReport, err := h.svc.BulkCancelJobs(ctx, MutateOptions{IdempotencyKey: "same-key-dry-real", DryRun: true}, req)
	if err != nil {
		t.Fatalf("dry-run BulkCancelJobs: %v", err)
	}
	if !dryReport.DryRun || dryReport.Succeeded != 1 || dryReport.Reason != utf8Reason {
		t.Fatalf("unexpected dry-run report: %+v", dryReport)
	}
	storedAfterDry, _, err := h.svc.GetJob(ctx, activeJob.ID)
	if err != nil || storedAfterDry.State != domain.JobRunning {
		t.Fatalf("job after dry-run = %+v err=%v; want running", storedAfterDry, err)
	}

	// Sending a real run with the same Idempotency-Key must not replay the dry-run report.
	realReport, err := h.svc.BulkCancelJobs(ctx, MutateOptions{IdempotencyKey: "same-key-dry-real", DryRun: false}, req)
	if err != nil {
		t.Fatalf("real BulkCancelJobs: %v", err)
	}
	if realReport.DryRun || realReport.Succeeded != 1 {
		t.Fatalf("unexpected real report: %+v", realReport)
	}
	storedAfterReal, _, err := h.svc.GetJob(ctx, activeJob.ID)
	if err != nil || storedAfterReal.State != domain.JobCancelled {
		t.Fatalf("job after real run = %+v err=%v; want cancelled", storedAfterReal, err)
	}
}

type failOnNthBeginIdempotency struct {
	IdempotencyStore
	failAt int
	calls  int
	err    error
}

func (f *failOnNthBeginIdempotency) Begin(ctx context.Context, tenant, key, reqHash, candidateID, poolID string, ttl time.Duration) (redisstore.IdempotencyRecord, error) {
	f.calls++
	if f.calls == f.failAt {
		return redisstore.IdempotencyRecord{}, f.err
	}
	return f.IdempotencyStore.Begin(ctx, tenant, key, reqHash, candidateID, poolID, ttl)
}

func TestBulkCancelJobsPreservesPartialReportOnNonControlError(t *testing.T) {
	errInjected := errors.New("transient valkey connection lost")
	var fault *failOnNthBeginIdempotency
	h := newTestControlHarness(t, func(_ *Config, deps *Dependencies) {
		fault = &failOnNthBeginIdempotency{
			IdempotencyStore: deps.Idempotency,
			err:              errInjected,
		}
		deps.Idempotency = fault
	})
	ctx := context.Background()
	poolID, sourceID, profileID := newJobFixtureDeps(t, h)
	j1 := persistJobFixtureForTenant(t, h, poolID, sourceID, profileID, "part-1", "t-partial", domain.JobRunning)
	j2 := persistJobFixtureForTenant(t, h, poolID, sourceID, profileID, "part-2", "t-partial", domain.JobRunning)

	j3 := persistJobFixtureForTenant(t, h, poolID, sourceID, profileID, "part-3", "t-partial", domain.JobRunning)

	// Arm fault after fixture setup: 1 = outer bulk op, 2 = first job cancel succeeds, 3 = second job fails.
	fault.calls = 0
	fault.failAt = 3

	ids := []string{j1.ID, j2.ID, j3.ID}
	slices.Sort(ids)
	firstID, secondID := ids[0], ids[1]

	report, err := h.svc.BulkCancelJobs(ctx, MutateOptions{IdempotencyKey: "bulk-partial-err"}, BulkJobRequest{
		JobIDs: ids,
	})
	if !errors.Is(err, errInjected) {
		t.Fatalf("err = %v; want %v", err, errInjected)
	}
	if report.Action != BulkJobActionCancel || report.Requested != 3 || report.Matched != 2 || report.Succeeded != 1 || report.Failed != 1 || len(report.Results) != 2 {
		t.Fatalf("partial report = %+v; want one success and one failed attempt", report)
	}
	if report.Results[0].JobID != firstID || report.Results[0].Status != BulkJobResultSucceeded {
		t.Fatalf("partial report result[0] = %+v; want %s succeeded", report.Results[0], firstID)
	}
	failed := report.Results[1]
	if failed.JobID != secondID || failed.Status != BulkJobResultFailed || failed.ErrorCode != ErrCodeInternal || failed.State != "" || failed.ErrorDetail == "" || strings.Contains(failed.ErrorDetail, errInjected.Error()) {
		t.Fatalf("failed attempt = %+v; want second ID and sanitized internal error", failed)
	}
	storedFirst, _, err := h.svc.GetJob(ctx, firstID)
	if err != nil || storedFirst.State != domain.JobCancelled {
		t.Fatalf("first job = %+v err=%v; want cancelled", storedFirst, err)
	}
	storedSecond, _, err := h.svc.GetJob(ctx, secondID)
	if err != nil || storedSecond.State != domain.JobRunning {
		t.Fatalf("second job = %+v err=%v; want running", storedSecond, err)
	}
	untouched, _, err := h.svc.GetJob(ctx, ids[2])
	if err != nil || untouched.State != domain.JobRunning {
		t.Fatalf("unattempted job = %+v err=%v; want running", untouched, err)
	}
}
