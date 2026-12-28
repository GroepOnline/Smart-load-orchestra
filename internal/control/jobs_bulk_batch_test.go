package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func seedBulkTestJob(t *testing.T, spy *bulkJobSpyStore, ids *domain.ULIDGenerator, now time.Time, poolID, srcID, prfID, tenantID, key string, state domain.JobState) domain.Job {
	t.Helper()
	jid, err := ids.NewEntityID(domain.KindJob)
	if err != nil {
		t.Fatal(err)
	}
	job := domain.Job{
		Envelope:       domain.Envelope{ID: jid, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		TenantID:       tenantID,
		PoolID:         poolID,
		SourceID:       srcID,
		ProfileID:      prfID,
		Priority:       1,
		TrustTier:      "trusted",
		HandoffMode:    domain.HandoffJITEphemeral,
		EstimatedUnits: 1,
		IdempotencyKey: key,
		State:          state,
	}
	seedBatchEntity(t, spy.batchLoadSpyStore, domain.KindJob, job)
	return job
}

func TestBulkCancelJobsBatchesExplicitIDsAndHoistsPolicyLoad(t *testing.T) {
	svc, spy, clock, ids := newBulkJobBenchService(t)
	ctx := context.Background()
	now := clock.Now().UTC()
	poolID, srcID, prfID := seedBulkBenchDeps(t, svc, spy, clock, ids)

	active1 := seedBulkTestJob(t, spy, ids, now, poolID, srcID, prfID, "t-batch", "a1", domain.JobRunning)
	active2 := seedBulkTestJob(t, spy, ids, now, poolID, srcID, prfID, "t-batch", "a2", domain.JobQueued)
	active3 := seedBulkTestJob(t, spy, ids, now, poolID, srcID, prfID, "t-batch", "a3", domain.JobDispatching)
	cancelled := seedBulkTestJob(t, spy, ids, now, poolID, srcID, prfID, "t-batch", "c1", domain.JobCancelled)
	succeeded := seedBulkTestJob(t, spy, ids, now, poolID, srcID, prfID, "t-batch", "s1", domain.JobSucceeded)
	missingID, err := ids.NewEntityID(domain.KindJob)
	if err != nil {
		t.Fatal(err)
	}

	spy.resetBulkCounts()
	report, err := svc.BulkCancelJobs(ctx, MutateOptions{IdempotencyKey: "batch-cancel-1"}, BulkJobRequest{
		JobIDs: []string{active1.ID, active2.ID, active3.ID, cancelled.ID, succeeded.ID, missingID},
	})
	if err != nil {
		t.Fatalf("BulkCancelJobs: %v", err)
	}
	if report.Requested != 6 || report.Matched != 5 || report.Succeeded != 3 || report.AlreadyInactive != 1 || report.Failed != 2 {
		t.Fatalf("unexpected report: %+v", report)
	}

	jobLoads, attemptLoads, jobsBatch, policyScans := spy.snapshotCounts()
	if jobsBatch != 1 {
		t.Fatalf("LoadJobsBatch calls = %d; want 1", jobsBatch)
	}
	if jobLoads != 0 || attemptLoads != 0 {
		t.Fatalf("serial loads: job=%d attempt=%d; want 0, 0", jobLoads, attemptLoads)
	}
	if policyScans != 1 {
		t.Fatalf("policy scan calls = %d; want 1", policyScans)
	}

	// No cancellable targets: must still use 1 LoadJobsBatch and 0 policy scans.
	spy.resetBulkCounts()
	noOpReport, err := svc.BulkCancelJobs(ctx, MutateOptions{IdempotencyKey: "batch-cancel-noop"}, BulkJobRequest{
		JobIDs: []string{cancelled.ID, succeeded.ID, missingID},
	})
	if err != nil {
		t.Fatalf("BulkCancelJobs(no-cancellable): %v", err)
	}
	if noOpReport.Succeeded != 0 || noOpReport.AlreadyInactive != 1 || noOpReport.Failed != 2 {
		t.Fatalf("unexpected no-op report: %+v", noOpReport)
	}
	jobLoads, attemptLoads, jobsBatch, policyScans = spy.snapshotCounts()
	if jobsBatch != 1 || jobLoads != 0 || attemptLoads != 0 || policyScans != 0 {
		t.Fatalf("no-op counts: batch=%d job=%d attempt=%d policy=%d; want 1, 0, 0, 0", jobsBatch, jobLoads, attemptLoads, policyScans)
	}
}

func TestBulkRetryJobsBatchesExplicitIDsAndReusesPrefetchedJobs(t *testing.T) {
	svc, spy, clock, ids := newBulkJobBenchService(t)
	ctx := context.Background()
	now := clock.Now().UTC()
	poolID, srcID, prfID := seedBulkBenchDeps(t, svc, spy, clock, ids)

	failed1 := seedBulkTestJob(t, spy, ids, now, poolID, srcID, prfID, "t-retry", "f1", domain.JobFailed)
	failed2 := seedBulkTestJob(t, spy, ids, now, poolID, srcID, prfID, "t-retry", "f2", domain.JobCancelled)
	failed3 := seedBulkTestJob(t, spy, ids, now, poolID, srcID, prfID, "t-retry", "f3", domain.JobSucceeded)
	active := seedBulkTestJob(t, spy, ids, now, poolID, srcID, prfID, "t-retry", "r1", domain.JobRunning)
	missingID, err := ids.NewEntityID(domain.KindJob)
	if err != nil {
		t.Fatal(err)
	}
	sourceIDs := []string{failed1.ID, failed2.ID, failed3.ID, active.ID, missingID}

	// Dry-run retry executes resolution + validation without dispatch: 1 batch load, 0 serial job/attempt loads.
	spy.resetBulkCounts()
	dryReport, err := svc.BulkRetryJobs(ctx, MutateOptions{IdempotencyKey: "batch-retry-dry", DryRun: true}, BulkJobRequest{
		JobIDs: sourceIDs,
	})
	if err != nil {
		t.Fatalf("dry-run BulkRetryJobs: %v", err)
	}
	if dryReport.Requested != 5 || dryReport.Matched != 4 || dryReport.Succeeded != 3 || dryReport.Failed != 2 {
		t.Fatalf("unexpected dry-run retry report: %+v", dryReport)
	}
	jobLoads, attemptLoads, jobsBatch, _ := spy.snapshotCounts()
	if jobsBatch != 1 || jobLoads != 0 || attemptLoads != 0 {
		t.Fatalf("dry-run loads: batch=%d job=%d attempt=%d; want 1, 0, 0", jobsBatch, jobLoads, attemptLoads)
	}

	// Live retry: 1 LoadJobsBatch and 0 serial KindJob loads for any source target ID.
	spy.resetBulkCounts()
	report, err := svc.BulkRetryJobs(ctx, MutateOptions{IdempotencyKey: "batch-retry-1"}, BulkJobRequest{
		JobIDs: sourceIDs,
	})
	if err != nil {
		t.Fatalf("BulkRetryJobs: %v", err)
	}
	if report.Requested != 5 || report.Matched != 4 || report.Succeeded != 3 || report.Failed != 2 {
		t.Fatalf("unexpected retry report: %+v", report)
	}

	_, _, jobsBatch, _ = spy.snapshotCounts()
	if jobsBatch != 1 {
		t.Fatalf("LoadJobsBatch calls = %d; want 1", jobsBatch)
	}
	for _, srcJobID := range sourceIDs {
		if n := spy.jobLoadCount(srcJobID); n != 0 {
			t.Fatalf("source job %q had %d serial KindJob loads; want 0", srcJobID, n)
		}
	}

	for _, res := range report.Results {
		if res.Status != BulkJobResultSucceeded {
			continue
		}
		if res.NewJobID == "" {
			t.Fatalf("succeeded retry result missing new_job_id: %+v", res)
		}
		created, _, err := svc.GetJob(ctx, res.NewJobID)
		if err != nil || created.RetryOfJobID == nil || *created.RetryOfJobID != res.JobID {
			t.Fatalf("created job %q = %+v err=%v; want retry_of_job_id=%q", res.NewJobID, created, err, res.JobID)
		}
	}
}

func TestResolveBulkJobTargetsBatchErrorsAbortIdempotency(t *testing.T) {
	svc, spy, clock, ids := newBulkJobBenchService(t)
	ctx := context.Background()
	now := clock.Now().UTC()
	poolID, srcID, prfID := seedBulkBenchDeps(t, svc, spy, clock, ids)

	j1 := seedBulkTestJob(t, spy, ids, now, poolID, srcID, prfID, "t-err", "e1", domain.JobRunning)
	j2 := seedBulkTestJob(t, spy, ids, now, poolID, srcID, prfID, "t-err", "e2", domain.JobRunning)
	req := BulkJobRequest{JobIDs: []string{j1.ID, j2.ID}}

	// 1. Length mismatch from LoadJobsBatch fails cleanly and aborts outer idempotency.
	spy.jobsBatchHook = func(_ context.Context, _ []string) ([]redisstore.LoadedEntity, error) {
		return []redisstore.LoadedEntity{{Found: false}}, nil
	}
	_, err := svc.BulkCancelJobs(ctx, MutateOptions{IdempotencyKey: "batch-mismatch-key"}, req)
	if err == nil || !strings.Contains(err.Error(), "unexpected batch job load count") {
		t.Fatalf("mismatch err = %v; want unexpected batch job load count", err)
	}

	// 2. Store error from LoadJobsBatch fails cleanly and aborts outer idempotency.
	errInjected := errors.New("valkey pipeline timeout")
	spy.jobsBatchHook = func(_ context.Context, _ []string) ([]redisstore.LoadedEntity, error) {
		return nil, errInjected
	}
	_, err = svc.BulkCancelJobs(ctx, MutateOptions{IdempotencyKey: "batch-mismatch-key"}, req)
	if !errors.Is(err, errInjected) {
		t.Fatalf("store err = %v; want %v", err, errInjected)
	}

	// 3. Malformed JSON payload fails cleanly and aborts outer idempotency.
	spy.jobsBatchHook = func(_ context.Context, _ []string) ([]redisstore.LoadedEntity, error) {
		return []redisstore.LoadedEntity{
			{Found: true, Payload: json.RawMessage(`{bad-json`)},
			{Found: false},
		}, nil
	}
	_, err = svc.BulkCancelJobs(ctx, MutateOptions{IdempotencyKey: "batch-mismatch-key"}, req)
	if err == nil || !strings.Contains(err.Error(), "decode job") {
		t.Fatalf("decode err = %v; want decode job error", err)
	}

	// Clearing the hook allows the same idempotency key to succeed (proving beforeSideEffects aborted).
	spy.jobsBatchHook = nil
	report, err := svc.BulkCancelJobs(ctx, MutateOptions{IdempotencyKey: "batch-mismatch-key"}, req)
	if err != nil || report.Succeeded != 2 {
		t.Fatalf("recovery after beforeSideEffects: report=%+v err=%v", report, err)
	}
}

func TestBulkCancelJobsConcurrentCASConflictRereadsLiveState(t *testing.T) {
	svc, spy, clock, ids := newBulkJobBenchService(t)
	ctx := context.Background()
	now := clock.Now().UTC()
	poolID, srcID, prfID := seedBulkBenchDeps(t, svc, spy, clock, ids)

	bumpJob := seedBulkTestJob(t, spy, ids, now, poolID, srcID, prfID, "t-cas", "cas-bump", domain.JobRunning)
	finishJob := seedBulkTestJob(t, spy, ids, now, poolID, srcID, prfID, "t-cas", "cas-finish", domain.JobRunning)

	// Simulate concurrent writes landing between LoadJobsBatch and PutJob.
	injected := map[string]bool{}
	spy.loadWithLifecycleHook = func(ctx context.Context, kind domain.EntityKind, id string) (json.RawMessage, int64, string, error) {
		if kind == domain.KindJob && !injected[id] {
			if id == bumpJob.ID || id == finishJob.ID {
				injected[id] = true
				updated := bumpJob
				if id == finishJob.ID {
					updated = finishJob
					updated.State = domain.JobSucceeded
				}
				updated.Revision = 2
				raw, err := json.Marshal(updated)
				if err != nil {
					return nil, 0, "", err
				}
				spy.mu.Lock()
				spy.entities[domain.KindJob][id] = memEntry{rev: 2, payload: raw, lifecycle: "active"}
				spy.mu.Unlock()
			}
		}
		return spy.memStore.LoadWithLifecycle(ctx, kind, id)
	}

	spy.resetBulkCounts()
	report, err := svc.BulkCancelJobs(ctx, MutateOptions{IdempotencyKey: "bulk-cas-conflict"}, BulkJobRequest{
		JobIDs: []string{bumpJob.ID, finishJob.ID},
	})
	if err != nil {
		t.Fatalf("BulkCancelJobs(CAS conflict): %v", err)
	}
	if report.Succeeded != 1 || report.Failed != 1 {
		t.Fatalf("unexpected CAS conflict report: %+v", report)
	}
	byID := map[string]BulkJobResult{}
	for _, r := range report.Results {
		byID[r.JobID] = r
	}
	if byID[bumpJob.ID].Status != BulkJobResultSucceeded || byID[bumpJob.ID].State != domain.JobCancelled {
		t.Fatalf("bumped job result = %+v; want succeeded/cancelled", byID[bumpJob.ID])
	}
	if byID[finishJob.ID].Status != BulkJobResultFailed || byID[finishJob.ID].ErrorCode != ErrCodeStateConflict {
		t.Fatalf("finished job result = %+v; want failed/ERR_STATE_CONFLICT", byID[finishJob.ID])
	}

	// Confirm cancelJobWithCASAttempts fell back to live s.GetJob re-reads on CAS conflict.
	jobLoads, _, jobsBatch, _ := spy.snapshotCounts()
	if jobsBatch != 1 {
		t.Fatalf("LoadJobsBatch calls = %d; want 1", jobsBatch)
	}
	if jobLoads < 2 {
		t.Fatalf("CAS conflict live re-reads = %d; want >= 2", jobLoads)
	}
	storedBump, rev, err := svc.GetJob(ctx, bumpJob.ID)
	if err != nil || rev != 3 || storedBump.State != domain.JobCancelled {
		t.Fatalf("stored bumped job = %+v rev=%d err=%v; want rev=3 cancelled", storedBump, rev, err)
	}
}

type recoveringIdempotencyStore struct {
	IdempotencyStore
}

func (r *recoveringIdempotencyStore) Begin(ctx context.Context, tenant, key, reqHash, candidateID, poolID string, ttl time.Duration) (redisstore.IdempotencyRecord, error) {
	rec, err := r.IdempotencyStore.Begin(ctx, tenant, key, reqHash, candidateID, poolID, ttl)
	if err != nil {
		return rec, err
	}
	rec.Outcome = redisstore.IdemRecover
	return rec, nil
}

func TestCancelAndRetryJobWithInitialIdempotencyRecoveryReadsLiveState(t *testing.T) {
	svc, spy, clock, ids := newBulkJobBenchService(t)
	svc.deps.Idempotency = &recoveringIdempotencyStore{IdempotencyStore: svc.deps.Idempotency}
	ctx := context.Background()
	now := clock.Now().UTC()
	poolID, srcID, prfID := seedBulkBenchDeps(t, svc, spy, clock, ids)

	// 1. Cancel recovery: live store has JobSucceeded while stale prefetched says JobRunning.
	liveSucceeded := seedBulkTestJob(t, spy, ids, now, poolID, srcID, prfID, "t-rec", "rec-c", domain.JobSucceeded)
	staleRunning := liveSucceeded
	staleRunning.State = domain.JobRunning

	spy.resetBulkCounts()
	_, _, err := svc.cancelJobWithInitial(ctx, MutateOptions{IdempotencyKey: "rec-cancel-1"}, liveSucceeded.ID, &staleRunning, 3)
	if ce, ok := AsControlError(err); !ok || ce.Code != ErrCodeStateConflict {
		t.Fatalf("recovering cancel err = %v; want ERR_STATE_CONFLICT from live state", err)
	}
	jobLoads, _, _, _ := spy.snapshotCounts()
	if jobLoads != 1 {
		t.Fatalf("recovering cancel live GetJob loads = %d; want 1", jobLoads)
	}

	// 2. Retry recovery: live store has JobRunning while stale prefetched says JobFailed.
	liveRunning := seedBulkTestJob(t, spy, ids, now, poolID, srcID, prfID, "t-rec", "rec-r", domain.JobRunning)
	staleFailed := liveRunning
	staleFailed.State = domain.JobFailed

	spy.resetBulkCounts()
	_, _, err = svc.retryJobWithInitial(ctx, MutateOptions{IdempotencyKey: "rec-retry-1"}, liveRunning.ID, &staleFailed, RetryJobOverrides{})
	if ce, ok := AsControlError(err); !ok || ce.Code != ErrCodeStateConflict {
		t.Fatalf("recovering retry err = %v; want ERR_STATE_CONFLICT from live state", err)
	}
	jobLoads, _, _, _ = spy.snapshotCounts()
	// 1 load for assignedID recovery check + 1 load for live source job.
	if jobLoads < 2 {
		t.Fatalf("recovering retry live GetJob loads = %d; want >= 2 (got %s)", jobLoads, fmt.Sprint(jobLoads))
	}
}
