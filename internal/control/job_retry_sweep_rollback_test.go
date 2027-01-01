package control

import (
	"context"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestSweepDueRetriesRecoversQueuedJobAfterFailedRollback(t *testing.T) {
	ctx := context.Background()
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	pool, _, prf, src, _ := seedBasicInfra(t, h)

	jobInput := makeDepJob(pool.ID, src.ID, prf.ID, "t1", "rollback-fail-retry", nil)
	jobInput.RetryPolicy = &domain.RetryPolicy{MaxAttempts: 3, InitialDelayMs: new(int64(1000))}
	job, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-rollback-fail", TenantID: "t1"}, jobInput)
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	nextRetryAt := h.clock.Now().UTC().Add(time.Second)
	transitionJobToRetryWait(t, h, job.ID, 1, nextRetryAt)
	h.clock.Advance(2 * time.Second)

	// Fail dispatch, fail backlog enqueue, AND fail the rollback SaveJobAdmission
	// (2nd SaveJobAdmission call in the sweep after the retry_wait -> queued CAS).
	savedAttempts := h.svc.deps.Attempts
	savedAux := h.svc.deps.Aux
	h.svc.deps.Attempts = nil
	h.svc.deps.Aux = &flakyRetryAuxStore{AuxStore: savedAux, failBacklog: true, failSaveOnCall: 2}
	report, err := h.svc.SweepDueRetries(ctx, 10)
	h.svc.deps.Attempts = savedAttempts
	h.svc.deps.Aux = savedAux
	if err != nil {
		t.Fatalf("SweepDueRetries: %v", err)
	}
	if report.Errors != 1 || report.Dispatched != 0 {
		t.Fatalf("sweep report=%+v, want errors=1 dispatched=0", report)
	}

	// Job remains queued (rollback write failed), absent from backlog, but MUST
	// remain indexed in the retry index so the next sweep recovers it.
	got, _, err := h.svc.GetJob(ctx, job.ID)
	if err != nil {
		t.Fatalf("GetJob: %v", err)
	}
	if got.State != domain.JobQueued {
		t.Fatalf("expected job to remain queued after failed rollback, got %s", got.State)
	}
	due, err := h.store.ListDueJobRetryIDs(ctx, h.clock.Now().UTC(), 10)
	if err != nil {
		t.Fatalf("ListDueJobRetryIDs: %v", err)
	}
	if len(due) != 1 || due[0] != job.ID {
		t.Fatalf("expected job %q to remain indexed after failed rollback, got %v", job.ID, due)
	}

	// A stale queued snapshot with AttemptCount > 0 and an outdated revision must
	// be skipped via CAS without dispatching or pruning the retry index.
	pol, err := h.svc.admissionPolicy(ctx)
	if err != nil {
		t.Fatal(err)
	}
	staleQueued := got
	staleQueued.Revision = got.Revision - 1
	var staleReport RetrySweepReport
	h.svc.sweepOneDueRetryJob(ctx, staleQueued, staleQueued.Revision, pol, h.clock.Now().UTC(), &staleReport)
	if staleReport.Skipped != 1 || staleReport.Dispatched != 0 || staleReport.Pruned != 0 {
		t.Fatalf("stale queued snapshot report=%+v, want skipped=1 dispatched=0 pruned=0", staleReport)
	}

	// Once stores recover, the next sweep must recover and dispatch attempt 2
	// instead of pruning the queued retry index entry.
	recovered, err := h.svc.SweepDueRetries(ctx, 10)
	if err != nil {
		t.Fatalf("recovery SweepDueRetries: %v", err)
	}
	if recovered.Dispatched != 1 || recovered.Errors != 0 || recovered.Pruned != 0 {
		t.Fatalf("recovery sweep report=%+v, want dispatched=1 errors=0 pruned=0", recovered)
	}
	if _, _, err := getEntity[domain.Attempt](ctx, h.svc, domain.KindAttempt, dispatchAttemptID(job.ID, 2)); err != nil {
		t.Fatalf("expected attempt 2 dispatched after failed-rollback recovery: %v", err)
	}
	dueAfter, err := h.store.ListDueJobRetryIDs(ctx, h.clock.Now().UTC(), 10)
	if err != nil {
		t.Fatalf("ListDueJobRetryIDs after recovery: %v", err)
	}
	if len(dueAfter) != 0 {
		t.Fatalf("expected retry index empty after recovery dispatch, got %v", dueAfter)
	}
}
