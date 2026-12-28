package control

import (
	"context"
	"errors"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type failOnceDepFailedOutbox struct {
	domain.EventOutbox
	failedOnce bool
}

func (f *failOnceDepFailedOutbox) Append(ctx context.Context, event domain.Event) error {
	if event.Type == "job.dependency_failed" && !f.failedOnce {
		f.failedOnce = true
		return errors.New("injected outbox append failure for job.dependency_failed")
	}
	return f.EventOutbox.Append(ctx, event)
}

func TestJobDependenciesRetriesFailedCancelEvent(t *testing.T) {
	ctx := context.Background()
	var outbox *failOnceDepFailedOutbox
	h := newTestControlHarness(t, func(_ *Config, d *Dependencies) {
		outbox = &failOnceDepFailedOutbox{EventOutbox: d.Outbox}
		d.Outbox = outbox
	})
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	pool, _, prf, src, _ := seedBasicInfra(t, h)

	upstream, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-up-retry", TenantID: "t1"},
		makeDepJob(pool.ID, src.ID, prf.ID, "t1", "up-retry", nil))
	if err != nil {
		t.Fatalf("create upstream: %v", err)
	}
	child, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "k-child-retry", TenantID: "t1"},
		makeDepJob(pool.ID, src.ID, prf.ID, "t1", "child-retry", []domain.JobDependency{{JobID: upstream.ID}}))
	if err != nil {
		t.Fatalf("create child: %v", err)
	}

	// Upstream fails; first reconcile cancels child but fails emitting job.dependency_failed.
	transitionJobState(t, h, upstream.ID, domain.JobFailed)
	if _, err := h.svc.ReconcileJobDependencies(ctx, 10); err == nil {
		t.Fatal("first ReconcileJobDependencies succeeded, want injected outbox error")
	}
	if !outbox.failedOnce {
		t.Fatal("expected injected outbox failure to trigger on job.dependency_failed")
	}
	gotChild, _, err := h.svc.GetJob(ctx, child.ID)
	if err != nil || gotChild.State != domain.JobCancelled {
		t.Fatalf("child state after first reconcile = (%q, %v), want cancelled", gotChild.State, err)
	}
	waiting, _, err := h.store.ScanWaitingDependentJobIDs(ctx, "", 10)
	if err != nil || len(waiting) != 1 || waiting[0] != child.ID {
		t.Fatalf("waiting index after failed event = (%v, %v), want [%s]", waiting, err, child.ID)
	}

	// Second reconcile retries job.dependency_failed for the already-cancelled job and then prunes it.
	n, err := h.svc.ReconcileJobDependencies(ctx, 10)
	if err != nil || n != 1 {
		t.Fatalf("second ReconcileJobDependencies = (%d, %v), want (1, nil)", n, err)
	}
	waiting, _, err = h.store.ScanWaitingDependentJobIDs(ctx, "", 10)
	if err != nil || len(waiting) != 0 {
		t.Fatalf("waiting index after retry = (%v, %v), want empty", waiting, err)
	}
	found := false
	for _, ev := range h.store.outbox {
		if ev.Type == "job.dependency_failed" && ev.Data["job_id"] == child.ID && ev.Data["upstream_job_id"] == upstream.ID {
			found = true
		}
	}
	if !found {
		t.Fatalf("missing retried job.dependency_failed event for %s -> %s", upstream.ID, child.ID)
	}
}
