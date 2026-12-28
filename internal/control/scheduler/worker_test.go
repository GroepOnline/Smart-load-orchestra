package scheduler_test

import (
	"context"
	"testing"
	"time"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/control/scheduler"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type fakeClock struct {
	now time.Time
}

func (c *fakeClock) Now() time.Time          { return c.now }
func (c *fakeClock) Advance(d time.Duration) { c.now = c.now.Add(d) }

type stubRunner struct {
	leaseHolder   string
	leaseID       string
	leaseRev      int64
	leaseExp      time.Time
	clock         *fakeClock
	ticks         []string
	tickHandler   func(ctx context.Context, batch int) (controlsvc.ScheduleTickReport, error)
	renewErr      error
	releaseCalls  int
	acquireCalls  int
}

func (r *stubRunner) AcquireWorkerLease(_ context.Context, key, holderID string, ttlMS int64) (domain.ExclusiveLease, int64, error) {
	r.acquireCalls++
	if key != scheduler.LeaseKey {
		return domain.ExclusiveLease{}, 0, &controlsvc.ControlError{Code: controlsvc.ErrCodeUnprocessable, StatusHint: 422}
	}
	now := r.clock.Now()
	if r.leaseHolder != "" && now.Before(r.leaseExp) && r.leaseHolder != holderID {
		return domain.ExclusiveLease{}, 0, &controlsvc.ControlError{Code: controlsvc.ErrCodeStateConflict, StatusHint: 409}
	}
	r.leaseHolder = holderID
	r.leaseRev++
	r.leaseID = "exl_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	r.leaseExp = now.Add(time.Duration(ttlMS) * time.Millisecond)
	return domain.ExclusiveLease{
		Envelope:  domain.Envelope{ID: r.leaseID, Revision: r.leaseRev},
		Key:       key,
		HolderID:  holderID,
		ExpiresAt: r.leaseExp,
	}, r.leaseRev, nil
}

func (r *stubRunner) RenewWorkerLease(_ context.Context, id string, opts controlsvc.MutateOptions, ttlMS int64) (domain.ExclusiveLease, int64, error) {
	if r.renewErr != nil {
		return domain.ExclusiveLease{}, 0, r.renewErr
	}
	now := r.clock.Now()
	if id != r.leaseID || now.After(r.leaseExp) {
		return domain.ExclusiveLease{}, 0, &controlsvc.ControlError{Code: controlsvc.ErrCodeLeaseExpired, StatusHint: 409}
	}
	if opts.Precondition.IfMatch == nil || *opts.Precondition.IfMatch != domain.ETag(r.leaseRev) {
		return domain.ExclusiveLease{}, 0, &controlsvc.ControlError{Code: controlsvc.ErrCodePreconditionFailed, StatusHint: 412}
	}
	r.leaseRev++
	r.leaseExp = now.Add(time.Duration(ttlMS) * time.Millisecond)
	return domain.ExclusiveLease{
		Envelope:  domain.Envelope{ID: r.leaseID, Revision: r.leaseRev},
		Key:       scheduler.LeaseKey,
		HolderID:  r.leaseHolder,
		ExpiresAt: r.leaseExp,
	}, r.leaseRev, nil
}

func (r *stubRunner) ReleaseWorkerLease(_ context.Context, id string, _ controlsvc.MutateOptions) error {
	r.releaseCalls++
	if id == r.leaseID {
		r.leaseHolder = ""
		r.leaseID = ""
		r.leaseExp = time.Time{}
	}
	return nil
}

func (r *stubRunner) RunScheduleTick(ctx context.Context, batchSize int) (controlsvc.ScheduleTickReport, error) {
	r.ticks = append(r.ticks, r.leaseHolder)
	if r.tickHandler != nil {
		return r.tickHandler(ctx, batchSize)
	}
	return controlsvc.ScheduleTickReport{Scanned: 1, Admitted: 1}, nil
}

func TestWorkerMultiReplicaFailoverNoDuplicates(t *testing.T) {
	clk := &fakeClock{now: time.Date(2026, 5, 10, 12, 0, 0, 0, time.UTC)}
	runner := &stubRunner{clock: clk}

	// Track admitted deterministic idempotency keys across replicas.
	admitted := map[string]int{}
	dueEpoch := clk.Now().UTC().Unix()
	runner.tickHandler = func(_ context.Context, _ int) (controlsvc.ScheduleTickReport, error) {
		key := "sched:sch_1:" + time.Unix(dueEpoch, 0).UTC().Format(time.RFC3339)
		if admitted[key] > 0 {
			return controlsvc.ScheduleTickReport{Scanned: 0, Admitted: 0}, nil
		}
		admitted[key]++
		return controlsvc.ScheduleTickReport{Scanned: 1, Admitted: 1}, nil
	}

	wA, err := scheduler.NewWorker(runner, scheduler.Config{HolderID: "replica-a", LeaseWindow: 10 * time.Second, BatchSize: 10})
	if err != nil {
		t.Fatal(err)
	}
	wB, err := scheduler.NewWorker(runner, scheduler.Config{HolderID: "replica-b", LeaseWindow: 10 * time.Second, BatchSize: 10})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()

	// Replica A acquires leadership and fires the tick.
	repA, isLeaderA, err := wA.Tick(ctx)
	if err != nil || !isLeaderA || repA.Admitted != 1 {
		t.Fatalf("replica-a tick1: rep=%+v leader=%v err=%v", repA, isLeaderA, err)
	}

	// Replica B attempts to tick while A holds the lease -> must NOT fire.
	repB, isLeaderB, err := wB.Tick(ctx)
	if err != nil || isLeaderB || repB.Admitted != 0 {
		t.Fatalf("replica-b contested tick: rep=%+v leader=%v err=%v", repB, isLeaderB, err)
	}

	// Replica A renews leadership at +5s.
	clk.Advance(5 * time.Second)
	_, isLeaderA2, err := wA.Tick(ctx)
	if err != nil || !isLeaderA2 {
		t.Fatalf("replica-a renew tick: leader=%v err=%v", isLeaderA2, err)
	}

	// Simulate Replica A crash: advance past lease expiry (+11s) without A renewing.
	clk.Advance(11 * time.Second)
	// Replica B takes over leadership cleanly and produces zero duplicate admissions for dueEpoch.
	repB2, isLeaderB2, err := wB.Tick(ctx)
	if err != nil || !isLeaderB2 || repB2.Admitted != 0 {
		t.Fatalf("replica-b failover tick: rep=%+v leader=%v err=%v", repB2, isLeaderB2, err)
	}

	// Next scheduled epoch fires exclusively on Replica B.
	dueEpoch = clk.Now().UTC().Unix()
	repB3, isLeaderB3, err := wB.Tick(ctx)
	if err != nil || !isLeaderB3 || repB3.Admitted != 1 {
		t.Fatalf("replica-b next epoch tick: rep=%+v leader=%v err=%v", repB3, isLeaderB3, err)
	}

	// Verify graceful release lets Replica A re-acquire immediately.
	if err := wB.Release(ctx); err != nil {
		t.Fatal(err)
	}
	_, isLeaderA3, err := wA.Tick(ctx)
	if err != nil || !isLeaderA3 {
		t.Fatalf("replica-a post-release tick: leader=%v err=%v", isLeaderA3, err)
	}
	for key, count := range admitted {
		if count != 1 {
			t.Fatalf("duplicate admission for %s: count=%d", key, count)
		}
	}
}

func TestNewWorkerValidation(t *testing.T) {
	clk := &fakeClock{now: time.Date(2026, 5, 10, 12, 0, 0, 0, time.UTC)}
	runner := &stubRunner{clock: clk}
	if _, err := scheduler.NewWorker(nil, scheduler.Config{HolderID: "a", LeaseWindow: time.Second, BatchSize: 1}); err == nil {
		t.Fatal("expected error on nil runner")
	}
	if _, err := scheduler.NewWorker(runner, scheduler.Config{HolderID: "", LeaseWindow: time.Second, BatchSize: 1}); err == nil {
		t.Fatal("expected error on empty holder_id")
	}
	if _, err := scheduler.NewWorker(runner, scheduler.Config{HolderID: "a", LeaseWindow: 0, BatchSize: 1}); err == nil {
		t.Fatal("expected error on zero lease window")
	}
	if _, err := scheduler.NewWorker(runner, scheduler.Config{HolderID: "a", LeaseWindow: time.Second, BatchSize: 0}); err == nil {
		t.Fatal("expected error on zero batch size")
	}
	// Compile-time check that *controlsvc.Service implements scheduler.Runner.
	var _ scheduler.Runner = (*controlsvc.Service)(nil)
}

func TestWorkerRenewalFailureFenceLossSkipsTick(t *testing.T) {
	clk := &fakeClock{now: time.Date(2026, 5, 10, 12, 0, 0, 0, time.UTC)}
	runner := &stubRunner{clock: clk}

	wA, err := scheduler.NewWorker(runner, scheduler.Config{HolderID: "replica-a", LeaseWindow: 10 * time.Second, BatchSize: 10})
	if err != nil {
		t.Fatal(err)
	}
	wB, err := scheduler.NewWorker(runner, scheduler.Config{HolderID: "replica-b", LeaseWindow: 10 * time.Second, BatchSize: 10})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	// Release before acquiring leadership must be a safe no-op.
	if err := wA.Release(ctx); err != nil {
		t.Fatalf("noop Release: %v", err)
	}

	// Replica A acquires leadership and runs one tick.
	if _, isLeader, err := wA.Tick(ctx); err != nil || !isLeader {
		t.Fatalf("replica-a acquire: leader=%v err=%v", isLeader, err)
	}

	// Advance past lease expiry so Replica B takes over leadership.
	clk.Advance(15 * time.Second)
	if _, isLeader, err := wB.Tick(ctx); err != nil || !isLeader {
		t.Fatalf("replica-b takeover: leader=%v err=%v", isLeader, err)
	}

	// Replica A still thinks it holds the old lease; RenewWorkerLease fails with 412,
	// re-acquire fails with 409 contention, and A must NOT execute RunScheduleTick.
	ticksBefore := len(runner.ticks)
	rep, isLeader, err := wA.Tick(ctx)
	if err != nil || isLeader || rep.Admitted != 0 || len(runner.ticks) != ticksBefore {
		t.Fatalf("demoted replica-a tick: rep=%+v leader=%v err=%v ticks=%d->%d", rep, isLeader, err, ticksBefore, len(runner.ticks))
	}
}

func TestWorkerTickPropagatesRunErrorWhileKeepingLease(t *testing.T) {
	clk := &fakeClock{now: time.Date(2026, 5, 10, 12, 0, 0, 0, time.UTC)}
	boom := &controlsvc.ControlError{Code: controlsvc.ErrCodeInternal, StatusHint: 500}
	failOnce := true
	runner := &stubRunner{
		clock: clk,
		tickHandler: func(_ context.Context, _ int) (controlsvc.ScheduleTickReport, error) {
			if failOnce {
				failOnce = false
				return controlsvc.ScheduleTickReport{Scanned: 1, Errors: 1}, boom
			}
			return controlsvc.ScheduleTickReport{Scanned: 1, Admitted: 1}, nil
		},
	}

	w, err := scheduler.NewWorker(runner, scheduler.Config{HolderID: "replica-a", LeaseWindow: 10 * time.Second, BatchSize: 5})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	rep1, isLeader1, err := w.Tick(ctx)
	if err == nil || !isLeader1 || rep1.Errors != 1 {
		t.Fatalf("error tick = %+v leader=%v err=%v", rep1, isLeader1, err)
	}
	// Next tick renews the existing lease and succeeds.
	clk.Advance(2 * time.Second)
	rep2, isLeader2, err := w.Tick(ctx)
	if err != nil || !isLeader2 || rep2.Admitted != 1 {
		t.Fatalf("recovery tick = %+v leader=%v err=%v", rep2, isLeader2, err)
	}
}

func TestWorkerTransientRenewalFailurePreservesLeaseForRelease(t *testing.T) {
	clk := &fakeClock{now: time.Date(2026, 5, 10, 12, 0, 0, 0, time.UTC)}
	runner := &stubRunner{clock: clk}

	w, err := scheduler.NewWorker(runner, scheduler.Config{HolderID: "replica-a", LeaseWindow: 10 * time.Second, BatchSize: 5})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	// Acquire lease on first tick.
	if _, isLeader, err := w.Tick(ctx); err != nil || !isLeader {
		t.Fatalf("acquire tick: leader=%v err=%v", isLeader, err)
	}
	acquiresAfterFirst := runner.acquireCalls

	// Simulate transient/shutdown cancellation during renewal.
	runner.renewErr = context.Canceled
	clk.Advance(2 * time.Second)
	rep, isLeader, err := w.Tick(ctx)
	if err != nil || isLeader || rep.Admitted != 0 {
		t.Fatalf("transient renewal failure tick = %+v leader=%v err=%v", rep, isLeader, err)
	}
	if runner.acquireCalls != acquiresAfterFirst {
		t.Fatalf("expected no re-acquire on transient renewal error; acquireCalls %d -> %d", acquiresAfterFirst, runner.acquireCalls)
	}

	// Graceful shutdown Release must still release the preserved lease handle.
	runner.renewErr = nil
	if err := w.Release(context.Background()); err != nil {
		t.Fatalf("Release after transient renewal error: %v", err)
	}
	if runner.releaseCalls != 1 || runner.leaseID != "" {
		t.Fatalf("expected ReleaseWorkerLease to be called once and clear lease; calls=%d leaseID=%q", runner.releaseCalls, runner.leaseID)
	}
}
