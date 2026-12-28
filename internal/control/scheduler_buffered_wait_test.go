package control

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestScheduleBufferedWaitEliminatesStarvationAndIdleReads(t *testing.T) {
	h, entSpy, auxSpy := newSpyScheduleHarness(t)
	ctx := context.Background()
	poolID, sourceID, profileID := seedHighCapacitySchedulePrereqs(t, h, 100)

	// Create 50 BUFFER_ONE schedules firing at minute 0 of every hour.
	var firstDue time.Time
	for i := 0; i < 50; i++ {
		s := makeTestSchedule(poolID, sourceID, profileID, 10, domain.OverlapBufferOne)
		s.Name = fmt.Sprintf("buf-%02d", i)
		created, _, err := h.svc.CreateSchedule(ctx, MutateOptions{IdempotencyKey: fmt.Sprintf("create-buf-%02d", i)}, s)
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			firstDue = *created.NextRunAt
		}
	}

	// T1: admit 50 active jobs.
	h.clock.Advance(firstDue.Sub(h.clock.Now()))
	rep1, err := h.svc.RunScheduleTick(ctx, 50)
	if err != nil || rep1.Admitted != 50 {
		t.Fatalf("T1 tick = %+v err=%v, want Admitted=50", rep1, err)
	}

	// T2: all 50 active jobs are still running -> all 50 buffer and park out of idx:due.
	h.clock.Advance(time.Hour)
	rep2, err := h.svc.RunScheduleTick(ctx, 50)
	if err != nil || rep2.Buffered != 50 || rep2.Admitted != 0 {
		t.Fatalf("T2 tick = %+v err=%v, want Buffered=50 Admitted=0", rep2, err)
	}

	// Create 10 ALLOW schedules due 1 minute later (well inside 5m sweep interval).
	var allowDue time.Time
	for i := 0; i < 10; i++ {
		s := makeTestSchedule(poolID, sourceID, profileID, 10, domain.OverlapAllow)
		s.Name = fmt.Sprintf("allow-%02d", i)
		s.CronExpression = "* * * * *"
		s.JobTemplate.HandoffMode = domain.HandoffExternalCI
		created, _, err := h.svc.CreateSchedule(ctx, MutateOptions{IdempotencyKey: fmt.Sprintf("create-allow-%02d", i)}, s)
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			allowDue = *created.NextRunAt
		}
	}

	// Advance to allowDue: all 10 ALLOW schedules must be admitted on the first due tick!
	h.clock.Advance(allowDue.Sub(h.clock.Now()))
	auxSpy.reset(entSpy)
	rep3, err := h.svc.RunScheduleTick(ctx, 50)
	if err != nil || rep3.Admitted != 10 || rep3.Buffered != 0 {
		t.Fatalf("ALLOW tick behind 50 parked BUFFER_ONE = %+v err=%v, want Admitted=10 Buffered=0", rep3, err)
	}
	if auxSpy.loadSourcesBatchCalls.Load() != 1 || auxSpy.loadSourcesBatchIDs.Load() != 1 {
		t.Fatalf("source batch calls=%d ids=%d, want 1 call with 1 deduplicated source", auxSpy.loadSourcesBatchCalls.Load(), auxSpy.loadSourcesBatchIDs.Load())
	}
	if entSpy.sourceLoads.Load() != 0 || entSpy.jobLoads.Load() != 0 || auxSpy.loadJobsBatchCalls.Load() != 0 {
		t.Fatalf("unexpected serial/job loads on ALLOW tick: src=%d job=%d jobBatches=%d",
			entSpy.sourceLoads.Load(), entSpy.jobLoads.Load(), auxSpy.loadJobsBatchCalls.Load())
	}

	// Subsequent 5-second ticks while the 50 BUFFER_ONE jobs remain active perform
	// zero KindSource and zero KindJob reads.
	auxSpy.reset(entSpy)
	for i := 0; i < 5; i++ {
		h.clock.Advance(5 * time.Second)
		rep, err := h.svc.RunScheduleTick(ctx, 50)
		if err != nil || rep.Scanned != 0 {
			t.Fatalf("idle tick %d = %+v err=%v, want Scanned=0", i, rep, err)
		}
	}
	if entSpy.sourceLoads.Load() != 0 || entSpy.jobLoads.Load() != 0 ||
		auxSpy.loadSourcesBatchCalls.Load() != 0 || auxSpy.loadJobsBatchCalls.Load() != 0 {
		t.Fatalf("idle ticks performed reads for parked schedules: src=%d job=%d srcBatches=%d jobBatches=%d",
			entSpy.sourceLoads.Load(), entSpy.jobLoads.Load(),
			auxSpy.loadSourcesBatchCalls.Load(), auxSpy.loadJobsBatchCalls.Load())
	}
}

func TestScheduleBufferedWaitControlPlaneTerminalWakeAndDelete(t *testing.T) {
	cases := []struct {
		name      string
		terminal  domain.JobState
		deleteJob bool
	}{
		{name: "PutJob_succeeded", terminal: domain.JobSucceeded},
		{name: "PutJob_failed", terminal: domain.JobFailed},
		{name: "PutJob_cancelled", terminal: domain.JobCancelled},
		{name: "DeleteJob", deleteJob: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newTestControlHarness(t)
			ctx := context.Background()
			poolID, sourceID, profileID := seedSchedulePrereqs(t, h, 100)

			sched, _, err := h.svc.CreateSchedule(ctx, MutateOptions{IdempotencyKey: "create-" + tc.name}, makeTestSchedule(poolID, sourceID, profileID, 10, domain.OverlapBufferOne))
			if err != nil {
				t.Fatal(err)
			}
			// T1: fire active job.
			h.clock.Advance(sched.NextRunAt.Sub(h.clock.Now()))
			if rep, err := h.svc.RunScheduleTick(ctx, 10); err != nil || rep.Admitted != 1 {
				t.Fatalf("T1 = %+v err=%v", rep, err)
			}
			after1, _, err := h.svc.GetSchedule(ctx, sched.ID)
			if err != nil || after1.LastJobID == nil || after1.NextRunAt == nil {
				t.Fatalf("after1 = %+v err=%v", after1, err)
			}
			job1ID := *after1.LastJobID
			bufferedAt := *after1.NextRunAt

			// T2: buffer and park.
			h.clock.Advance(bufferedAt.Sub(h.clock.Now()))
			if rep, err := h.svc.RunScheduleTick(ctx, 10); err != nil || rep.Buffered != 1 {
				t.Fatalf("T2 = %+v err=%v", rep, err)
			}
			if due, err := h.store.ListDueScheduleIDs(ctx, h.clock.Now(), 10); err != nil || len(due) != 0 {
				t.Fatalf("expected schedule parked out of idx:due, got %v err=%v", due, err)
			}

			// Transition job1 to terminal or delete it.
			job1, rev1, err := h.svc.GetJob(ctx, job1ID)
			if err != nil {
				t.Fatal(err)
			}
			etag := domain.ETag(rev1)
			if tc.deleteJob {
				if err := h.svc.DeleteJob(ctx, job1ID, MutateOptions{Precondition: Precondition{IfMatch: &etag}}); err != nil {
					t.Fatal(err)
				}
			} else {
				job1.State = tc.terminal
				if _, _, err := h.svc.PutJob(ctx, job1ID, MutateOptions{Precondition: Precondition{IfMatch: &etag}}, job1); err != nil {
					t.Fatal(err)
				}
			}

			// Schedule must be woken into idx:due and admitted on next tick with original BufferedScheduledAt idempotency key.
			h.clock.Advance(5 * time.Second)
			rep3, err := h.svc.RunScheduleTick(ctx, 10)
			if err != nil || rep3.Admitted != 1 {
				t.Fatalf("release tick = %+v err=%v, want Admitted=1", rep3, err)
			}
			after3, _, err := h.svc.GetSchedule(ctx, sched.ID)
			if err != nil || after3.LastJobID == nil || after3.BufferedScheduledAt != nil {
				t.Fatalf("after3 = %+v err=%v", after3, err)
			}
			job2, _, err := h.svc.GetJob(ctx, *after3.LastJobID)
			if err != nil {
				t.Fatal(err)
			}
			wantIdem := scheduleIdempotencyKey(sched.ID, bufferedAt)
			if job2.IdempotencyKey != wantIdem {
				t.Fatalf("released job idempotency_key = %q, want %q", job2.IdempotencyKey, wantIdem)
			}
		})
	}
}

func TestScheduleBufferedWaitCrashRecoverySweep(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolID, sourceID, profileID := seedSchedulePrereqs(t, h, 100)

	sched, _, err := h.svc.CreateSchedule(ctx, MutateOptions{IdempotencyKey: "create-crash-rec"}, makeTestSchedule(poolID, sourceID, profileID, 10, domain.OverlapBufferOne))
	if err != nil {
		t.Fatal(err)
	}
	h.clock.Advance(sched.NextRunAt.Sub(h.clock.Now()))
	if rep, err := h.svc.RunScheduleTick(ctx, 10); err != nil || rep.Admitted != 1 {
		t.Fatalf("T1 = %+v err=%v", rep, err)
	}
	after1, _, err := h.svc.GetSchedule(ctx, sched.ID)
	if err != nil || after1.LastJobID == nil || after1.NextRunAt == nil {
		t.Fatalf("after1 = %+v err=%v", after1, err)
	}
	job1ID := *after1.LastJobID
	bufferedAt := *after1.NextRunAt

	h.clock.Advance(bufferedAt.Sub(h.clock.Now()))
	if rep, err := h.svc.RunScheduleTick(ctx, 10); err != nil || rep.Buffered != 1 {
		t.Fatalf("T2 = %+v err=%v", rep, err)
	}

	// Simulate crash: mutate job1 to terminal directly in EntityStore, bypassing PutJob wake hooks.
	raw, rev, err := h.store.Load(ctx, domain.KindJob, job1ID)
	if err != nil {
		t.Fatal(err)
	}
	var job1 domain.Job
	if err := json.Unmarshal(raw, &job1); err != nil {
		t.Fatal(err)
	}
	job1.State = domain.JobSucceeded
	job1.Revision = rev + 1
	updatedRaw, err := json.Marshal(job1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.store.Save(ctx, domain.KindJob, updatedRaw, rev); err != nil {
		t.Fatal(err)
	}

	// Still absent from idx:due before sweep interval elapses.
	if due, err := h.store.ListDueScheduleIDs(ctx, h.clock.Now(), 10); err != nil || len(due) != 0 {
		t.Fatalf("expected schedule stranded before sweep, got %v err=%v", due, err)
	}

	// Advance past sweep interval: RunScheduleTick runs bounded recovery sweep and admits buffered run.
	h.clock.Advance(defaultScheduleBufferedWaitSweepInterval + time.Second)
	repRec, err := h.svc.RunScheduleTick(ctx, 10)
	if err != nil || repRec.Admitted != 1 {
		t.Fatalf("recovery tick = %+v err=%v, want Admitted=1", repRec, err)
	}
	afterRec, _, err := h.svc.GetSchedule(ctx, sched.ID)
	if err != nil || afterRec.LastJobID == nil || afterRec.BufferedScheduledAt != nil {
		t.Fatalf("afterRec = %+v err=%v", afterRec, err)
	}
	job2, _, err := h.svc.GetJob(ctx, *afterRec.LastJobID)
	if err != nil {
		t.Fatal(err)
	}
	if want := scheduleIdempotencyKey(sched.ID, bufferedAt); job2.IdempotencyKey != want {
		t.Fatalf("recovered job idempotency_key = %q, want %q", job2.IdempotencyKey, want)
	}
}

func TestScheduleAllowTickBatchPrefetchAndBackfillZeroJobReads(t *testing.T) {
	h, entSpy, auxSpy := newSpyScheduleHarness(t)
	ctx := context.Background()
	poolID, sourceID1, profileID := seedHighCapacitySchedulePrereqs(t, h, 100)
	sourceID2 := seedExtraSource(t, h, "allow-src-2", 100)

	var firstDue time.Time
	var backfillSched domain.Schedule
	var backfillRev int64
	for i := 0; i < 10; i++ {
		srcID := sourceID1
		if i%2 == 1 {
			srcID = sourceID2
		}
		s := makeTestSchedule(poolID, srcID, profileID, 10, domain.OverlapAllow)
		s.Name = fmt.Sprintf("allow-batch-%02d", i)
		s.CronExpression = "* * * * *"
		s.JobTemplate.HandoffMode = domain.HandoffExternalCI
		created, rev, err := h.svc.CreateSchedule(ctx, MutateOptions{IdempotencyKey: fmt.Sprintf("create-ab-%02d", i)}, s)
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			firstDue = *created.NextRunAt
			backfillSched = created
			backfillRev = rev
		}
	}

	// 10-schedule ALLOW tick: at most 1 LoadSourcesBatch (2 deduplicated IDs), 0 serial source loads, 0 KindJob loads.
	h.clock.Advance(firstDue.Sub(h.clock.Now()))
	auxSpy.reset(entSpy)
	rep, err := h.svc.RunScheduleTick(ctx, 50)
	if err != nil || rep.Admitted != 10 {
		t.Fatalf("10-ALLOW tick = %+v err=%v, want Admitted=10", rep, err)
	}
	if auxSpy.loadSourcesBatchCalls.Load() != 1 || auxSpy.loadSourcesBatchIDs.Load() != 2 {
		t.Fatalf("LoadSourcesBatch calls=%d ids=%d, want 1 call with 2 deduplicated IDs",
			auxSpy.loadSourcesBatchCalls.Load(), auxSpy.loadSourcesBatchIDs.Load())
	}
	if entSpy.sourceLoads.Load() != 0 || entSpy.jobLoads.Load() != 0 || auxSpy.loadJobsBatchCalls.Load() != 0 {
		t.Fatalf("unexpected loads on 10-ALLOW tick: serialSrc=%d serialJob=%d batchJob=%d",
			entSpy.sourceLoads.Load(), entSpy.jobLoads.Load(), auxSpy.loadJobsBatchCalls.Load())
	}

	// Second tick after LastJobID is populated on all 10 ALLOW schedules:
	// still 1 LoadSourcesBatch (2 deduplicated IDs), 0 serial source loads, 0 KindJob loads.
	h.clock.Advance(time.Minute)
	auxSpy.reset(entSpy)
	rep2, err := h.svc.RunScheduleTick(ctx, 50)
	if err != nil || rep2.Admitted != 10 {
		t.Fatalf("second 10-ALLOW tick = %+v err=%v, want Admitted=10", rep2, err)
	}
	if auxSpy.loadSourcesBatchCalls.Load() != 1 || auxSpy.loadSourcesBatchIDs.Load() != 2 {
		t.Fatalf("second tick LoadSourcesBatch calls=%d ids=%d, want 1 call with 2 IDs",
			auxSpy.loadSourcesBatchCalls.Load(), auxSpy.loadSourcesBatchIDs.Load())
	}
	if entSpy.sourceLoads.Load() != 0 || entSpy.jobLoads.Load() != 0 || auxSpy.loadJobsBatchCalls.Load() != 0 {
		t.Fatalf("unexpected loads on second 10-ALLOW tick: serialSrc=%d serialJob=%d batchJob=%d",
			entSpy.sourceLoads.Load(), entSpy.jobLoads.Load(), auxSpy.loadJobsBatchCalls.Load())
	}

	// BackfillSchedule with ALLOW across 100 fires: zero KindJob loads.
	_, curRev, err := h.svc.GetSchedule(ctx, backfillSched.ID)
	if err != nil {
		t.Fatal(err)
	}
	_ = backfillRev
	etag := domain.ETag(curRev)
	auxSpy.reset(entSpy)
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(99 * time.Minute)
	bfRes, err := h.svc.BackfillSchedule(ctx, backfillSched.ID, MutateOptions{
		Precondition:   Precondition{IfMatch: &etag},
		IdempotencyKey: "bf-allow-100",
	}, ScheduleBackfillRequest{StartAt: start, EndAt: end})
	if err != nil || bfRes.FiredCount != 100 {
		t.Fatalf("BackfillSchedule(100) = %+v err=%v, want FiredCount=100", bfRes, err)
	}
	if entSpy.jobLoads.Load() != 0 || auxSpy.loadJobsBatchCalls.Load() != 0 {
		t.Fatalf("BackfillSchedule(ALLOW, 100) loaded KindJob: serial=%d batch=%d, want 0",
			entSpy.jobLoads.Load(), auxSpy.loadJobsBatchCalls.Load())
	}
	if entSpy.sourceLoads.Load() != 1 {
		t.Fatalf("BackfillSchedule(ALLOW, 100) serial source loads = %d, want 1", entSpy.sourceLoads.Load())
	}
}

func TestScheduleBufferedWaitLifecycleCleanup(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolID, sourceID, profileID := seedSchedulePrereqs(t, h, 100)

	parkOne := func(suffix string) (domain.Schedule, int64) {
		t.Helper()
		created, _, err := h.svc.CreateSchedule(ctx, MutateOptions{IdempotencyKey: "create-lc-" + suffix}, makeTestSchedule(poolID, sourceID, profileID, 10, domain.OverlapBufferOne))
		if err != nil {
			t.Fatal(err)
		}
		h.clock.Advance(created.NextRunAt.Sub(h.clock.Now()))
		if _, err := h.svc.RunScheduleTick(ctx, 10); err != nil {
			t.Fatal(err)
		}
		after1, _, err := h.svc.GetSchedule(ctx, created.ID)
		if err != nil {
			t.Fatal(err)
		}
		h.clock.Advance(after1.NextRunAt.Sub(h.clock.Now()))
		if _, err := h.svc.RunScheduleTick(ctx, 10); err != nil {
			t.Fatal(err)
		}
		parked, rev, err := h.svc.GetSchedule(ctx, created.ID)
		if err != nil {
			t.Fatal(err)
		}
		return parked, rev
	}

	// 1. Pause removes from both idx:due and buffered-wait index.
	sPause, revPause := parkOne("pause")
	etagP := domain.ETag(revPause)
	if _, _, err := h.svc.PauseSchedule(ctx, sPause.ID, MutateOptions{
		Precondition:   Precondition{IfMatch: &etagP},
		IdempotencyKey: "pause-parked",
	}); err != nil {
		t.Fatal(err)
	}
	if waitIDs, _, err := h.store.ScanBufferedWaitScheduleIDs(ctx, "", 10); err != nil || len(waitIDs) != 0 {
		t.Fatalf("after pause waitIDs = %v err=%v, want empty", waitIDs, err)
	}
	if due, err := h.store.ListDueScheduleIDs(ctx, h.clock.Now().Add(24*time.Hour), 10); err != nil || len(due) != 0 {
		t.Fatalf("after pause due = %v err=%v, want empty", due, err)
	}

	// 2. Delete removes from both idx:due and buffered-wait index.
	sDel, revDel := parkOne("delete")
	etagD := domain.ETag(revDel)
	if err := h.svc.DeleteSchedule(ctx, sDel.ID, MutateOptions{Precondition: Precondition{IfMatch: &etagD}}); err != nil {
		t.Fatal(err)
	}
	if waitIDs, _, err := h.store.ScanBufferedWaitScheduleIDs(ctx, "", 10); err != nil || len(waitIDs) != 0 {
		t.Fatalf("after delete waitIDs = %v err=%v, want empty", waitIDs, err)
	}

	// 3. Updating policy away from BUFFER_ONE removes from buffered-wait index and re-indexes in idx:due.
	sUpd, revUpd := parkOne("update-policy")
	sUpd.OverlapPolicy = domain.OverlapAllow
	etagU := domain.ETag(revUpd)
	if _, _, err := h.svc.PutSchedule(ctx, sUpd.ID, MutateOptions{Precondition: Precondition{IfMatch: &etagU}}, sUpd); err != nil {
		t.Fatal(err)
	}
	if waitIDs, _, err := h.store.ScanBufferedWaitScheduleIDs(ctx, "", 10); err != nil || len(waitIDs) != 0 {
		t.Fatalf("after policy change waitIDs = %v err=%v, want empty", waitIDs, err)
	}
	if due, err := h.store.ListDueScheduleIDs(ctx, h.clock.Now(), 10); err != nil || len(due) != 1 || due[0] != sUpd.ID {
		t.Fatalf("after policy change due = %v err=%v, want [%s]", due, err, sUpd.ID)
	}
}
