package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type faultInjectAuxStore struct {
	AuxStore
	loadSchedulesErr error
	loadJobsErr      error
	syncDueErr       error
	clearWaitCalls   int
}

func (f *faultInjectAuxStore) LoadSchedulesBatch(ctx context.Context, ids []string) ([]redisstore.LoadedEntity, error) {
	if f.loadSchedulesErr != nil {
		return nil, f.loadSchedulesErr
	}
	return f.AuxStore.LoadSchedulesBatch(ctx, ids)
}

func (f *faultInjectAuxStore) LoadJobsBatch(ctx context.Context, ids []string) ([]redisstore.LoadedEntity, error) {
	if f.loadJobsErr != nil {
		return nil, f.loadJobsErr
	}
	return f.AuxStore.LoadJobsBatch(ctx, ids)
}

func (f *faultInjectAuxStore) SyncScheduleDueIndex(ctx context.Context, scheduleID string, dueAt *time.Time, paused bool) error {
	if f.syncDueErr != nil {
		return f.syncDueErr
	}
	return f.AuxStore.SyncScheduleDueIndex(ctx, scheduleID, dueAt, paused)
}

func (f *faultInjectAuxStore) ClearScheduleBufferedWait(ctx context.Context, scheduleID string) error {
	f.clearWaitCalls++
	return f.AuxStore.ClearScheduleBufferedWait(ctx, scheduleID)
}

func seedParkedScheduleWithTerminalJob(t *testing.T, h *testControlHarness, suffix string) (domain.Schedule, string) {
	t.Helper()
	ctx := context.Background()
	poolID, sourceID, profileID := seedSchedulePrereqs(t, h, 100)
	sched, _, err := h.svc.CreateSchedule(ctx, MutateOptions{IdempotencyKey: "create-reg-" + suffix}, makeTestSchedule(poolID, sourceID, profileID, 10, domain.OverlapBufferOne))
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
	jobID := *after1.LastJobID
	h.clock.Advance(after1.NextRunAt.Sub(h.clock.Now()))
	if rep, err := h.svc.RunScheduleTick(ctx, 10); err != nil || rep.Buffered != 1 {
		t.Fatalf("T2 = %+v err=%v", rep, err)
	}
	// Mark job terminal directly in store so schedule stays parked for sweep recovery.
	raw, rev, err := h.store.Load(ctx, domain.KindJob, jobID)
	if err != nil {
		t.Fatal(err)
	}
	var job domain.Job
	if err := json.Unmarshal(raw, &job); err != nil {
		t.Fatal(err)
	}
	job.State = domain.JobSucceeded
	job.Revision = rev + 1
	updatedRaw, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.store.Save(ctx, domain.KindJob, updatedRaw, rev); err != nil {
		t.Fatal(err)
	}
	parked, _, err := h.svc.GetSchedule(ctx, sched.ID)
	if err != nil {
		t.Fatal(err)
	}
	return parked, jobID
}

func TestReconcileBufferedSchedulesPreservesCursorOnBatchFailure(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolID, sourceID, profileID := seedHighCapacitySchedulePrereqs(t, h, 100)

	var firstDue time.Time
	schedIDs := make([]string, 0, 2)
	for i := 0; i < 2; i++ {
		s := makeTestSchedule(poolID, sourceID, profileID, 10, domain.OverlapBufferOne)
		s.Name = fmt.Sprintf("cursor-reg-%d", i)
		created, _, err := h.svc.CreateSchedule(ctx, MutateOptions{IdempotencyKey: fmt.Sprintf("create-cur-%d", i)}, s)
		if err != nil {
			t.Fatal(err)
		}
		schedIDs = append(schedIDs, created.ID)
		if i == 0 {
			firstDue = *created.NextRunAt
		}
	}
	h.clock.Advance(firstDue.Sub(h.clock.Now()))
	if rep, err := h.svc.RunScheduleTick(ctx, 10); err != nil || rep.Admitted != 2 {
		t.Fatalf("T1 = %+v err=%v", rep, err)
	}
	h.clock.Advance(time.Hour)
	if rep, err := h.svc.RunScheduleTick(ctx, 10); err != nil || rep.Buffered != 2 {
		t.Fatalf("T2 = %+v err=%v", rep, err)
	}
	// Transition both active jobs to terminal directly in store.
	for _, sid := range schedIDs {
		sc, _, err := h.svc.GetSchedule(ctx, sid)
		if err != nil || sc.LastJobID == nil {
			t.Fatalf("GetSchedule(%s) = %+v err=%v", sid, sc, err)
		}
		raw, rev, err := h.store.Load(ctx, domain.KindJob, *sc.LastJobID)
		if err != nil {
			t.Fatal(err)
		}
		var job domain.Job
		if err := json.Unmarshal(raw, &job); err != nil {
			t.Fatal(err)
		}
		job.State = domain.JobSucceeded
		job.Revision = rev + 1
		updatedRaw, err := json.Marshal(job)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := h.store.Save(ctx, domain.KindJob, updatedRaw, rev); err != nil {
			t.Fatal(err)
		}
	}

	faultAux := &faultInjectAuxStore{
		AuxStore:         h.svc.deps.Aux,
		loadSchedulesErr: errors.New("transient load schedules failure"),
	}
	h.svc.deps.Aux = faultAux

	// Page size 1 forces a non-empty nextCursor; failure must NOT advance bufferedWaitSweepCursor.
	if _, err := h.svc.ReconcileBufferedSchedules(ctx, 1); err == nil {
		t.Fatal("expected ReconcileBufferedSchedules to fail when LoadSchedulesBatch errors")
	}
	if h.svc.bufferedWaitSweepCursor != "" {
		t.Fatalf("bufferedWaitSweepCursor advanced to %q on failed batch, want empty", h.svc.bufferedWaitSweepCursor)
	}

	// Fail on LoadJobsBatch as well: cursor must still remain empty.
	faultAux.loadSchedulesErr = nil
	faultAux.loadJobsErr = errors.New("transient load jobs failure")
	if _, err := h.svc.ReconcileBufferedSchedules(ctx, 1); err == nil {
		t.Fatal("expected ReconcileBufferedSchedules to fail when LoadJobsBatch errors")
	}
	if h.svc.bufferedWaitSweepCursor != "" {
		t.Fatalf("bufferedWaitSweepCursor advanced to %q on LoadJobsBatch failure, want empty", h.svc.bufferedWaitSweepCursor)
	}

	// Once healthy, the first page (schedIDs[0] in lex order) is retried immediately rather than skipped.
	faultAux.loadJobsErr = nil
	slices.Sort(schedIDs)
	woken, err := h.svc.ReconcileBufferedSchedules(ctx, 1)
	if err != nil || woken != 1 {
		t.Fatalf("retry ReconcileBufferedSchedules = %d err=%v, want 1 nil", woken, err)
	}
	due, err := h.store.ListDueScheduleIDs(ctx, h.clock.Now(), 10)
	if err != nil || !slices.Equal(due, []string{schedIDs[0]}) {
		t.Fatalf("due after retry = %v err=%v, want [%s]", due, err, schedIDs[0])
	}
}

func TestWakeTerminalWaitingSchedulesSyncsDueBeforeClearingWait(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	parked, _ := seedParkedScheduleWithTerminalJob(t, h, "sync-order")

	faultAux := &faultInjectAuxStore{
		AuxStore:   h.svc.deps.Aux,
		syncDueErr: errors.New("transient due index failure"),
	}
	h.svc.deps.Aux = faultAux

	if _, err := h.svc.ReconcileBufferedSchedules(ctx, 10); err == nil {
		t.Fatal("expected ReconcileBufferedSchedules to fail when SyncScheduleDueIndex errors")
	}
	if faultAux.clearWaitCalls != 0 {
		t.Fatalf("ClearScheduleBufferedWait called %d times before SyncScheduleDueIndex succeeded, want 0", faultAux.clearWaitCalls)
	}
	waiting, _, err := h.store.ScanBufferedWaitScheduleIDs(ctx, "", 10)
	if err != nil || !slices.Equal(waiting, []string{parked.ID}) {
		t.Fatalf("schedule stranded out of buffered-wait index after SyncScheduleDueIndex error: waiting=%v err=%v", waiting, err)
	}

	// Retry once SyncScheduleDueIndex recovers: schedule is moved to idx:due and cleared from buffered-wait.
	faultAux.syncDueErr = nil
	woken, err := h.svc.ReconcileBufferedSchedules(ctx, 10)
	if err != nil || woken != 1 {
		t.Fatalf("recovery ReconcileBufferedSchedules = %d err=%v, want 1 nil", woken, err)
	}
	due, err := h.store.ListDueScheduleIDs(ctx, h.clock.Now(), 10)
	if err != nil || !slices.Equal(due, []string{parked.ID}) {
		t.Fatalf("due after recovery = %v err=%v, want [%s]", due, err, parked.ID)
	}
	waitingAfter, _, err := h.store.ScanBufferedWaitScheduleIDs(ctx, "", 10)
	if err != nil || len(waitingAfter) != 0 {
		t.Fatalf("waiting after recovery = %v err=%v, want empty", waitingAfter, err)
	}
}

func TestUpdateScheduleAfterFirePreservesCatchupWindowOccurrences(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolID, sourceID, profileID := seedHighCapacitySchedulePrereqs(t, h, 100)

	s := makeTestSchedule(poolID, sourceID, profileID, 10, domain.OverlapAllow)
	s.CronExpression = "* * * * *"
	s.CatchupWindowSec = 3600
	s.JobTemplate.HandoffMode = domain.HandoffExternalCI
	created, _, err := h.svc.CreateSchedule(ctx, MutateOptions{IdempotencyKey: "create-catchup-reg"}, s)
	if err != nil {
		t.Fatal(err)
	}
	firstDue := created.NextRunAt.UTC()

	// Advance clock 2m30s past firstDue: occurrences at +0m, +1m, +2m are all within CatchupWindowSec.
	h.clock.Advance(firstDue.Add(2*time.Minute + 30*time.Second).Sub(h.clock.Now()))

	for i := 0; i < 3; i++ {
		rep, err := h.svc.RunScheduleTick(ctx, 10)
		if err != nil || rep.Admitted != 1 {
			t.Fatalf("catch-up tick %d = %+v err=%v, want Admitted=1", i, rep, err)
		}
		after, _, err := h.svc.GetSchedule(ctx, created.ID)
		if err != nil || after.LastJobID == nil || after.NextRunAt == nil {
			t.Fatalf("GetSchedule after tick %d = %+v err=%v", i, after, err)
		}
		job, _, err := h.svc.GetJob(ctx, *after.LastJobID)
		if err != nil {
			t.Fatal(err)
		}
		wantScheduledAt := firstDue.Add(time.Duration(i) * time.Minute)
		if wantIdem := scheduleIdempotencyKey(created.ID, wantScheduledAt); job.IdempotencyKey != wantIdem {
			t.Fatalf("tick %d fired idempotency_key=%q, want %q", i, job.IdempotencyKey, wantIdem)
		}
		wantNext := wantScheduledAt.Add(time.Minute)
		if !after.NextRunAt.UTC().Equal(wantNext) {
			t.Fatalf("tick %d NextRunAt=%s, want %s", i, after.NextRunAt.UTC(), wantNext)
		}
	}
}

func TestJobDeleteProjectionDoesNotSurviveSupersede(t *testing.T) {
	if journalReplaySurvivesSupersede(domain.KindJob, "delete") {
		t.Fatal("journalReplaySurvivesSupersede(KindJob, delete) = true, want false")
	}

	h := newTestControlHarness(t)
	ctx := context.Background()
	poolID, sourceID, profileID := seedSchedulePrereqs(t, h, 100)
	sched, _, err := h.svc.CreateSchedule(ctx, MutateOptions{IdempotencyKey: "create-del-sup"}, makeTestSchedule(poolID, sourceID, profileID, 10, domain.OverlapBufferOne))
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
	jobID := *after1.LastJobID
	h.clock.Advance(after1.NextRunAt.Sub(h.clock.Now()))
	if rep, err := h.svc.RunScheduleTick(ctx, 10); err != nil || rep.Buffered != 1 {
		t.Fatalf("T2 = %+v err=%v", rep, err)
	}

	// Inject a pending job delete journal while the job still exists in the store (superseded delete: current == false).
	rawJob, _, err := h.store.Load(ctx, domain.KindJob, jobID)
	if err != nil {
		t.Fatal(err)
	}
	ev, err := h.svc.newMutationEvent("job.deleted", jobID, map[string]any{"id": jobID})
	if err != nil {
		t.Fatal(err)
	}
	journalRaw, err := buildEntityMutationJournal("superseded-job-del", "delete", domain.KindJob, jobID, 1, 0, rawJob, nil, "", ev)
	if err != nil {
		t.Fatal(err)
	}
	if h.store.journals[domain.KindJob] == nil {
		h.store.journals[domain.KindJob] = map[string]json.RawMessage{}
	}
	if h.store.journalPend[domain.KindJob] == nil {
		h.store.journalPend[domain.KindJob] = map[string]bool{}
	}
	h.store.journals[domain.KindJob]["superseded-job-del"] = journalRaw
	h.store.journalPend[domain.KindJob]["superseded-job-del"] = true

	if _, err := h.svc.PublishMutationJournals(ctx, 10); err != nil {
		t.Fatalf("PublishMutationJournals: %v", err)
	}
	// Superseded delete must NOT wake the schedule parked on the live job.
	waiting, _, err := h.store.ScanBufferedWaitScheduleIDs(ctx, "", 10)
	if err != nil || !slices.Equal(waiting, []string{sched.ID}) {
		t.Fatalf("superseded job delete woke parked schedule: waiting=%v err=%v, want [%s]", waiting, err, sched.ID)
	}
	if due, err := h.store.ListDueScheduleIDs(ctx, h.clock.Now(), 10); err != nil || len(due) != 0 {
		t.Fatalf("superseded job delete re-indexed schedule into idx:due: due=%v err=%v", due, err)
	}
}
