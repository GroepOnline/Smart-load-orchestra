package control

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type failScheduleDueIndexAux struct {
	AuxStore
	syncErr error
}

func (f *failScheduleDueIndexAux) SyncScheduleDueIndex(ctx context.Context, id string, nextRunAt *time.Time, paused bool) error {
	if f.syncErr != nil {
		return f.syncErr
	}
	return f.AuxStore.SyncScheduleDueIndex(ctx, id, nextRunAt, paused)
}

func TestScheduleCancelOtherDoesNotCancelActiveJobWhenCreateFails(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolID, sourceID, profileID := seedSchedulePrereqs(t, h, 100)

	sched, _, err := h.svc.CreateSchedule(ctx, MutateOptions{IdempotencyKey: "create-cancel-other-fail"}, makeTestSchedule(poolID, sourceID, profileID, 10, domain.OverlapCancelOther))
	if err != nil {
		t.Fatal(err)
	}
	// First tick admits the active job.
	h.clock.Advance(sched.NextRunAt.Sub(h.clock.Now()))
	if rep, err := h.svc.RunScheduleTick(ctx, 10); err != nil || rep.Admitted != 1 {
		t.Fatalf("first tick = %+v err=%v", rep, err)
	}
	after1, _, err := h.svc.GetSchedule(ctx, sched.ID)
	if err != nil || after1.LastJobID == nil {
		t.Fatalf("after1 = %+v err=%v", after1, err)
	}
	activeJobID := *after1.LastJobID

	// Remove the referenced ExecutionProfile so the replacement CreateJob fails
	// admission on the second tick while activeJobID is still active.
	if err := h.store.Remove(ctx, domain.KindExecutionProfile, profileID, 1); err != nil {
		t.Fatalf("remove profile: %v", err)
	}
	h.clock.Advance(after1.NextRunAt.Sub(h.clock.Now()))
	rep2, err := h.svc.RunScheduleTick(ctx, 10)
	if err != nil {
		t.Fatalf("second tick unexpected top-level err: %v", err)
	}
	if rep2.Errors != 1 || rep2.Cancelled != 0 || rep2.Admitted != 0 {
		t.Fatalf("second tick report = %+v; want Errors=1 Cancelled=0 Admitted=0", rep2)
	}

	// The previously running job must remain active (not cancelled).
	job, _, err := h.svc.GetJob(ctx, activeJobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.State != domain.JobQueued {
		t.Fatalf("active job state = %s; want %s (must not be cancelled when replacement creation fails)", job.State, domain.JobQueued)
	}
}

func TestTriggerScheduleQuickRepeatedTriggersInSameSecondCreateDistinctJobs(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolID, sourceID, profileID := seedSchedulePrereqs(t, h, 100)

	sched, rev1, err := h.svc.CreateSchedule(ctx, MutateOptions{IdempotencyKey: "create-quick-trigger"}, makeTestSchedule(poolID, sourceID, profileID, 10, domain.OverlapAllow))
	if err != nil {
		t.Fatal(err)
	}

	// Trigger twice at the exact same frozen UTC timestamp with distinct Idempotency-Keys.
	etag1 := domain.ETag(rev1)
	res1, err := h.svc.TriggerSchedule(ctx, sched.ID, MutateOptions{
		Precondition:   Precondition{IfMatch: &etag1},
		IdempotencyKey: "manual-trigger-1",
	})
	if err != nil || res1.JobID == nil {
		t.Fatalf("trigger 1 = %+v err=%v", res1, err)
	}

	_, rev2, err := h.svc.GetSchedule(ctx, sched.ID)
	if err != nil {
		t.Fatal(err)
	}
	etag2 := domain.ETag(rev2)
	res2, err := h.svc.TriggerSchedule(ctx, sched.ID, MutateOptions{
		Precondition:   Precondition{IfMatch: &etag2},
		IdempotencyKey: "manual-trigger-2",
	})
	if err != nil || res2.JobID == nil {
		t.Fatalf("trigger 2 = %+v err=%v", res2, err)
	}
	if *res1.JobID == *res2.JobID {
		t.Fatalf("expected distinct jobs for two distinct manual triggers in the same second, both got %s", *res1.JobID)
	}
}

func TestPutScheduleRecomputesNextRunAtWhenCronOrTimezoneChanges(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolID, sourceID, profileID := seedSchedulePrereqs(t, h, 100)

	baseSched := makeTestSchedule(poolID, sourceID, profileID, 10, domain.OverlapSkip)
	baseSched.CronExpression = "0 9 * * *"
	baseSched.Timezone = "UTC"
	created, rev1, err := h.svc.CreateSchedule(ctx, MutateOptions{IdempotencyKey: "create-put-recompute"}, baseSched)
	if err != nil || created.NextRunAt == nil {
		t.Fatalf("CreateSchedule = %+v err=%v", created, err)
	}
	oldNext := *created.NextRunAt

	// Edit cron_expression while echoing back the existing next_run_at.
	editCron := created
	editCron.CronExpression = "30 14 * * *"
	etag1 := domain.ETag(rev1)
	updatedCron, rev2, err := h.svc.PutSchedule(ctx, created.ID, MutateOptions{
		Precondition: Precondition{IfMatch: &etag1},
	}, editCron)
	if err != nil || updatedCron.NextRunAt == nil {
		t.Fatalf("PutSchedule(cron) = %+v err=%v", updatedCron, err)
	}
	if updatedCron.NextRunAt.Equal(oldNext) {
		t.Fatalf("PutSchedule(cron) retained stale next_run_at %v", oldNext)
	}
	if updatedCron.NextRunAt.UTC().Hour() != 14 || updatedCron.NextRunAt.UTC().Minute() != 30 {
		t.Fatalf("PutSchedule(cron) next_run_at = %v, want 14:30 UTC", updatedCron.NextRunAt)
	}

	// Edit timezone while echoing back updatedCron.NextRunAt.
	editTZ := updatedCron
	editTZ.Timezone = "America/New_York"
	etag2 := domain.ETag(rev2)
	updatedTZ, _, err := h.svc.PutSchedule(ctx, created.ID, MutateOptions{
		Precondition: Precondition{IfMatch: &etag2},
	}, editTZ)
	if err != nil || updatedTZ.NextRunAt == nil {
		t.Fatalf("PutSchedule(tz) = %+v err=%v", updatedTZ, err)
	}
	if updatedTZ.NextRunAt.Equal(*updatedCron.NextRunAt) {
		t.Fatalf("PutSchedule(tz) retained stale UTC next_run_at %v", updatedCron.NextRunAt)
	}
}

func TestCreateScheduleRollsBackWhenDueIndexSyncFails(t *testing.T) {
	var auxWrap *failScheduleDueIndexAux
	h := newTestControlHarness(t, func(_ *Config, deps *Dependencies) {
		auxWrap = &failScheduleDueIndexAux{AuxStore: deps.Aux}
		deps.Aux = auxWrap
	})
	ctx := context.Background()
	poolID, sourceID, profileID := seedSchedulePrereqs(t, h, 100)

	auxWrap.syncErr = errors.New("injected valkey due-index failure")
	_, _, err := h.svc.CreateSchedule(ctx, MutateOptions{IdempotencyKey: "create-due-sync-fail"}, makeTestSchedule(poolID, sourceID, profileID, 10, domain.OverlapSkip))
	if err == nil {
		t.Fatal("expected CreateSchedule error when due-index sync fails")
	}

	// Verify no orphaned schedule was left behind in the entity store.
	page, err := h.svc.ListSchedules(ctx, "", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 0 {
		t.Fatalf("expected rolled-back schedule list to be empty, got %d items", len(page.Items))
	}
}
