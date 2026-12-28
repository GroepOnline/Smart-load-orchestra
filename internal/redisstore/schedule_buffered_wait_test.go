package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestScheduleBufferedWaitIndexSameSlotParkWakeAndClear(t *testing.T) {
	schedID := "sch_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	jobID := "job_01ARZ3NDEKTSV4RRFFQ69G5FA1"
	entKey, err := EntitySlotKey(domain.KindSchedule, schedID)
	if err != nil {
		t.Fatal(err)
	}
	idxKey, err := EntityIndexKey(domain.KindSchedule)
	if err != nil {
		t.Fatal(err)
	}
	jobWaitKey, err := ScheduleBufferedWaitJobKey(jobID)
	if err != nil {
		t.Fatal(err)
	}
	if err := AssertSameSlot([]string{
		entKey,
		idxKey,
		ScheduleDueIndexKey(),
		ScheduleBufferedWaitIndexKey(),
		ScheduleBufferedWaitMetaKey(),
		jobWaitKey,
	}); err != nil {
		t.Fatalf("buffered wait keys cross slots: %v", err)
	}

	env := newControlTestEnv(t, 16)
	ctx := context.Background()
	now := time.Date(2026, 5, 10, 12, 0, 0, 0, time.UTC)
	bufAt := now.Add(-3 * time.Minute)
	nextAt := now.Add(57 * time.Minute)

	sched := domain.Schedule{
		Envelope:            domain.Envelope{ID: schedID, Revision: 1, SchemaVersion: domain.SchemaV1},
		OverlapPolicy:       domain.OverlapBufferOne,
		LastJobID:           &jobID,
		BufferedScheduledAt: &bufAt,
		NextRunAt:           &nextAt,
	}
	raw, err := json.Marshal(sched)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindSchedule, raw); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.SyncScheduleDueIndex(ctx, schedID, sched.DueAt(), false); err != nil {
		t.Fatal(err)
	}

	// Park removes from due index and records in buffered-wait set + job reverse index.
	if err := env.entities.ParkScheduleBufferedWait(ctx, schedID, jobID); err != nil {
		t.Fatal(err)
	}
	due, err := env.entities.ListDueScheduleIDs(ctx, now, 10)
	if err != nil || len(due) != 0 {
		t.Fatalf("expected parked schedule removed from due index, got %v err=%v", due, err)
	}
	waiting, nextCur, err := env.entities.ScanBufferedWaitScheduleIDs(ctx, "", 10)
	if err != nil || nextCur != "" || !slices.Equal(waiting, []string{schedID}) {
		t.Fatalf("ScanBufferedWaitScheduleIDs = %v %q err=%v", waiting, nextCur, err)
	}

	// Wake re-inserts into due index at preserved BufferedScheduledAt and clears wait set.
	woken, err := env.entities.WakeSchedulesForJob(ctx, jobID)
	if err != nil || woken != 1 {
		t.Fatalf("WakeSchedulesForJob = %d err=%v, want 1", woken, err)
	}
	dueAfterWake, err := env.entities.ListDueScheduleIDs(ctx, now, 10)
	if err != nil || !slices.Equal(dueAfterWake, []string{schedID}) {
		t.Fatalf("dueAfterWake = %v err=%v, want [%s]", dueAfterWake, err, schedID)
	}
	waitingAfterWake, _, err := env.entities.ScanBufferedWaitScheduleIDs(ctx, "", 10)
	if err != nil || len(waitingAfterWake) != 0 {
		t.Fatalf("waitingAfterWake = %v err=%v, want empty", waitingAfterWake, err)
	}

	// Re-park and clear directly (pause/delete lifecycle).
	if err := env.entities.ParkScheduleBufferedWait(ctx, schedID, jobID); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.ClearScheduleBufferedWait(ctx, schedID); err != nil {
		t.Fatal(err)
	}
	waitingAfterClear, _, err := env.entities.ScanBufferedWaitScheduleIDs(ctx, "", 10)
	if err != nil || len(waitingAfterClear) != 0 {
		t.Fatalf("waitingAfterClear = %v err=%v, want empty", waitingAfterClear, err)
	}
	if woken2, err := env.entities.WakeSchedulesForJob(ctx, jobID); err != nil || woken2 != 0 {
		t.Fatalf("WakeSchedulesForJob after clear = %d err=%v, want 0", woken2, err)
	}

	// Input validation.
	if err := env.entities.ParkScheduleBufferedWait(ctx, "", jobID); !errors.Is(err, ErrBadInput) {
		t.Fatalf("Park empty scheduleID: got %v, want ErrBadInput", err)
	}
	if err := env.entities.ParkScheduleBufferedWait(ctx, schedID, ""); !errors.Is(err, ErrBadInput) {
		t.Fatalf("Park empty jobID: got %v, want ErrBadInput", err)
	}
	if err := env.entities.ClearScheduleBufferedWait(ctx, ""); !errors.Is(err, ErrBadInput) {
		t.Fatalf("Clear empty scheduleID: got %v, want ErrBadInput", err)
	}
	if _, err := env.entities.WakeSchedulesForJob(ctx, ""); !errors.Is(err, ErrBadInput) {
		t.Fatalf("Wake empty jobID: got %v, want ErrBadInput", err)
	}
	if _, _, err := env.entities.ScanBufferedWaitScheduleIDs(ctx, "bad{cursor}", 10); !errors.Is(err, ErrBadInput) {
		t.Fatalf("Scan bad cursor: got %v, want ErrBadInput", err)
	}
}

func TestScheduleBufferedWaitEdgeCasesAndPagination(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()
	now := time.Date(2026, 5, 10, 12, 0, 0, 0, time.UTC)
	bufAt := now.Add(-2 * time.Minute)
	nextAt := now.Add(58 * time.Minute)

	schedID1 := "sch_01ARZ3NDEKTSV4RRFFQ69G5FD1"
	schedID2 := "sch_01ARZ3NDEKTSV4RRFFQ69G5FD2"
	schedMissing := "sch_01ARZ3NDEKTSV4RRFFQ69G5FD3"
	jobID1 := "job_01ARZ3NDEKTSV4RRFFQ69G5FD1"
	jobID2 := "job_01ARZ3NDEKTSV4RRFFQ69G5FD2"

	// Create sched1 waiting on jobID2, and park it first on jobID1 then re-park on jobID2.
	s1 := domain.Schedule{
		Envelope:            domain.Envelope{ID: schedID1, Revision: 1, SchemaVersion: domain.SchemaV1},
		OverlapPolicy:       domain.OverlapBufferOne,
		LastJobID:           &jobID2,
		BufferedScheduledAt: &bufAt,
		NextRunAt:           &nextAt,
	}
	raw1, err := json.Marshal(s1)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindSchedule, raw1); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.ParkScheduleBufferedWait(ctx, schedID1, jobID1); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.ParkScheduleBufferedWait(ctx, schedID1, jobID2); err != nil {
		t.Fatal(err)
	}
	// Old jobID1 reverse index should be empty now.
	if woken, err := env.entities.WakeSchedulesForJob(ctx, jobID1); err != nil || woken != 0 {
		t.Fatalf("Wake old jobID1 = %d err=%v, want 0", woken, err)
	}

	// Create sched2 paused and park it + missing schedule on jobID1.
	s2 := domain.Schedule{
		Envelope:      domain.Envelope{ID: schedID2, Revision: 1, SchemaVersion: domain.SchemaV1},
		OverlapPolicy: domain.OverlapBufferOne,
		Paused:        true,
	}
	raw2, err := json.Marshal(s2)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindSchedule, raw2); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.ParkScheduleBufferedWait(ctx, schedID2, jobID1); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.ParkScheduleBufferedWait(ctx, schedMissing, jobID1); err != nil {
		t.Fatal(err)
	}

	// Paginated scan over all 3 parked schedules.
	page1, cur1, err := env.entities.ScanBufferedWaitScheduleIDs(ctx, "", 2)
	if err != nil || len(page1) != 2 || cur1 == "" {
		t.Fatalf("page1 = %v cur=%q err=%v", page1, cur1, err)
	}
	page2, cur2, err := env.entities.ScanBufferedWaitScheduleIDs(ctx, cur1, 2)
	if err != nil || len(page2) != 1 || cur2 != "" {
		t.Fatalf("page2 = %v cur=%q err=%v", page2, cur2, err)
	}

	// Waking jobID1 cleans up paused sched2 and missing schedMissing without adding them to idx:due.
	if woken, err := env.entities.WakeSchedulesForJob(ctx, jobID1); err != nil || woken != 0 {
		t.Fatalf("Wake jobID1 (paused+missing) = %d err=%v, want 0", woken, err)
	}
	// If sched1's LastJobID is jobID2, waking a stale jobID1 reverse entry leaves sched1 waiting on jobID2.
	if !scheduleWaitingOnDifferentJob(s1, jobID1) {
		t.Fatal("expected scheduleWaitingOnDifferentJob to be true")
	}
	if scheduleWaitingOnDifferentJob(s1, jobID2) {
		t.Fatal("expected scheduleWaitingOnDifferentJob to be false for matching jobID2")
	}
}

func TestWakeOneBufferedScheduleNilDueAtRemainsInWaitIndex(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()
	schedID := "sch_01ARZ3NDEKTSV4RRFFQ69G5FE1"
	jobID := "job_01ARZ3NDEKTSV4RRFFQ69G5FE1"

	sched := domain.Schedule{
		Envelope:      domain.Envelope{ID: schedID, Revision: 1, SchemaVersion: domain.SchemaV1},
		OverlapPolicy: domain.OverlapBufferOne,
		LastJobID:     &jobID,
		Paused:        false,
	}
	raw, err := json.Marshal(sched)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindSchedule, raw); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.ParkScheduleBufferedWait(ctx, schedID, jobID); err != nil {
		t.Fatal(err)
	}

	woken, err := env.entities.WakeSchedulesForJob(ctx, jobID)
	if err != nil || woken != 0 {
		t.Fatalf("WakeSchedulesForJob(nil DueAt) = %d err=%v, want 0 nil", woken, err)
	}
	waiting, _, err := env.entities.ScanBufferedWaitScheduleIDs(ctx, "", 10)
	if err != nil || !slices.Equal(waiting, []string{schedID}) {
		t.Fatalf("waiting after nil-DueAt wake = %v err=%v, want [%s]", waiting, err, schedID)
	}
	c, err := env.entities.pin.Cmdable(ctx, ScheduleBufferedWaitMetaKey())
	if err != nil {
		t.Fatal(err)
	}
	metaVal, err := c.HGet(ctx, ScheduleBufferedWaitMetaKey(), schedID).Result()
	if err != nil || metaVal != jobID {
		t.Fatalf("buffered wait meta[%s] = %q err=%v, want %q", schedID, metaVal, err, jobID)
	}
}

func TestLoadSourcesBatch(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()
	id1 := "src_01ARZ3NDEKTSV4RRFFQ69G5FC1"
	idMissing := "src_01ARZ3NDEKTSV4RRFFQ69G5FC2"
	if err := env.entities.Create(ctx, domain.KindSource, json.RawMessage(`{"id":"`+id1+`"}`)); err != nil {
		t.Fatal(err)
	}
	loaded, err := env.entities.LoadSourcesBatch(ctx, []string{id1, idMissing})
	if err != nil {
		t.Fatal(err)
	}
	if len(loaded) != 2 || !loaded[0].Found || loaded[1].Found {
		t.Fatalf("unexpected source batch result: %+v", loaded)
	}
}
