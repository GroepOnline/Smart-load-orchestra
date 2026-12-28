package control

import (
	"context"
	"errors"
	"testing"
	"time"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type scheduleActionStub struct {
	stubScheduleService
	triggerResult  controlsvc.ScheduleTriggerResult
	backfillResult controlsvc.ScheduleBackfillResult
	lastBackfill   controlsvc.ScheduleBackfillRequest
}

func (s *scheduleActionStub) TriggerSchedule(_ context.Context, id string, opts controlsvc.MutateOptions) (controlsvc.ScheduleTriggerResult, error) {
	s.lastID = id
	s.lastOpts = opts
	return s.triggerResult, s.err
}

func (s *scheduleActionStub) BackfillSchedule(_ context.Context, id string, opts controlsvc.MutateOptions, req controlsvc.ScheduleBackfillRequest) (controlsvc.ScheduleBackfillResult, error) {
	s.lastID = id
	s.lastOpts = opts
	s.lastBackfill = req
	return s.backfillResult, s.err
}

func TestScheduleTransportLifecycleActions(t *testing.T) {
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	tStart := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	tEnd := time.Date(2026, 6, 1, 0, 10, 0, 0, time.UTC)
	jobID := "job_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	stub := &scheduleActionStub{
		stubScheduleService: stubScheduleService{
			item: domain.Schedule{
				Envelope: domain.Envelope{ID: "sch_01ARZ3NDEKTSV4RRFFQ69G5FAV"},
				Paused:   true,
			},
			rev: 3,
		},
		triggerResult: controlsvc.ScheduleTriggerResult{
			ScheduleID:  "sch_01ARZ3NDEKTSV4RRFFQ69G5FAV",
			Outcome:     "fired",
			ScheduledAt: t0,
			JobID:       &jobID,
		},
		backfillResult: controlsvc.ScheduleBackfillResult{
			ScheduleID:   "sch_01ARZ3NDEKTSV4RRFFQ69G5FAV",
			StartAt:      tStart,
			EndAt:        tEnd,
			FiredCount:   1,
			SkippedCount: 1,
			JobIDs:       []string{jobID},
		},
	}
	adapter := NewScheduleTransport(stub, 20)
	ctx := context.Background()
	dry := false

	pauseRes, err := adapter.PauseSchedule(ctx, PauseScheduleRequestObject{
		Id: "sch_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		Params: PauseScheduleParams{
			IdempotencyKey: "idem-pause",
			IfMatch:        `"rev-2"`,
			DryRun:         &dry,
		},
	})
	if err != nil {
		t.Fatalf("PauseSchedule: %v", err)
	}
	paused, ok := pauseRes.(PauseSchedule200JSONResponse)
	if !ok {
		t.Fatalf("pause response type=%T", pauseRes)
	}
	if paused.Headers.ETag == nil || *paused.Headers.ETag != `"rev-3"` {
		t.Fatalf("pause etag=%v", paused.Headers.ETag)
	}
	if stub.lastOpts.IdempotencyKey != "idem-pause" || stub.lastOpts.Precondition.IfMatch == nil || *stub.lastOpts.Precondition.IfMatch != `"rev-2"` {
		t.Fatalf("pause opts=%+v", stub.lastOpts)
	}

	resumeRes, err := adapter.ResumeSchedule(ctx, ResumeScheduleRequestObject{
		Id: "sch_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		Params: ResumeScheduleParams{
			IdempotencyKey: "idem-resume",
			IfMatch:        `"rev-3"`,
		},
	})
	if err != nil {
		t.Fatalf("ResumeSchedule: %v", err)
	}
	resumed, ok := resumeRes.(ResumeSchedule200JSONResponse)
	if !ok || resumed.Headers.ETag == nil || *resumed.Headers.ETag != `"rev-3"` {
		t.Fatalf("resume response=%#v", resumeRes)
	}

	triggerRes, err := adapter.TriggerSchedule(ctx, TriggerScheduleRequestObject{
		Id: "sch_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		Params: TriggerScheduleParams{
			IdempotencyKey: "idem-trigger",
			IfMatch:        `"rev-3"`,
		},
	})
	if err != nil {
		t.Fatalf("TriggerSchedule: %v", err)
	}
	triggered, ok := triggerRes.(TriggerSchedule201JSONResponse)
	if !ok || triggered.ScheduleId != "sch_01ARZ3NDEKTSV4RRFFQ69G5FAV" || triggered.JobId == nil || *triggered.JobId != jobID {
		t.Fatalf("trigger response=%#v", triggerRes)
	}

	if _, err := adapter.BackfillSchedule(ctx, BackfillScheduleRequestObject{
		Id:     "sch_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		Params: BackfillScheduleParams{IdempotencyKey: "idem-bf", IfMatch: `"rev-3"`},
	}); err == nil {
		t.Fatal("expected error for nil backfill body")
	}

	override := ScheduleBackfillRequestOverlapPolicyALLOW
	backfillRes, err := adapter.BackfillSchedule(ctx, BackfillScheduleRequestObject{
		Id: "sch_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		Params: BackfillScheduleParams{
			IdempotencyKey: "idem-bf",
			IfMatch:        `"rev-3"`,
		},
		Body: &ScheduleBackfillRequest{
			StartAt:       tStart,
			EndAt:         tEnd,
			OverlapPolicy: &override,
		},
	})
	if err != nil {
		t.Fatalf("BackfillSchedule: %v", err)
	}
	bf, ok := backfillRes.(BackfillSchedule200JSONResponse)
	if !ok || bf.FiredCount != 1 || bf.SkippedCount != 1 || len(bf.JobIds) != 1 {
		t.Fatalf("backfill response=%#v", backfillRes)
	}
	if stub.lastBackfill.OverlapPolicy == nil || *stub.lastBackfill.OverlapPolicy != domain.OverlapAllow {
		t.Fatalf("backfill overlap policy=%v", stub.lastBackfill.OverlapPolicy)
	}

	stub.err = errors.New("boom")
	if _, err := adapter.PauseSchedule(ctx, PauseScheduleRequestObject{Id: "sch_1"}); err == nil {
		t.Fatal("expected error from PauseSchedule")
	}
	if _, err := adapter.ResumeSchedule(ctx, ResumeScheduleRequestObject{Id: "sch_1"}); err == nil {
		t.Fatal("expected error from ResumeSchedule")
	}
	if _, err := adapter.TriggerSchedule(ctx, TriggerScheduleRequestObject{Id: "sch_1"}); err == nil {
		t.Fatal("expected error from TriggerSchedule")
	}
	if _, err := adapter.BackfillSchedule(ctx, BackfillScheduleRequestObject{
		Id:   "sch_1",
		Body: &ScheduleBackfillRequest{StartAt: tStart, EndAt: tEnd},
	}); err == nil {
		t.Fatal("expected error from BackfillSchedule")
	}
}
