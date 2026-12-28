package nodeapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func TestReconcileCanonicalJobWakesParkedBufferOneSchedule(t *testing.T) {
	cases := []struct {
		name     string
		attState domain.AttemptState
		claimed  bool
	}{
		{name: "succeeded", attState: domain.AttemptSucceeded, claimed: true},
		{name: "failed", attState: domain.AttemptFailed, claimed: true},
		{name: "cancelled", attState: domain.AttemptCancelled, claimed: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newNodeTestEnv(t)
			ctx := t.Context()
			poolID := createLifecyclePool(t, env)
			sysID := env.createSystemInPool(t, domain.SystemOnline, poolID)
			jobID, attemptID, _ := createLifecycleCanonicalPair(t, env, poolID, sysID)

			now := env.clock.Now().UTC()
			bufAt := now.Add(-2 * time.Minute)
			nextAt := now.Add(58 * time.Minute)
			schedID, err := env.ids.NewEntityID(domain.KindSchedule)
			if err != nil {
				t.Fatal(err)
			}
			sched := domain.Schedule{
				Envelope:            domain.Envelope{ID: schedID, Revision: 1, SchemaVersion: domain.SchemaV1},
				OverlapPolicy:       domain.OverlapBufferOne,
				LastJobID:           &jobID,
				BufferedScheduledAt: &bufAt,
				NextRunAt:           &nextAt,
			}
			rawSched, err := json.Marshal(sched)
			if err != nil {
				t.Fatal(err)
			}
			if err := env.entities.Create(ctx, domain.KindSchedule, rawSched); err != nil {
				t.Fatal(err)
			}
			if err := env.entities.ParkScheduleBufferedWait(ctx, schedID, jobID); err != nil {
				t.Fatal(err)
			}
			if due, err := env.entities.ListDueScheduleIDs(ctx, now, 10); err != nil || len(due) != 0 {
				t.Fatalf("expected schedule parked before reconciliation, got %v err=%v", due, err)
			}

			att := Attempt{ID: attemptID, JobID: jobID, State: tc.attState}
			if tc.claimed {
				att.claimedAtMs = now.Add(-time.Minute).UnixMilli()
			}
			if err := env.svc.reconcileCanonicalJob(ctx, att); err != nil {
				t.Fatalf("reconcileCanonicalJob(%s): %v", tc.attState, err)
			}

			due, err := env.entities.ListDueScheduleIDs(ctx, now, 10)
			if err != nil || !slices.Equal(due, []string{schedID}) {
				t.Fatalf("due after nodeapi terminal reconciliation = %v err=%v, want [%s]", due, err, schedID)
			}
			waiting, _, err := env.entities.ScanBufferedWaitScheduleIDs(ctx, "", 10)
			if err != nil || len(waiting) != 0 {
				t.Fatalf("waiting after wake = %v err=%v, want empty", waiting, err)
			}
		})
	}
}

func TestReconcileCanonicalJobLifecycleWakesParkedScheduleWhenAlreadyTerminal(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := t.Context()
	poolID := createLifecyclePool(t, env)
	sysID := env.createSystemInPool(t, domain.SystemOnline, poolID)
	jobID, attemptID, _ := createLifecycleCanonicalPair(t, env, poolID, sysID)

	// Mark canonical job terminal directly.
	raw, rev, err := env.entities.Load(ctx, domain.KindJob, jobID)
	if err != nil {
		t.Fatal(err)
	}
	var job domain.Job
	if err := json.Unmarshal(raw, &job); err != nil {
		t.Fatal(err)
	}
	job.State = domain.JobSucceeded
	job.Revision = rev + 1
	updated, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := env.entities.Save(ctx, domain.KindJob, updated, rev); err != nil {
		t.Fatal(err)
	}

	now := env.clock.Now().UTC()
	bufAt := now.Add(-time.Minute)
	nextAt := now.Add(59 * time.Minute)
	schedID, err := env.ids.NewEntityID(domain.KindSchedule)
	if err != nil {
		t.Fatal(err)
	}
	sched := domain.Schedule{
		Envelope:            domain.Envelope{ID: schedID, Revision: 1, SchemaVersion: domain.SchemaV1},
		OverlapPolicy:       domain.OverlapBufferOne,
		LastJobID:           &jobID,
		BufferedScheduledAt: &bufAt,
		NextRunAt:           &nextAt,
	}
	rawSched, err := json.Marshal(sched)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindSchedule, rawSched); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.ParkScheduleBufferedWait(ctx, schedID, jobID); err != nil {
		t.Fatal(err)
	}

	if err := env.svc.reconcileCanonicalJobLifecycle(ctx, Attempt{ID: attemptID, JobID: jobID, State: domain.AttemptRunning}); err != nil {
		t.Fatalf("reconcileCanonicalJobLifecycle: %v", err)
	}
	due, err := env.entities.ListDueScheduleIDs(ctx, now, 10)
	if err != nil || !slices.Equal(due, []string{schedID}) {
		t.Fatalf("due after lifecycle reconciliation = %v err=%v, want [%s]", due, err, schedID)
	}
}

type failingWakeEntityStore struct {
	*redisstore.EntityStore
	wakeErr error
}

func (f *failingWakeEntityStore) WakeSchedulesForJob(_ context.Context, _ string) (int, error) {
	return 0, f.wakeErr
}

func TestReconcileCanonicalJobBestEffortWakeOnError(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := t.Context()
	poolID := createLifecyclePool(t, env)
	sysID := env.createSystemInPool(t, domain.SystemOnline, poolID)
	jobID, attemptID, _ := createLifecycleCanonicalPair(t, env, poolID, sysID)

	var logBuf bytes.Buffer
	env.svc.cfg.Logger = slog.New(slog.NewJSONHandler(&logBuf, nil))
	env.svc.deps.Entities = &failingWakeEntityStore{
		EntityStore: env.entities,
		wakeErr:     errors.New("transient wake failure"),
	}

	now := env.clock.Now().UTC()
	att := Attempt{
		ID:          attemptID,
		JobID:       jobID,
		State:       domain.AttemptSucceeded,
		claimedAtMs: now.Add(-time.Minute).UnixMilli(),
	}
	if err := env.svc.reconcileCanonicalJob(ctx, att); err != nil {
		t.Fatalf("reconcileCanonicalJob returned error on post-save wake failure: %v", err)
	}

	raw, _, err := env.entities.Load(ctx, domain.KindJob, jobID)
	if err != nil {
		t.Fatal(err)
	}
	var job domain.Job
	if err := json.Unmarshal(raw, &job); err != nil {
		t.Fatal(err)
	}
	if job.State != domain.JobSucceeded {
		t.Fatalf("canonical job state = %q, want %q", job.State, domain.JobSucceeded)
	}
	if !strings.Contains(logBuf.String(), "wake buffered schedules deferred") {
		t.Fatalf("expected deferred wake warning log, got %q", logBuf.String())
	}
}
