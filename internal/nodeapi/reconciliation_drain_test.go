package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func newDrainReconcileHarness(now time.Time) (*Service, *mapEntityStore, *preemptionTestEntityStore, *noopOutbox, *[]string) {
	base := &mapEntityStore{items: map[string]struct {
		raw json.RawMessage
		rev int64
	}{}}
	store := &preemptionTestEntityStore{
		EntityStore: base,
		preempts:    map[string]redisstore.PreemptionRecord{},
		completed:   map[string]redisstore.JobBacklogState{},
		frontFlags:  map[string]bool{},
	}
	outbox := &noopOutbox{}
	var wokenPools []string
	svc := &Service{
		cfg: Config{EventShardCount: 4},
		deps: Dependencies{
			Entities: store,
			Outbox:   outbox,
			Clock:    fixedNodeClock{now: now},
			OnPoolCapacityWake: func(_ context.Context, poolID string) {
				wokenPools = append(wokenPools, poolID)
			},
		},
	}
	svc.initCollaborators()
	return svc, base, store, outbox, &wokenPools
}

func seedCanonicalDrainJob(t *testing.T, base *mapEntityStore, now time.Time, poolID, jobID string, state domain.JobState) {
	t.Helper()
	job := domain.Job{
		ID:             jobID,
		SchemaVersion:  domain.SchemaV1,
		Revision:       1,
		CreatedAt:      now,
		UpdatedAt:      now,
		TenantID:       "tenant-drain",
		PoolID:         poolID,
		SourceID:       domain.DeterministicEntityID(domain.KindSource, "src-drain"),
		ProfileID:      domain.DeterministicEntityID(domain.KindExecutionProfile, "prf-drain"),
		Priority:       10,
		TrustTier:      "trusted",
		HandoffMode:    domain.HandoffJITEphemeral,
		EstimatedUnits: 1,
		IdempotencyKey: "idem-" + jobID,
		State:          state,
	}
	raw, err := json.Marshal(job)
	if err != nil {
		t.Fatalf("marshal job: %v", err)
	}
	if err := base.Create(t.Context(), domain.KindJob, raw); err != nil {
		t.Fatalf("create job: %v", err)
	}
}

func loadDrainCanonicalJob(t *testing.T, base *mapEntityStore, jobID string) domain.Job {
	t.Helper()
	raw, _, err := base.Load(t.Context(), domain.KindJob, jobID)
	if err != nil {
		t.Fatalf("load job: %v", err)
	}
	var job domain.Job
	if err := json.Unmarshal(raw, &job); err != nil {
		t.Fatalf("unmarshal job: %v", err)
	}
	return job
}

func TestReconcileDrainEvictedJobRequeuesAtFrontOfTier(t *testing.T) {
	t.Parallel()
	now := time.Unix(1_700_000_000, 0).UTC()
	for _, startState := range []domain.JobState{domain.JobRunning, domain.JobDispatching, domain.JobReconciling} {
		t.Run(string(startState), func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			svc, base, store, outbox, wokenPools := newDrainReconcileHarness(now)
			poolID := domain.DeterministicEntityID(domain.KindPool, "pool-drain-"+string(startState))
			sysID := domain.DeterministicEntityID(domain.KindSystem, "sys-drain-"+string(startState))
			jobID := domain.DeterministicEntityID(domain.KindJob, "job-drain-"+string(startState))
			attID := domain.DeterministicEntityID(domain.KindAttempt, "att-drain-"+string(startState))
			seedCanonicalDrainJob(t, base, now, poolID, jobID, startState)

			outcome := domain.OutcomeClassEvicted
			measured := int64(0)
			att := Attempt{
				ID:            attID,
				PoolID:        poolID,
				JobID:         jobID,
				SystemID:      sysID,
				State:         domain.AttemptCancelled,
				OutcomeClass:  &outcome,
				MeasuredUsage: &measured,
			}
			if err := svc.reconcileTerminalAttempt(ctx, att); err != nil {
				t.Fatalf("reconcileTerminalAttempt: %v", err)
			}

			after := loadDrainCanonicalJob(t, base, jobID)
			if after.State != domain.JobQueued {
				t.Fatalf("job state=%q; want queued", after.State)
			}
			if len(store.enqueued) != 1 || store.enqueued[0] != jobID || !store.frontFlags[jobID] {
				t.Fatalf("enqueued=%v front=%v; want [%s] at front", store.enqueued, store.frontFlags, jobID)
			}
			if len(*wokenPools) == 0 || (*wokenPools)[0] != poolID {
				t.Fatalf("wokenPools=%v; want %s", *wokenPools, poolID)
			}
			found := false
			for _, ev := range outbox.events {
				if ev.Type == "job.drain.requeued" {
					found = true
				}
			}
			if !found {
				t.Fatalf("expected job.drain.requeued event, got %+v", outbox.events)
			}
		})
	}
}

func TestReconcileDrainEvictedPreservesUserCancellationPrecedence(t *testing.T) {
	t.Parallel()
	now := time.Unix(1_700_000_000, 0).UTC()

	t.Run("canonical_job_already_cancelled", func(t *testing.T) {
		t.Parallel()
		ctx := t.Context()
		svc, base, store, outbox, _ := newDrainReconcileHarness(now)
		poolID := domain.DeterministicEntityID(domain.KindPool, "pool-cancel-1")
		sysID := domain.DeterministicEntityID(domain.KindSystem, "sys-cancel-1")
		jobID := domain.DeterministicEntityID(domain.KindJob, "job-cancel-1")
		attID := domain.DeterministicEntityID(domain.KindAttempt, "att-cancel-1")
		seedCanonicalDrainJob(t, base, now, poolID, jobID, domain.JobCancelled)

		outcome := domain.OutcomeClassEvicted
		measured := int64(0)
		att := Attempt{
			ID:            attID,
			PoolID:        poolID,
			JobID:         jobID,
			SystemID:      sysID,
			State:         domain.AttemptCancelled,
			OutcomeClass:  &outcome,
			MeasuredUsage: &measured,
		}
		if err := svc.reconcileTerminalAttempt(ctx, att); err != nil {
			t.Fatalf("reconcileTerminalAttempt: %v", err)
		}
		if after := loadDrainCanonicalJob(t, base, jobID); after.State != domain.JobCancelled {
			t.Fatalf("job state=%q; want cancelled", after.State)
		}
		if len(store.enqueued) != 0 {
			t.Fatalf("user-cancelled job must not be requeued: enqueued=%v", store.enqueued)
		}
		for _, ev := range outbox.events {
			if ev.Type == "job.drain.requeued" {
				t.Fatalf("unexpected job.drain.requeued event for user-cancelled job: %+v", ev)
			}
		}
	})

	t.Run("attempt_has_cancel_requested_flag", func(t *testing.T) {
		t.Parallel()
		ctx := t.Context()
		svc, base, store, _, _ := newDrainReconcileHarness(now)
		poolID := domain.DeterministicEntityID(domain.KindPool, "pool-cancel-2")
		sysID := domain.DeterministicEntityID(domain.KindSystem, "sys-cancel-2")
		jobID := domain.DeterministicEntityID(domain.KindJob, "job-cancel-2")
		attID := domain.DeterministicEntityID(domain.KindAttempt, "att-cancel-2")
		seedCanonicalDrainJob(t, base, now, poolID, jobID, domain.JobRunning)

		outcome := domain.OutcomeClassEvicted
		measured := int64(0)
		att := Attempt{
			cancelRequested: true,
			ID:              attID,
			PoolID:          poolID,
			JobID:           jobID,
			SystemID:        sysID,
			State:           domain.AttemptCancelled,
			OutcomeClass:    &outcome,
			MeasuredUsage:   &measured,
		}
		if err := svc.reconcileTerminalAttempt(ctx, att); err != nil {
			t.Fatalf("reconcileTerminalAttempt: %v", err)
		}
		if after := loadDrainCanonicalJob(t, base, jobID); after.State != domain.JobCancelled {
			t.Fatalf("job state=%q; want cancelled", after.State)
		}
		if len(store.enqueued) != 0 {
			t.Fatalf("cancel_requested attempt must not be requeued: enqueued=%v", store.enqueued)
		}
	})

	t.Run("legacy_outcome_cancelled_stays_terminal_cancelled", func(t *testing.T) {
		t.Parallel()
		ctx := t.Context()
		svc, base, store, _, _ := newDrainReconcileHarness(now)
		poolID := domain.DeterministicEntityID(domain.KindPool, "pool-legacy")
		sysID := domain.DeterministicEntityID(domain.KindSystem, "sys-legacy")
		jobID := domain.DeterministicEntityID(domain.KindJob, "job-legacy")
		attID := domain.DeterministicEntityID(domain.KindAttempt, "att-legacy")
		seedCanonicalDrainJob(t, base, now, poolID, jobID, domain.JobRunning)

		outcome := domain.OutcomeClassCancelled
		measured := int64(0)
		att := Attempt{
			ID:            attID,
			PoolID:        poolID,
			JobID:         jobID,
			SystemID:      sysID,
			State:         domain.AttemptCancelled,
			OutcomeClass:  &outcome,
			MeasuredUsage: &measured,
		}
		if err := svc.reconcileTerminalAttempt(ctx, att); err != nil {
			t.Fatalf("reconcileTerminalAttempt: %v", err)
		}
		if after := loadDrainCanonicalJob(t, base, jobID); after.State != domain.JobCancelled {
			t.Fatalf("legacy cancelled job state=%q; want cancelled", after.State)
		}
		if len(store.enqueued) != 0 {
			t.Fatalf("legacy cancelled job must not be requeued: enqueued=%v", store.enqueued)
		}
	})
}

type flakyDrainOutbox struct {
	noopOutbox
	failEventType string
	failedOnce    bool
}

func (f *flakyDrainOutbox) Append(ctx context.Context, ev domain.Event) error {
	if ev.Type == f.failEventType && !f.failedOnce {
		f.failedOnce = true
		return errors.New("injected outbox failure")
	}
	return f.noopOutbox.Append(ctx, ev)
}

func TestReconcileDrainEvictedPropagatesOutboxErrorAndRecovers(t *testing.T) {
	t.Parallel()
	now := time.Unix(1_700_000_000, 0).UTC()
	ctx := t.Context()
	svc, base, _, _, _ := newDrainReconcileHarness(now)
	flaky := &flakyDrainOutbox{failEventType: "job.drain.requeued"}
	svc.deps.Outbox = flaky

	poolID := domain.DeterministicEntityID(domain.KindPool, "pool-drain-outbox")
	sysID := domain.DeterministicEntityID(domain.KindSystem, "sys-drain-outbox")
	jobID := domain.DeterministicEntityID(domain.KindJob, "job-drain-outbox")
	attID := domain.DeterministicEntityID(domain.KindAttempt, "att-drain-outbox")
	seedCanonicalDrainJob(t, base, now, poolID, jobID, domain.JobRunning)

	outcome := domain.OutcomeClassEvicted
	measured := int64(0)
	att := Attempt{
		ID:            attID,
		PoolID:        poolID,
		JobID:         jobID,
		SystemID:      sysID,
		State:         domain.AttemptCancelled,
		OutcomeClass:  &outcome,
		MeasuredUsage: &measured,
	}
	if err := svc.reconcileTerminalAttempt(ctx, att); err == nil {
		t.Fatal("expected error when Outbox.Append fails for job.drain.requeued")
	}
	if err := svc.reconcileTerminalAttempt(ctx, att); err != nil {
		t.Fatalf("retry reconcileTerminalAttempt: %v", err)
	}
	found := false
	for _, ev := range flaky.events {
		if ev.Type == "job.drain.requeued" {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected job.drain.requeued after retry, got %+v", flaky.events)
	}
}
