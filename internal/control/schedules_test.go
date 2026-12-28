package control

import (
	"context"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func seedSchedulePrereqs(t testing.TB, h *testControlHarness, cronPriorityCap int64) (poolID, sourceID, profileID string) {
	t.Helper()
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchShadow, domain.DedupeNone)
	pool, _, err := h.svc.CreatePool(ctx, MutateOptions{IdempotencyKey: "seed-pool-" + t.Name()}, domain.Pool{
		Name:  "sched-pool",
		Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
	})
	if err != nil {
		t.Fatal(err)
	}
	sec, _, err := h.svc.CreateSecretRef(ctx, MutateOptions{IdempotencyKey: "seed-sec-" + t.Name()}, domain.SecretRef{
		Provider:        domain.SecretVault,
		ExternalURI:     "vault://kv/data/sched",
		RotationVersion: 1,
		AllowedBindings: []string{"webhook"},
	})
	if err != nil {
		t.Fatal(err)
	}
	src, _, err := h.svc.CreateSource(ctx, MutateOptions{IdempotencyKey: "seed-src-" + t.Name()}, domain.Source{
		TrustTier:       "trusted",
		SecretRef:       sec.ID,
		CronPriorityCap: cronPriorityCap,
		LabelMapping:    map[string]string{},
	})
	if err != nil {
		t.Fatal(err)
	}
	prof, _, err := h.svc.CreateExecutionProfile(ctx, MutateOptions{IdempotencyKey: "seed-prf-" + t.Name()}, domain.ExecutionProfile{
		PreferredIsolationOrder: []string{"container"},
		SpecsByIsolation:        map[string]map[string]any{"container": {"image": "alpine"}},
		DefaultResources:        domain.Resources{CPUMillis: 1000, MemoryBytes: 1 << 20},
		TimeoutSec:              60,
		CachePolicy:             "none",
		AllowedSecretRefs:       []string{},
	})
	if err != nil {
		t.Fatal(err)
	}
	adtID, err := h.ids.NewEntityID(domain.KindAdapterType)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := h.svc.CreateSystem(ctx, MutateOptions{IdempotencyKey: "seed-sys-" + t.Name()}, domain.System{
		AdapterTypeID:      adtID,
		PoolID:             pool.ID,
		Tier:               1,
		Resources:          domain.Resources{CPUMillis: 4000, MemoryBytes: 4 << 30},
		SupportedIsolation: []string{"container"},
		HandoffModes:       []domain.HandoffMode{domain.HandoffJITEphemeral},
		Capabilities:       []string{},
		Labels:             []string{},
		TrustPolicy:        "trusted",
		MaxConcurrency:     4,
		Status:             domain.SystemOnline,
	}); err != nil {
		t.Fatal(err)
	}
	return pool.ID, src.ID, prof.ID
}

func makeTestSchedule(poolID, sourceID, profileID string, priority int64, policy domain.ScheduleOverlapPolicy) domain.Schedule {
	return domain.Schedule{
		Name:           "nightly-scan",
		CronExpression: "0 * * * *",
		Timezone:       "UTC",
		JobTemplate: domain.ScheduleJobTemplate{
			TenantID:       "tenant-a",
			PoolID:         poolID,
			SourceID:       sourceID,
			ProfileID:      profileID,
			Priority:       priority,
			TrustTier:      "trusted",
			HandoffMode:    domain.HandoffJITEphemeral,
			EstimatedUnits: 1,
		},
		Paused:           false,
		OverlapPolicy:    policy,
		CatchupWindowSec: 3600,
	}
}

func TestScheduleCRUDPauseResumeAndPriorityCap(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolID, sourceID, profileID := seedSchedulePrereqs(t, h, 50)

	// Priority exceeding Source.cron_priority_cap is rejected with 422.
	tooHigh := makeTestSchedule(poolID, sourceID, profileID, 80, domain.OverlapSkip)
	if _, _, err := h.svc.CreateSchedule(ctx, MutateOptions{IdempotencyKey: "create-high"}, tooHigh); err == nil {
		t.Fatal("expected cron_priority_cap rejection")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 422 {
		t.Fatalf("got %v, want 422", err)
	}

	// Valid create computes next_run_at and indexes in due ZSET.
	created, rev, err := h.svc.CreateSchedule(ctx, MutateOptions{IdempotencyKey: "create-ok"}, makeTestSchedule(poolID, sourceID, profileID, 25, domain.OverlapSkip))
	if err != nil || rev != 1 || created.NextRunAt == nil {
		t.Fatalf("CreateSchedule = %+v rev=%d err=%v", created, rev, err)
	}

	page, err := h.svc.ListSchedules(ctx, "", 10)
	if err != nil || len(page.Items) != 1 {
		t.Fatalf("ListSchedules = %+v err=%v", page, err)
	}

	// Pause removes from due index.
	etag1 := domain.ETag(rev)
	paused, rev2, err := h.svc.PauseSchedule(ctx, created.ID, MutateOptions{
		Precondition:   Precondition{IfMatch: &etag1},
		IdempotencyKey: "pause-1",
	})
	if err != nil || !paused.Paused || paused.NextRunAt != nil || rev2 != 2 {
		t.Fatalf("PauseSchedule = %+v rev=%d err=%v", paused, rev2, err)
	}
	if due, err := h.store.ListDueScheduleIDs(ctx, h.clock.Now().Add(24*time.Hour), 10); err != nil || len(due) != 0 {
		t.Fatalf("paused schedule still in due index: %v err=%v", due, err)
	}

	// Resume recomputes next_run_at and restores due index.
	etag2 := domain.ETag(rev2)
	resumed, rev3, err := h.svc.ResumeSchedule(ctx, created.ID, MutateOptions{
		Precondition:   Precondition{IfMatch: &etag2},
		IdempotencyKey: "resume-1",
	})
	if err != nil || resumed.Paused || resumed.NextRunAt == nil || rev3 != 3 {
		t.Fatalf("ResumeSchedule = %+v rev=%d err=%v", resumed, rev3, err)
	}

	// Delete removes from store and due index.
	etag3 := domain.ETag(rev3)
	if err := h.svc.DeleteSchedule(ctx, created.ID, MutateOptions{Precondition: Precondition{IfMatch: &etag3}}); err != nil {
		t.Fatalf("DeleteSchedule: %v", err)
	}
	if due, err := h.store.ListDueScheduleIDs(ctx, h.clock.Now().Add(24*time.Hour), 10); err != nil || len(due) != 0 {
		t.Fatalf("deleted schedule still in due index: %v err=%v", due, err)
	}
}

func TestScheduleOverlapPolicies(t *testing.T) {
	cases := []struct {
		name           string
		policy         domain.ScheduleOverlapPolicy
		wantSecondJobs int
		wantFirstState domain.JobState
		wantBuffered   bool
	}{
		{"SKIP", domain.OverlapSkip, 1, domain.JobQueued, false},
		{"ALLOW", domain.OverlapAllow, 2, domain.JobQueued, false},
		{"CANCEL_OTHER", domain.OverlapCancelOther, 2, domain.JobCancelled, false},
		{"BUFFER_ONE", domain.OverlapBufferOne, 1, domain.JobQueued, true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newTestControlHarness(t)
			ctx := context.Background()
			poolID, sourceID, profileID := seedSchedulePrereqs(t, h, 100)

			sched, _, err := h.svc.CreateSchedule(ctx, MutateOptions{IdempotencyKey: "create-" + tc.name}, makeTestSchedule(poolID, sourceID, profileID, 10, tc.policy))
			if err != nil {
				t.Fatal(err)
			}

			// First tick: advance clock to next_run_at and fire.
			h.clock.Advance(sched.NextRunAt.Sub(h.clock.Now()))
			rep1, err := h.svc.RunScheduleTick(ctx, 10)
			if err != nil || rep1.Admitted != 1 {
				t.Fatalf("first tick = %+v err=%v", rep1, err)
			}
			after1, _, err := h.svc.GetSchedule(ctx, sched.ID)
			if err != nil || after1.LastJobID == nil {
				t.Fatalf("after first tick: %+v err=%v", after1, err)
			}
			firstJobID := *after1.LastJobID

			// Second tick while first job is still queued (active).
			h.clock.Advance(after1.NextRunAt.Sub(h.clock.Now()))
			rep2, err := h.svc.RunScheduleTick(ctx, 10)
			if err != nil {
				t.Fatalf("second tick err=%v", err)
			}

			jobs, err := h.svc.ListJobs(ctx, JobListFilter{}, "", 10)
			if err != nil {
				t.Fatal(err)
			}
			if len(jobs.Items) != tc.wantSecondJobs {
				t.Fatalf("jobs count = %d, want %d (rep2=%+v)", len(jobs.Items), tc.wantSecondJobs, rep2)
			}
			firstJob, _, err := h.svc.GetJob(ctx, firstJobID)
			if err != nil {
				t.Fatal(err)
			}
			if firstJob.State != tc.wantFirstState {
				t.Fatalf("first job state = %s, want %s", firstJob.State, tc.wantFirstState)
			}

			after2, _, err := h.svc.GetSchedule(ctx, sched.ID)
			if err != nil {
				t.Fatal(err)
			}
			if (after2.BufferedScheduledAt != nil) != tc.wantBuffered {
				t.Fatalf("buffered=%v, want %v", after2.BufferedScheduledAt, tc.wantBuffered)
			}

			// For BUFFER_ONE: complete first job, then next tick fires the buffered run immediately.
			if tc.wantBuffered {
				firstJob.State = domain.JobSucceeded
				etag := domain.ETag(firstJob.Revision)
				if _, _, err := h.svc.PutJob(ctx, firstJob.ID, MutateOptions{Precondition: Precondition{IfMatch: &etag}}, firstJob); err != nil {
					t.Fatal(err)
				}
				rep3, err := h.svc.RunScheduleTick(ctx, 10)
				if err != nil || rep3.Admitted != 1 {
					t.Fatalf("buffered release tick = %+v err=%v", rep3, err)
				}
				after3, _, err := h.svc.GetSchedule(ctx, sched.ID)
				if err != nil || after3.BufferedScheduledAt != nil {
					t.Fatalf("expected buffered_scheduled_at cleared: %+v err=%v", after3, err)
				}
			}
		})
	}
}

func TestScheduleTriggerAndBoundedBackfill(t *testing.T) {
	h := newTestControlHarness(t, func(cfg *Config, _ *Dependencies) {
		cfg.ScheduleBackfillMaxFires = 3
	})
	ctx := context.Background()
	poolID, sourceID, profileID := seedSchedulePrereqs(t, h, 100)

	sched, rev, err := h.svc.CreateSchedule(ctx, MutateOptions{IdempotencyKey: "create-bf"}, makeTestSchedule(poolID, sourceID, profileID, 10, domain.OverlapAllow))
	if err != nil {
		t.Fatal(err)
	}

	// Manual trigger with If-Match + Idempotency-Key.
	etag := domain.ETag(rev)
	trig, err := h.svc.TriggerSchedule(ctx, sched.ID, MutateOptions{
		Precondition:   Precondition{IfMatch: &etag},
		IdempotencyKey: "trig-1",
	})
	if err != nil || trig.Outcome != "admitted" || trig.JobID == nil {
		t.Fatalf("TriggerSchedule = %+v err=%v", trig, err)
	}
	// Idempotent replay returns same result without admitting a second job.
	trig2, err := h.svc.TriggerSchedule(ctx, sched.ID, MutateOptions{
		Precondition:   Precondition{IfMatch: &etag},
		IdempotencyKey: "trig-1",
	})
	if err != nil || trig2.JobID == nil || *trig2.JobID != *trig.JobID {
		t.Fatalf("TriggerSchedule replay = %+v err=%v", trig2, err)
	}

	// Reload revision after trigger.
	cur, revNow, err := h.svc.GetSchedule(ctx, sched.ID)
	if err != nil {
		t.Fatal(err)
	}
	etagNow := domain.ETag(revNow)

	// Exceeding ScheduleBackfillMaxFires (3) is rejected with 422.
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	if _, err := h.svc.BackfillSchedule(ctx, cur.ID, MutateOptions{
		Precondition:   Precondition{IfMatch: &etagNow},
		IdempotencyKey: "bf-too-many",
	}, ScheduleBackfillRequest{
		StartAt: start,
		EndAt:   start.Add(4 * time.Hour),
	}); err == nil {
		t.Fatal("expected 422 when backfill exceeds max fires")
	}

	// Bounded backfill of 3 ticks succeeds and stamps deterministic Idempotency-Key.
	bf, err := h.svc.BackfillSchedule(ctx, cur.ID, MutateOptions{
		Precondition:   Precondition{IfMatch: &etagNow},
		IdempotencyKey: "bf-ok",
	}, ScheduleBackfillRequest{
		StartAt: start,
		EndAt:   start.Add(2 * time.Hour),
	})
	if err != nil || bf.FiredCount != 3 || len(bf.JobIDs) != 3 {
		t.Fatalf("BackfillSchedule = %+v err=%v", bf, err)
	}
	job0, _, err := h.svc.GetJob(ctx, bf.JobIDs[0])
	if err != nil {
		t.Fatal(err)
	}
	wantKey := scheduleIdempotencyKey(cur.ID, start)
	if job0.IdempotencyKey != wantKey {
		t.Fatalf("backfill job idempotency_key = %q, want %q", job0.IdempotencyKey, wantKey)
	}
}

func TestScheduleCatchupWindowSkipsStaleTick(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolID, sourceID, profileID := seedSchedulePrereqs(t, h, 100)

	s := makeTestSchedule(poolID, sourceID, profileID, 10, domain.OverlapAllow)
	s.CatchupWindowSec = 60
	sched, _, err := h.svc.CreateSchedule(ctx, MutateOptions{IdempotencyKey: "create-stale"}, s)
	if err != nil {
		t.Fatal(err)
	}

	// Jump 2 hours past next_run_at (exceeds 60s catchup window).
	h.clock.Advance(sched.NextRunAt.Sub(h.clock.Now()) + 2*time.Hour)
	rep, err := h.svc.RunScheduleTick(ctx, 10)
	if err != nil || rep.Skipped != 1 || rep.Admitted != 0 {
		t.Fatalf("stale tick report = %+v err=%v", rep, err)
	}
}

func TestScheduleBufferOneRepeatedTicksPreserveNextRunAndCapBuffer(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolID, sourceID, profileID := seedSchedulePrereqs(t, h, 100)

	sched, _, err := h.svc.CreateSchedule(ctx, MutateOptions{IdempotencyKey: "create-buf-inv"}, makeTestSchedule(poolID, sourceID, profileID, 10, domain.OverlapBufferOne))
	if err != nil {
		t.Fatal(err)
	}

	// First fire at T1.
	t1 := *sched.NextRunAt
	h.clock.Advance(t1.Sub(h.clock.Now()))
	if rep, err := h.svc.RunScheduleTick(ctx, 10); err != nil || rep.Admitted != 1 {
		t.Fatalf("t1 tick = %+v err=%v", rep, err)
	}
	after1, _, err := h.svc.GetSchedule(ctx, sched.ID)
	if err != nil || after1.NextRunAt == nil || after1.LastJobID == nil {
		t.Fatalf("after t1 = %+v err=%v", after1, err)
	}
	t2 := *after1.NextRunAt
	firstJobID := *after1.LastJobID

	// Second fire at T2 while first job is still active: buffers T2 and advances NextRunAt to T3.
	h.clock.Advance(t2.Sub(h.clock.Now()))
	if rep, err := h.svc.RunScheduleTick(ctx, 10); err != nil || rep.Buffered != 1 || rep.Admitted != 0 {
		t.Fatalf("t2 tick = %+v err=%v", rep, err)
	}
	after2, rev2, err := h.svc.GetSchedule(ctx, sched.ID)
	if err != nil || after2.BufferedScheduledAt == nil || !after2.BufferedScheduledAt.Equal(t2) || after2.NextRunAt == nil {
		t.Fatalf("after t2 = %+v err=%v", after2, err)
	}
	t3 := *after2.NextRunAt

	// Repeated ticks between T2 and T3 while job1 is still active skip the parked
	// schedule completely (zero scans) and must NOT drift NextRunAt or bump revision.
	for i := 0; i < 3; i++ {
		h.clock.Advance(5 * time.Second)
		if rep, err := h.svc.RunScheduleTick(ctx, 10); err != nil || rep.Scanned != 0 || rep.Buffered != 0 || rep.Admitted != 0 {
			t.Fatalf("poll tick %d = %+v err=%v", i, rep, err)
		}
		cur, curRev, err := h.svc.GetSchedule(ctx, sched.ID)
		if err != nil {
			t.Fatal(err)
		}
		if curRev != rev2 {
			t.Fatalf("poll tick %d bumped revision %d -> %d", i, rev2, curRev)
		}
		if cur.NextRunAt == nil || !cur.NextRunAt.Equal(t3) {
			t.Fatalf("poll tick %d drifted NextRunAt = %v, want %v", i, cur.NextRunAt, t3)
		}
		if cur.BufferedScheduledAt == nil || !cur.BufferedScheduledAt.Equal(t2) {
			t.Fatalf("poll tick %d mutated BufferedScheduledAt = %v, want %v", i, cur.BufferedScheduledAt, t2)
		}
	}

	// Crossing T3 while job1 is still active keeps the schedule parked with
	// exactly one buffered slot (T2).
	h.clock.Advance(t3.Sub(h.clock.Now()))
	if rep, err := h.svc.RunScheduleTick(ctx, 10); err != nil || rep.Scanned != 0 || rep.Buffered != 0 || rep.Admitted != 0 {
		t.Fatalf("t3 tick = %+v err=%v", rep, err)
	}
	after3, _, err := h.svc.GetSchedule(ctx, sched.ID)
	if err != nil {
		t.Fatal(err)
	}
	if after3.BufferedScheduledAt == nil || !after3.BufferedScheduledAt.Equal(t2) {
		t.Fatalf("after t3 BufferedScheduledAt = %v, want %v", after3.BufferedScheduledAt, t2)
	}
	t4, err := after3.NextFireAfter(t3)
	if err != nil {
		t.Fatal(err)
	}

	// Completing job1 wakes the parked schedule and releases the single buffered
	// run on the next tick while advancing NextRunAt past T3 to T4.
	job1, _, err := h.svc.GetJob(ctx, firstJobID)
	if err != nil {
		t.Fatal(err)
	}
	job1.State = domain.JobSucceeded
	etag := domain.ETag(job1.Revision)
	if _, _, err := h.svc.PutJob(ctx, job1.ID, MutateOptions{Precondition: Precondition{IfMatch: &etag}}, job1); err != nil {
		t.Fatal(err)
	}
	h.clock.Advance(time.Second)
	if rep, err := h.svc.RunScheduleTick(ctx, 10); err != nil || rep.Admitted != 1 {
		t.Fatalf("release tick = %+v err=%v", rep, err)
	}
	afterRelease, _, err := h.svc.GetSchedule(ctx, sched.ID)
	if err != nil || afterRelease.BufferedScheduledAt != nil || afterRelease.NextRunAt == nil || !afterRelease.NextRunAt.Equal(t4) {
		t.Fatalf("after release = %+v, want nil buffer and NextRunAt=%v", afterRelease, t4)
	}
}

func TestScheduleSkipClearsStaleBufferedRun(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolID, sourceID, profileID := seedSchedulePrereqs(t, h, 100)

	sched, _, err := h.svc.CreateSchedule(ctx, MutateOptions{IdempotencyKey: "create-skip-clear"}, makeTestSchedule(poolID, sourceID, profileID, 10, domain.OverlapBufferOne))
	if err != nil {
		t.Fatal(err)
	}
	h.clock.Advance(sched.NextRunAt.Sub(h.clock.Now()))
	if _, err := h.svc.RunScheduleTick(ctx, 10); err != nil {
		t.Fatal(err)
	}
	after1, _, err := h.svc.GetSchedule(ctx, sched.ID)
	if err != nil {
		t.Fatal(err)
	}
	h.clock.Advance(after1.NextRunAt.Sub(h.clock.Now()))
	if _, err := h.svc.RunScheduleTick(ctx, 10); err != nil {
		t.Fatal(err)
	}
	buffered, revBuf, err := h.svc.GetSchedule(ctx, sched.ID)
	if err != nil || buffered.BufferedScheduledAt == nil || buffered.NextRunAt == nil {
		t.Fatalf("expected buffered schedule, got %+v err=%v", buffered, err)
	}
	wantNext := *buffered.NextRunAt

	// Switch policy to SKIP while buffered_scheduled_at is populated.
	buffered.OverlapPolicy = domain.OverlapSkip
	etag := domain.ETag(revBuf)
	if _, _, err := h.svc.PutSchedule(ctx, buffered.ID, MutateOptions{Precondition: Precondition{IfMatch: &etag}}, buffered); err != nil {
		t.Fatal(err)
	}
	h.clock.Advance(time.Second)
	if rep, err := h.svc.RunScheduleTick(ctx, 10); err != nil || rep.Skipped != 1 {
		t.Fatalf("skip clear tick = %+v err=%v", rep, err)
	}
	cleared, _, err := h.svc.GetSchedule(ctx, sched.ID)
	if err != nil || cleared.BufferedScheduledAt != nil || cleared.NextRunAt == nil || !cleared.NextRunAt.Equal(wantNext) {
		t.Fatalf("after skip clear = %+v, want nil buffer and NextRunAt=%v", cleared, wantNext)
	}
}
