package control

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func makeDiamondWorkflowSchedule(poolID, sourceID, profileID string, priority int64, policy domain.ScheduleOverlapPolicy) domain.Schedule {
	step := func(id string, deps ...domain.WorkflowStepDependency) domain.WorkflowStepTemplate {
		return domain.WorkflowStepTemplate{
			StepID:         id,
			TenantID:       "tenant-a",
			PoolID:         poolID,
			SourceID:       sourceID,
			ProfileID:      profileID,
			Priority:       priority,
			TrustTier:      "trusted",
			HandoffMode:    domain.HandoffJITEphemeral,
			EstimatedUnits: 1,
			DependsOn:      deps,
		}
	}
	return domain.Schedule{
		Name:           "diamond-dag",
		CronExpression: "0 * * * *",
		Timezone:       "UTC",
		WorkflowTemplate: &domain.WorkflowTemplate{
			Steps: []domain.WorkflowStepTemplate{
				step("deploy",
					domain.WorkflowStepDependency{StepID: "test-a"},
					domain.WorkflowStepDependency{StepID: "test-b"},
				),
				step("test-a", domain.WorkflowStepDependency{StepID: "build"}),
				step("test-b", domain.WorkflowStepDependency{StepID: "build"}),
				step("build"),
			},
		},
		OverlapPolicy:    policy,
		CatchupWindowSec: 3600,
	}
}

func TestScheduleWorkflowTemplateExpansionIdempotencyAndDAGExecution(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolID, sourceID, profileID := seedSchedulePrereqs(t, h, 50)

	// Priority cap applies to every step in workflow_template.
	overCap := makeDiamondWorkflowSchedule(poolID, sourceID, profileID, 80, domain.OverlapSkip)
	if _, _, err := h.svc.CreateSchedule(ctx, MutateOptions{IdempotencyKey: "wf-over-cap"}, overCap); err == nil {
		t.Fatal("expected cron_priority_cap rejection on workflow_template step")
	} else if ce, ok := AsControlError(err); !ok || ce.StatusHint != 422 {
		t.Fatalf("got %v, want 422", err)
	}

	// Create valid diamond workflow schedule.
	created, _, err := h.svc.CreateSchedule(ctx, MutateOptions{IdempotencyKey: "wf-create"},
		makeDiamondWorkflowSchedule(poolID, sourceID, profileID, 20, domain.OverlapAllow))
	if err != nil {
		t.Fatalf("CreateSchedule: %v", err)
	}
	if created.NextRunAt == nil {
		t.Fatal("expected NextRunAt to be computed")
	}
	firstDue := created.NextRunAt.UTC()
	h.clock.Advance(firstDue.Sub(h.clock.Now()))

	rep, err := h.svc.RunScheduleTick(ctx, 10)
	if err != nil {
		t.Fatalf("RunScheduleTick: %v", err)
	}
	if rep.Admitted != 1 || rep.Errors != 0 {
		t.Fatalf("rep = %+v, want Admitted=1 Errors=0", rep)
	}

	after, _, err := h.svc.GetSchedule(ctx, created.ID)
	if err != nil {
		t.Fatalf("GetSchedule: %v", err)
	}
	if after.LastJobID != nil {
		t.Fatalf("expected LastJobID=nil for workflow schedule, got %v", *after.LastJobID)
	}
	if len(after.LastRunJobIDs) != 4 {
		t.Fatalf("len(LastRunJobIDs) = %d, want 4", len(after.LastRunJobIDs))
	}

	// Verify idempotency keys, initial states, and resolved upstream job IDs.
	byKey := make(map[string]domain.Job, 4)
	for _, jid := range after.LastRunJobIDs {
		j, _, err := h.svc.GetJob(ctx, jid)
		if err != nil {
			t.Fatalf("GetJob(%s): %v", jid, err)
		}
		byKey[j.IdempotencyKey] = j
	}
	keyFor := func(step string) string {
		return fmt.Sprintf("sched:%s:%d:step:%s", created.ID, firstDue.Unix(), step)
	}
	buildJob, ok := byKey[keyFor("build")]
	if !ok || buildJob.State != domain.JobQueued || len(buildJob.DependsOn) != 0 {
		t.Fatalf("unexpected build job: %+v", buildJob)
	}
	testA, ok := byKey[keyFor("test-a")]
	if !ok || testA.State != domain.JobQueued || len(testA.DependsOn) != 1 || testA.DependsOn[0].JobID != buildJob.ID {
		t.Fatalf("unexpected test-a job: %+v", testA)
	}
	testB, ok := byKey[keyFor("test-b")]
	if !ok || testB.State != domain.JobQueued || len(testB.DependsOn) != 1 || testB.DependsOn[0].JobID != buildJob.ID {
		t.Fatalf("unexpected test-b job: %+v", testB)
	}
	deployJob, ok := byKey[keyFor("deploy")]
	if !ok || deployJob.State != domain.JobQueued || len(deployJob.DependsOn) != 2 {
		t.Fatalf("unexpected deploy job: %+v", deployJob)
	}
	requireDispatchTraceExists(t, h, buildJob.ID)
	requireDispatchTraceMissing(t, h, testA.ID)
	requireDispatchTraceMissing(t, h, testB.ID)
	requireDispatchTraceMissing(t, h, deployJob.ID)

	// Replaying fireScheduleInstance for the exact same scheduledAt is idempotent (zero duplicate jobs).
	_, replayIDs, err := h.svc.admitWorkflowOrJob(ctx, after.JobTemplate, after.WorkflowTemplate, scheduleIdempotencyKey(created.ID, firstDue), false)
	if err != nil {
		t.Fatalf("replay admitWorkflowOrJob: %v", err)
	}
	if len(replayIDs) != 4 {
		t.Fatalf("replay len = %d, want 4", len(replayIDs))
	}
	for i := range replayIDs {
		if replayIDs[i] != after.LastRunJobIDs[i] {
			t.Fatalf("replay job[%d]=%s, want %s", i, replayIDs[i], after.LastRunJobIDs[i])
		}
	}

	// Walk the diamond via ReconcileJobDependencies: build -> (test-a, test-b) -> deploy.
	transitionJobState(t, h, buildJob.ID, domain.JobSucceeded)
	if n, err := h.svc.ReconcileJobDependencies(ctx, 20); err != nil || n != 2 {
		t.Fatalf("ReconcileJobDependencies(1) = (%d, %v), want (2, nil)", n, err)
	}
	requireDispatchTraceExists(t, h, testA.ID)
	requireDispatchTraceExists(t, h, testB.ID)
	requireDispatchTraceMissing(t, h, deployJob.ID)

	transitionJobState(t, h, testA.ID, domain.JobSucceeded)
	transitionJobState(t, h, testB.ID, domain.JobSucceeded)
	if n, err := h.svc.ReconcileJobDependencies(ctx, 20); err != nil || n != 1 {
		t.Fatalf("ReconcileJobDependencies(2) = (%d, %v), want (1, nil)", n, err)
	}
	requireDispatchTraceExists(t, h, deployJob.ID)
}

func TestScheduleWorkflowOverlapPolicies(t *testing.T) {
	t.Run("SKIP_and_CANCEL_OTHER", func(t *testing.T) {
		h := newTestControlHarness(t)
		ctx := context.Background()
		poolID, sourceID, profileID := seedSchedulePrereqs(t, h, 50)

		schedSkip, _, err := h.svc.CreateSchedule(ctx, MutateOptions{IdempotencyKey: "wf-skip"},
			makeDiamondWorkflowSchedule(poolID, sourceID, profileID, 10, domain.OverlapSkip))
		if err != nil {
			t.Fatal(err)
		}
		h.clock.Advance(schedSkip.NextRunAt.UTC().Sub(h.clock.Now()))
		if rep, err := h.svc.RunScheduleTick(ctx, 10); err != nil || rep.Admitted != 1 {
			t.Fatalf("tick1: rep=%+v err=%v", rep, err)
		}
		after1, _, _ := h.svc.GetSchedule(ctx, schedSkip.ID)
		// Complete build only; downstream steps remain active -> next tick must SKIP.
		transitionJobState(t, h, after1.LastRunJobIDs[0], domain.JobSucceeded)
		h.clock.Advance(after1.NextRunAt.UTC().Sub(h.clock.Now()))
		if rep, err := h.svc.RunScheduleTick(ctx, 10); err != nil || rep.Skipped != 1 || rep.Admitted != 0 {
			t.Fatalf("tick2 skip: rep=%+v err=%v", rep, err)
		}

		// Now test CANCEL_OTHER: cancels EVERY active job in LastRunJobIDs.
		schedCancel, _, err := h.svc.CreateSchedule(ctx, MutateOptions{IdempotencyKey: "wf-cancel"},
			makeDiamondWorkflowSchedule(poolID, sourceID, profileID, 10, domain.OverlapCancelOther))
		if err != nil {
			t.Fatal(err)
		}
		h.clock.Advance(schedCancel.NextRunAt.UTC().Sub(h.clock.Now()))
		if rep, err := h.svc.RunScheduleTick(ctx, 10); err != nil || rep.Admitted != 1 {
			t.Fatalf("cancel tick1: rep=%+v err=%v", rep, err)
		}
		cAfter1, _, _ := h.svc.GetSchedule(ctx, schedCancel.ID)
		firstRunIDs := append([]string(nil), cAfter1.LastRunJobIDs...)

		h.clock.Advance(cAfter1.NextRunAt.UTC().Sub(h.clock.Now()))
		if rep, err := h.svc.RunScheduleTick(ctx, 10); err != nil || rep.Admitted != 1 || rep.Cancelled != 1 {
			t.Fatalf("cancel tick2: rep=%+v err=%v", rep, err)
		}
		for _, oldID := range firstRunIDs {
			j, _, err := h.svc.GetJob(ctx, oldID)
			if err != nil {
				t.Fatalf("GetJob(%s): %v", oldID, err)
			}
			if j.State != domain.JobCancelled {
				t.Fatalf("expected old workflow job %s to be CANCELLED, got %s", oldID, j.State)
			}
		}
	})

	t.Run("BUFFER_ONE", func(t *testing.T) {
		h := newTestControlHarness(t)
		ctx := context.Background()
		poolID, sourceID, profileID := seedSchedulePrereqs(t, h, 50)

		sched, _, err := h.svc.CreateSchedule(ctx, MutateOptions{IdempotencyKey: "wf-buf"},
			makeDiamondWorkflowSchedule(poolID, sourceID, profileID, 10, domain.OverlapBufferOne))
		if err != nil {
			t.Fatal(err)
		}
		h.clock.Advance(sched.NextRunAt.UTC().Sub(h.clock.Now()))
		if rep, err := h.svc.RunScheduleTick(ctx, 10); err != nil || rep.Admitted != 1 {
			t.Fatalf("buf tick1: rep=%+v err=%v", rep, err)
		}
		after1, _, _ := h.svc.GetSchedule(ctx, sched.ID)

		// Next tick while workflow is active -> buffered.
		h.clock.Advance(after1.NextRunAt.UTC().Sub(h.clock.Now()))
		if rep, err := h.svc.RunScheduleTick(ctx, 10); err != nil || rep.Buffered != 1 {
			t.Fatalf("buf tick2: rep=%+v err=%v", rep, err)
		}

		// Finish all 4 jobs -> buffered run wakes and admits.
		for _, jid := range after1.LastRunJobIDs {
			transitionJobState(t, h, jid, domain.JobSucceeded)
		}
		if _, err := h.svc.ReconcileBufferedSchedules(ctx, 20); err != nil {
			t.Fatalf("ReconcileBufferedSchedules: %v", err)
		}
		if rep, err := h.svc.RunScheduleTick(ctx, 10); err != nil || rep.Admitted != 1 {
			t.Fatalf("buf tick3 after terminal: rep=%+v err=%v", rep, err)
		}
		after3, _, _ := h.svc.GetSchedule(ctx, sched.ID)
		if after3.BufferedScheduledAt != nil || len(after3.LastRunJobIDs) != 4 {
			t.Fatalf("expected buffered slot cleared and 4 new jobs, got buf=%v ids=%v", after3.BufferedScheduledAt, after3.LastRunJobIDs)
		}
	})
}

func TestScheduleWorkflowTriggerBackfillAndImpactConcurrency(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolID, sourceID, profileID := seedSchedulePrereqs(t, h, 50)

	// TriggerSchedule & BackfillSchedule return job_ids for workflow schedules.
	wfSched, rev, err := h.svc.CreateSchedule(ctx, MutateOptions{IdempotencyKey: "wf-tb"},
		makeDiamondWorkflowSchedule(poolID, sourceID, profileID, 10, domain.OverlapAllow))
	if err != nil {
		t.Fatal(err)
	}
	etag := domain.ETag(rev)
	trigRes, err := h.svc.TriggerSchedule(ctx, wfSched.ID, MutateOptions{
		IdempotencyKey: "wf-trig-1",
		Precondition:   Precondition{IfMatch: &etag},
	})
	if err != nil {
		t.Fatalf("TriggerSchedule: %v", err)
	}
	if trigRes.Outcome != "admitted" || trigRes.JobID != nil || len(trigRes.JobIDs) != 4 {
		t.Fatalf("TriggerSchedule = %+v, want outcome=admitted JobID=nil len(JobIDs)=4", trigRes)
	}

	cur, curRev, _ := h.svc.GetSchedule(ctx, wfSched.ID)
	curETag := domain.ETag(curRev)
	startAt := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	endAt := time.Date(2026, 6, 1, 1, 0, 0, 0, time.UTC)
	bfRes, err := h.svc.BackfillSchedule(ctx, cur.ID, MutateOptions{
		IdempotencyKey: "wf-bf-1",
		Precondition:   Precondition{IfMatch: &curETag},
	}, ScheduleBackfillRequest{StartAt: startAt, EndAt: endAt})
	if err != nil {
		t.Fatalf("BackfillSchedule: %v", err)
	}
	if bfRes.FiredCount != 2 || len(bfRes.JobIDs) != 8 {
		t.Fatalf("BackfillSchedule = %+v, want FiredCount=2 len(JobIDs)=8", bfRes)
	}

	// Single-job schedule with Impact + ImpactWorkflowConcurrency participates in superseding.
	t.Run("ImpactConcurrency", func(t *testing.T) {
		ih := newTestControlHarness(t)
		ipoolID, isourceID, iprofileID := seedSchedulePrereqs(t, ih, 50)
		impactSched := makeTestSchedule(ipoolID, isourceID, iprofileID, 10, domain.OverlapAllow)
		impactSched.Name = "impact-concurrency"
		impactSched.JobTemplate.Impact = controlConcurrencyImpact(ih.clock.Now().UTC(), "nightly-deploy-group", true)
		createdImpact, _, err := ih.svc.CreateSchedule(ctx, MutateOptions{IdempotencyKey: "impact-sched"}, impactSched)
		if err != nil {
			t.Fatalf("CreateSchedule(impact): %v", err)
		}
		ih.clock.Advance(createdImpact.NextRunAt.UTC().Sub(ih.clock.Now()))
		if rep, err := ih.svc.RunScheduleTick(ctx, 10); err != nil || rep.Admitted != 1 || rep.Errors != 0 {
			t.Fatalf("impact tick1: rep=%+v err=%v", rep, err)
		}
		s1, _, _ := ih.svc.GetSchedule(ctx, createdImpact.ID)
		if s1.LastJobID == nil {
			t.Fatalf("expected s1.LastJobID != nil, got %+v", s1)
		}
		firstJobID := *s1.LastJobID

		ih.clock.Advance(s1.NextRunAt.UTC().Sub(ih.clock.Now()))
		if rep, err := ih.svc.RunScheduleTick(ctx, 10); err != nil || rep.Admitted != 1 || rep.Errors != 0 {
			t.Fatalf("impact tick2: rep=%+v err=%v", rep, err)
		}
		s2, _, _ := ih.svc.GetSchedule(ctx, createdImpact.ID)
		if s2.LastJobID == nil {
			t.Fatalf("expected s2.LastJobID != nil, got %+v", s2)
		}
		secondJobID := *s2.LastJobID
		if firstJobID == secondJobID {
			t.Fatal("expected second tick to admit a new job")
		}
		j1, _, _ := ih.svc.GetJob(ctx, firstJobID)
		j2, _, _ := ih.svc.GetJob(ctx, secondJobID)
		if j2.Impact == nil || j2.Impact.SourceEvent == nil || j2.Impact.SourceEvent.Concurrency == nil || j2.Impact.SourceEvent.Concurrency.Group != "nightly-deploy-group" {
			t.Fatalf("expected impact.source_event.concurrency propagated to job, got %+v", j2.Impact)
		}
		if j1.State != domain.JobCancelled {
			t.Fatalf("expected first job to be superseded/cancelled by workflow_concurrency, got %s", j1.State)
		}
	})
}

func TestAdmitWorkflowPartialFailureCancelsEarlierSteps(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolID, sourceID, profileID := seedSchedulePrereqs(t, h, 50)

	wf := &domain.WorkflowTemplate{
		Steps: []domain.WorkflowStepTemplate{
			{
				StepID:         "step-ok",
				TenantID:       "tenant-a",
				PoolID:         poolID,
				SourceID:       sourceID,
				ProfileID:      profileID,
				Priority:       10,
				TrustTier:      "trusted",
				HandoffMode:    domain.HandoffJITEphemeral,
				EstimatedUnits: 1,
			},
			{
				StepID:         "step-fail",
				TenantID:       "tenant-a",
				PoolID:         "pol_01J00000000000000000000999", // non-existent pool forces CreateJob failure
				SourceID:       sourceID,
				ProfileID:      profileID,
				Priority:       10,
				TrustTier:      "trusted",
				HandoffMode:    domain.HandoffJITEphemeral,
				EstimatedUnits: 1,
				DependsOn:      []domain.WorkflowStepDependency{{StepID: "step-ok"}},
			},
		},
	}

	_, ids, err := h.svc.admitWorkflowOrJob(ctx, domain.ScheduleJobTemplate{}, wf, "wf:partial-fail", false)
	if err == nil {
		t.Fatalf("expected error on step-fail, got ids=%v", ids)
	}
	page, listErr := h.svc.ListJobs(ctx, JobListFilter{}, "", 20)
	if listErr != nil {
		t.Fatalf("ListJobs: %v", listErr)
	}
	if len(page.Items) != 1 {
		t.Fatalf("expected 1 admitted-then-rolled-back job, got %d", len(page.Items))
	}
	if page.Items[0].State != domain.JobCancelled {
		t.Fatalf("expected earlier step job %s to be CANCELLED after partial failure, got %s", page.Items[0].ID, page.Items[0].State)
	}
}

func TestRollbackAdmittedWorkflowJobsReportsCancelErrorsAndDetachesCancel(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolID, sourceID, profileID := seedSchedulePrereqs(t, h, 50)

	jobTpl := makeTestSchedule(poolID, sourceID, profileID, 10, domain.OverlapAllow).JobTemplate
	created, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "rb-job-1", TenantID: jobTpl.TenantID}, buildJobFromTemplate(jobTpl, "rb-job-1", nil))
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}

	// Even with an already-cancelled request context, rollback must still cancel
	// the admitted job and report any failure from an invalid/missing job ID.
	cancelledCtx, cancel := context.WithCancel(ctx)
	cancel()
	rbErr := h.svc.rollbackAdmittedWorkflowJobs(cancelledCtx, "wf:rb-err", jobTpl.TenantID, []string{created.ID, "job_01J00000000000000000000999"})
	if rbErr == nil {
		t.Fatal("expected rollback error for missing job ID, got nil")
	}
	reloaded, _, err := h.svc.GetJob(ctx, created.ID)
	if err != nil {
		t.Fatalf("GetJob: %v", err)
	}
	if reloaded.State != domain.JobCancelled {
		t.Fatalf("expected %s to be CANCELLED even when parent ctx was cancelled, got %s", created.ID, reloaded.State)
	}
}

func TestCancelActiveScheduleJobsReportsPartialCancellation(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolID, sourceID, profileID := seedSchedulePrereqs(t, h, 50)

	sched := makeTestSchedule(poolID, sourceID, profileID, 10, domain.OverlapCancelOther)
	first, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "partial-cancel-1", TenantID: sched.JobTemplate.TenantID}, buildJobFromTemplate(sched.JobTemplate, "partial-cancel-1", nil))
	if err != nil {
		t.Fatalf("CreateJob first: %v", err)
	}
	third, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "partial-cancel-3", TenantID: sched.JobTemplate.TenantID}, buildJobFromTemplate(sched.JobTemplate, "partial-cancel-3", nil))
	if err != nil {
		t.Fatalf("CreateJob third: %v", err)
	}
	activeJobs := []domain.Job{
		first,
		{Envelope: domain.Envelope{ID: "job_01J00000000000000000000999"}, TenantID: sched.JobTemplate.TenantID},
		third,
	}
	cancelled, err := h.svc.cancelActiveScheduleJobs(ctx, sched, activeJobs, "sched:partial:cancel")
	if err == nil {
		t.Fatal("expected error when second active job cannot be cancelled")
	}
	if !cancelled {
		t.Fatal("expected cancelled=true when first active job succeeded before second failed")
	}
	for _, id := range []string{first.ID, third.ID} {
		reloaded, _, getErr := h.svc.GetJob(ctx, id)
		if getErr != nil {
			t.Fatalf("GetJob(%s): %v", id, getErr)
		}
		if reloaded.State != domain.JobCancelled {
			t.Fatalf("expected job %s to be CANCELLED despite sibling cancel error, got %s", id, reloaded.State)
		}
	}
}
