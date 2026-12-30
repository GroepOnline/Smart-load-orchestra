package control

import (
	"context"
	"errors"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func TestEventTriggerCRUDAndWebhookEvaluation(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolID, sourceID, profileID := seedSchedulePrereqs(t, h, 50)

	// Priority cap violation rejected.
	badTrg := domain.EventTrigger{
		Name:        "over-cap",
		TenantID:    "tenant-a",
		Enabled:     true,
		EventSource: domain.EventTriggerSourceWebhook,
		EventTypes:  []string{"spoor.alert.fired"},
		JobTemplate: domain.ScheduleJobTemplate{
			TenantID:       "tenant-a",
			PoolID:         poolID,
			SourceID:       sourceID,
			ProfileID:      profileID,
			Priority:       80,
			TrustTier:      "trusted",
			HandoffMode:    domain.HandoffJITEphemeral,
			EstimatedUnits: 1,
		},
	}
	if _, _, err := h.svc.CreateEventTrigger(ctx, MutateOptions{IdempotencyKey: "trg-bad"}, badTrg); err == nil {
		t.Fatal("expected cron_priority_cap rejection")
	}

	// Create tenant-a webhook trigger with workflow_template and subject filter.
	wfTrg := domain.EventTrigger{
		Name:        "on-spoor-alert",
		TenantID:    "tenant-a",
		Enabled:     true,
		EventSource: domain.EventTriggerSourceWebhook,
		EventTypes:  []string{"spoor.alert.*"},
		Filter:      &domain.EventTriggerFilter{Subject: "prod-api"},
		WorkflowTemplate: &domain.WorkflowTemplate{
			Steps: []domain.WorkflowStepTemplate{
				{
					StepID:         "diagnose",
					TenantID:       "tenant-a",
					PoolID:         poolID,
					SourceID:       sourceID,
					ProfileID:      profileID,
					Priority:       20,
					TrustTier:      "trusted",
					HandoffMode:    domain.HandoffJITEphemeral,
					EstimatedUnits: 1,
				},
				{
					StepID:         "remediate",
					TenantID:       "tenant-a",
					PoolID:         poolID,
					SourceID:       sourceID,
					ProfileID:      profileID,
					Priority:       20,
					TrustTier:      "trusted",
					HandoffMode:    domain.HandoffJITEphemeral,
					EstimatedUnits: 1,
					DependsOn:      []domain.WorkflowStepDependency{{StepID: "diagnose"}},
				},
			},
		},
	}
	created, rev, err := h.svc.CreateEventTrigger(ctx, MutateOptions{IdempotencyKey: "trg-a"}, wfTrg)
	if err != nil || rev != 1 {
		t.Fatalf("CreateEventTrigger: rev=%d err=%v", rev, err)
	}

	// Create tenant-b trigger with same event_type to verify strict tenant isolation.
	otherTenant := domain.EventTrigger{
		Name:        "tenant-b-trigger",
		TenantID:    "tenant-b",
		Enabled:     true,
		EventSource: domain.EventTriggerSourceWebhook,
		EventTypes:  []string{"spoor.alert.*"},
		JobTemplate: domain.ScheduleJobTemplate{
			TenantID:       "tenant-b",
			PoolID:         poolID,
			SourceID:       sourceID,
			ProfileID:      profileID,
			Priority:       10,
			TrustTier:      "trusted",
			HandoffMode:    domain.HandoffJITEphemeral,
			EstimatedUnits: 1,
		},
	}
	if _, _, err := h.svc.CreateEventTrigger(ctx, MutateOptions{IdempotencyKey: "trg-b"}, otherTenant); err != nil {
		t.Fatalf("CreateEventTrigger(b): %v", err)
	}

	// Non-matching subject does not fire.
	noMatch, err := h.svc.EvaluateEventTriggers(ctx, TriggerEventInput{
		EventID:   "msg_nomatch",
		Source:    domain.EventTriggerSourceWebhook,
		TenantID:  "tenant-a",
		EventType: "spoor.alert.fired",
		RawSource: "spoor",
		Subject:   "staging-api",
	})
	if err != nil || noMatch.MatchedTriggers != 0 || len(noMatch.AdmittedJobIDs) != 0 {
		t.Fatalf("expected no match, got %+v err=%v", noMatch, err)
	}

	// Matching tenant-a event fires ONLY tenant-a workflow (2 jobs), not tenant-b.
	in := TriggerEventInput{
		EventID:   "msg_001",
		Source:    domain.EventTriggerSourceWebhook,
		TenantID:  "tenant-a",
		EventType: "spoor.alert.fired",
		RawSource: "spoor",
		Subject:   "prod-api",
	}
	res1, err := h.svc.EvaluateEventTriggers(ctx, in)
	if err != nil {
		t.Fatalf("EvaluateEventTriggers: %v", err)
	}
	if res1.MatchedTriggers != 1 || len(res1.AdmittedJobIDs) != 2 {
		t.Fatalf("res1 = %+v, want MatchedTriggers=1 len(AdmittedJobIDs)=2", res1)
	}

	// Verify deterministic idempotency keys & replay idempotency.
	j0, _, _ := h.svc.GetJob(ctx, res1.AdmittedJobIDs[0])
	j1, _, _ := h.svc.GetJob(ctx, res1.AdmittedJobIDs[1])
	if j0.IdempotencyKey != "trg:"+created.ID+":msg_001:step:diagnose" {
		t.Fatalf("j0 idemKey = %q", j0.IdempotencyKey)
	}
	if j1.IdempotencyKey != "trg:"+created.ID+":msg_001:step:remediate" {
		t.Fatalf("j1 idemKey = %q", j1.IdempotencyKey)
	}
	if len(j1.DependsOn) != 1 || j1.DependsOn[0].JobID != j0.ID {
		t.Fatalf("j1 DependsOn = %+v, want [%s]", j1.DependsOn, j0.ID)
	}

	res2, err := h.svc.EvaluateEventTriggers(ctx, in)
	if err != nil {
		t.Fatalf("replay EvaluateEventTriggers: %v", err)
	}
	if len(res2.AdmittedJobIDs) != 2 || res2.AdmittedJobIDs[0] != res1.AdmittedJobIDs[0] || res2.AdmittedJobIDs[1] != res1.AdmittedJobIDs[1] {
		t.Fatalf("replay admitted different IDs: %v vs %v", res2.AdmittedJobIDs, res1.AdmittedJobIDs)
	}

	// List, Put (disable), and Delete lifecycle.
	page, err := h.svc.ListEventTriggers(ctx, "", 10)
	if err != nil || len(page.Items) != 2 {
		t.Fatalf("ListEventTriggers: len=%d err=%v", len(page.Items), err)
	}
	etag := domain.ETag(rev)
	created.Enabled = false
	updated, newRev, err := h.svc.PutEventTrigger(ctx, created.ID, MutateOptions{
		IdempotencyKey: "trg-put",
		Precondition:   Precondition{IfMatch: &etag},
	}, created)
	if err != nil || updated.Enabled {
		t.Fatalf("PutEventTrigger: enabled=%v err=%v", updated.Enabled, err)
	}
	delETag := domain.ETag(newRev)
	if err := h.svc.DeleteEventTrigger(ctx, created.ID, MutateOptions{
		IdempotencyKey: "trg-del",
		Precondition:   Precondition{IfMatch: &delETag},
	}); err != nil {
		t.Fatalf("DeleteEventTrigger: %v", err)
	}
}

func TestInternalEventTriggerDispatchAndLoopGuard(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolID, sourceID, profileID := seedSchedulePrereqs(t, h, 50)

	// Trigger fires on job.dependency_failed and job.failed with default max_trigger_depth=1.
	trg, _, err := h.svc.CreateEventTrigger(ctx, MutateOptions{IdempotencyKey: "int-trg"}, domain.EventTrigger{
		Name:        "on-failure-notify",
		TenantID:    "tenant-a",
		Enabled:     true,
		EventSource: domain.EventTriggerSourceInternalEvent,
		EventTypes:  []string{"job.dependency_failed", "job.failed"},
		JobTemplate: domain.ScheduleJobTemplate{
			TenantID:       "tenant-a",
			PoolID:         poolID,
			SourceID:       sourceID,
			ProfileID:      profileID,
			Priority:       15,
			TrustTier:      "trusted",
			HandoffMode:    domain.HandoffJITEphemeral,
			EstimatedUnits: 1,
		},
	})
	if err != nil {
		t.Fatalf("CreateEventTrigger: %v", err)
	}

	// Create a normal (non-triggered) root job and emit a job.dependency_failed event for it.
	rootJob, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "root-job", TenantID: "tenant-a"}, domain.Job{
		TenantID:       "tenant-a",
		PoolID:         poolID,
		SourceID:       sourceID,
		ProfileID:      profileID,
		Priority:       10,
		TrustTier:      "trusted",
		HandoffMode:    domain.HandoffJITEphemeral,
		EstimatedUnits: 1,
		IdempotencyKey: "root-job",
		State:          domain.JobQueued,
	})
	if err != nil {
		t.Fatalf("CreateJob(root): %v", err)
	}
	transitionJobState(t, h, rootJob.ID, domain.JobFailed)

	ev1 := domain.Event{
		ID:    "evt_01J00000000000000000000001",
		Type:  "job.dependency_failed",
		Shard: 0,
		Data:  map[string]any{"job_id": rootJob.ID, "tenant_id": "tenant-a"},
	}
	if err := h.store.Append(ctx, ev1); err != nil {
		t.Fatalf("Append(ev1): %v", err)
	}
	admittedCount, err := h.svc.DispatchInternalEventTriggers(ctx, 20)
	if err != nil {
		t.Fatalf("DispatchInternalEventTriggers(1): %v", err)
	}
	if admittedCount != 1 {
		t.Fatalf("admittedCount = %d, want 1", admittedCount)
	}
	// Find the triggered job by its deterministic idempotency key.
	jobsPage, err := h.svc.ListJobs(ctx, JobListFilter{}, "", 50)
	if err != nil {
		t.Fatalf("ListJobs: %v", err)
	}
	wantKey := "trg:" + trg.ID + ":" + ev1.ID
	triggeredJobID := ""
	for _, j := range jobsPage.Items {
		if j.IdempotencyKey == wantKey {
			triggeredJobID = j.ID
			break
		}
	}
	if triggeredJobID == "" {
		t.Fatalf("triggered job with idempotency_key %q not found", wantKey)
	}

	// Now suppose that triggered job itself fails and emits attempt.completed -> job.failed.
	// Because hopDepth == 1 >= DefaultMaxEventTriggerDepth (1), loop guard MUST skip it.
	transitionJobState(t, h, triggeredJobID, domain.JobFailed)
	ev2 := domain.Event{
		ID:    "evt_01J00000000000000000000002",
		Type:  "attempt.completed",
		Shard: 0,
		Data:  map[string]any{"job_id": triggeredJobID, "tenant_id": "tenant-a"},
	}
	res2, err := h.svc.EvaluateInternalEvent(ctx, ev2)
	if err != nil {
		t.Fatalf("EvaluateInternalEvent(loop): %v", err)
	}
	if res2.SkippedLoop != 1 || len(res2.AdmittedJobIDs) != 0 {
		t.Fatalf("expected loop guard to skip hop 1, got %+v", res2)
	}
}

func TestDispatchInternalEventTriggersAdvancesPastPermanentFailure(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolID, sourceID, profileID := seedSchedulePrereqs(t, h, 50)

	// Create trigger A (priority 40, initially allowed under cap 50).
	_, _, err := h.svc.CreateEventTrigger(ctx, MutateOptions{IdempotencyKey: "perm-fail-trg"}, domain.EventTrigger{
		Name:        "high-priority-trigger",
		TenantID:    "tenant-a",
		Enabled:     true,
		EventSource: domain.EventTriggerSourceInternalEvent,
		EventTypes:  []string{"job.dependency_failed"},
		JobTemplate: domain.ScheduleJobTemplate{
			TenantID:       "tenant-a",
			PoolID:         poolID,
			SourceID:       sourceID,
			ProfileID:      profileID,
			Priority:       40,
			TrustTier:      "trusted",
			HandoffMode:    domain.HandoffJITEphemeral,
			EstimatedUnits: 1,
		},
	})
	if err != nil {
		t.Fatalf("CreateEventTrigger(A): %v", err)
	}
	// Create trigger B (priority 10) for job.failed.
	_, _, err = h.svc.CreateEventTrigger(ctx, MutateOptions{IdempotencyKey: "healthy-trg"}, domain.EventTrigger{
		Name:        "healthy-trigger",
		TenantID:    "tenant-a",
		Enabled:     true,
		EventSource: domain.EventTriggerSourceInternalEvent,
		EventTypes:  []string{"job.failed"},
		JobTemplate: domain.ScheduleJobTemplate{
			TenantID:       "tenant-a",
			PoolID:         poolID,
			SourceID:       sourceID,
			ProfileID:      profileID,
			Priority:       10,
			TrustTier:      "trusted",
			HandoffMode:    domain.HandoffJITEphemeral,
			EstimatedUnits: 1,
		},
	})
	if err != nil {
		t.Fatalf("CreateEventTrigger(B): %v", err)
	}

	// Lower source.cron_priority_cap to 20 so trigger A permanently fails with ErrCodeUnprocessable.
	src, srcRev, err := h.svc.GetSource(ctx, sourceID)
	if err != nil {
		t.Fatalf("GetSource: %v", err)
	}
	src.CronPriorityCap = 20
	srcETag := domain.ETag(srcRev)
	if _, _, err := h.svc.PutSource(ctx, sourceID, MutateOptions{
		IdempotencyKey: "lower-cap",
		Precondition:   Precondition{IfMatch: &srcETag},
	}, src); err != nil {
		t.Fatalf("PutSource: %v", err)
	}

	// Append two events on shard 0: ev1 hits permanently failing trigger A, ev2 hits healthy trigger B.
	ev1 := domain.Event{
		ID:    "evt_01J00000000000000000000011",
		Type:  "job.dependency_failed",
		Shard: 0,
		Data:  map[string]any{"tenant_id": "tenant-a"},
	}
	ev2 := domain.Event{
		ID:    "evt_01J00000000000000000000012",
		Type:  "job.failed",
		Shard: 0,
		Data:  map[string]any{"tenant_id": "tenant-a"},
	}
	if err := h.store.Append(ctx, ev1); err != nil {
		t.Fatalf("Append(ev1): %v", err)
	}
	if err := h.store.Append(ctx, ev2); err != nil {
		t.Fatalf("Append(ev2): %v", err)
	}

	admitted, dispatchErr := h.svc.DispatchInternalEventTriggers(ctx, 20)
	if dispatchErr == nil {
		t.Fatal("expected error from permanently failing trigger A")
	}
	if admitted != 1 {
		t.Fatalf("expected healthy ev2 on same shard to still admit 1 job, got %d", admitted)
	}
	// Second pass must NOT re-fail on ev1 because cursor advanced past the permanent error.
	admitted2, dispatchErr2 := h.svc.DispatchInternalEventTriggers(ctx, 20)
	if dispatchErr2 != nil || admitted2 != 0 {
		t.Fatalf("expected clean second pass after cursor advance, got admitted=%d err=%v", admitted2, dispatchErr2)
	}
}

func TestDispatchInternalEventTriggersBoundedTransientRetryAndNoDoubleCount(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolID, sourceID, profileID := seedSchedulePrereqs(t, h, 50)

	// Trigger 1 (single-job) succeeds on job.dependency_failed.
	if _, _, err := h.svc.CreateEventTrigger(ctx, MutateOptions{IdempotencyKey: "ok-sibling"}, domain.EventTrigger{
		Name:        "ok-sibling",
		TenantID:    "tenant-a",
		Enabled:     true,
		EventSource: domain.EventTriggerSourceInternalEvent,
		EventTypes:  []string{"job.dependency_failed"},
		JobTemplate: domain.ScheduleJobTemplate{
			TenantID: "tenant-a", PoolID: poolID, SourceID: sourceID, ProfileID: profileID,
			Priority: 10, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1,
		},
	}); err != nil {
		t.Fatalf("CreateEventTrigger(sibling): %v", err)
	}
	// Trigger 2 (workflow) hits beforeBatchAdmission transient failure on job.dependency_failed.
	if _, _, err := h.svc.CreateEventTrigger(ctx, MutateOptions{IdempotencyKey: "transient-wf"}, domain.EventTrigger{
		Name:        "transient-wf",
		TenantID:    "tenant-a",
		Enabled:     true,
		EventSource: domain.EventTriggerSourceInternalEvent,
		EventTypes:  []string{"job.dependency_failed"},
		WorkflowTemplate: &domain.WorkflowTemplate{
			Steps: []domain.WorkflowStepTemplate{{
				StepID: "s1", TenantID: "tenant-a", PoolID: poolID, SourceID: sourceID, ProfileID: profileID,
				Priority: 10, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1,
			}},
		},
	}); err != nil {
		t.Fatalf("CreateEventTrigger(wf): %v", err)
	}
	// Trigger 3 handles a subsequent event on the same shard.
	if _, _, err := h.svc.CreateEventTrigger(ctx, MutateOptions{IdempotencyKey: "next-ev"}, domain.EventTrigger{
		Name:        "next-ev",
		TenantID:    "tenant-a",
		Enabled:     true,
		EventSource: domain.EventTriggerSourceInternalEvent,
		EventTypes:  []string{"job.failed"},
		JobTemplate: domain.ScheduleJobTemplate{
			TenantID: "tenant-a", PoolID: poolID, SourceID: sourceID, ProfileID: profileID,
			Priority: 10, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1,
		},
	}); err != nil {
		t.Fatalf("CreateEventTrigger(next): %v", err)
	}

	h.store.beforeBatchAdmission = func(_ string, _ []redisstore.JobBatchAdmissionEntry) error {
		return errors.New("injected transient batch error")
	}

	for _, ev := range []domain.Event{
		{ID: "evt_01J00000000000000000000021", Type: "job.dependency_failed", Shard: 0, Data: map[string]any{"tenant_id": "tenant-a"}},
		{ID: "evt_01J00000000000000000000022", Type: "job.failed", Shard: 0, Data: map[string]any{"tenant_id": "tenant-a"}},
	} {
		if err := h.store.Append(ctx, ev); err != nil {
			t.Fatalf("Append(%s): %v", ev.ID, err)
		}
	}

	// Passes 1..2 hold the cursor for retry and MUST NOT double-count already-admitted sibling jobs.
	for pass := 1; pass < defaultMaxEventTriggerTransientRetries; pass++ {
		admitted, err := h.svc.DispatchInternalEventTriggers(ctx, 20)
		if err == nil {
			t.Fatalf("pass %d: expected transient error", pass)
		}
		if admitted != 0 {
			t.Fatalf("pass %d: admitted = %d, want 0 while event is held for retry", pass, admitted)
		}
	}
	// Pass 3 reaches the retry bound, advances past ev1 (counting its 1 admitted sibling job once), and processes ev2 (+1).
	admittedFinal, err := h.svc.DispatchInternalEventTriggers(ctx, 20)
	if err == nil {
		t.Fatal("final retry pass: expected transient error from ev1")
	}
	if admittedFinal != 2 {
		t.Fatalf("final retry pass: admitted = %d, want 2 (1 sibling from ev1 + 1 from ev2)", admittedFinal)
	}
	// Subsequent pass is clean because the shard is no longer stalled on ev1.
	admittedAfter, err := h.svc.DispatchInternalEventTriggers(ctx, 20)
	if err != nil || admittedAfter != 0 {
		t.Fatalf("after unblocking shard: admitted=%d err=%v, want 0, nil", admittedAfter, err)
	}
}
