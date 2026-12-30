package control

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func TestWorkflowAtomicAdmissionRetryAfterQuotaFailure(t *testing.T) {
	t.Run("ScheduleInstance", testWorkflowAtomicAdmissionRetryScheduleInstance)
	t.Run("EventTrigger", testWorkflowAtomicAdmissionRetryEventTrigger)
}

func testWorkflowAtomicAdmissionRetryScheduleInstance(t *testing.T) {
	ctx := context.Background()
	h := newTestControlHarness(t)
	poolID, sourceID, profileID := seedSchedulePrereqs(t, h, 50)

	// Constrain tenant quota to 1 queued job so a 4-step diamond workflow fails
	// atomically at batch admission time.
	quota, qRev, err := h.svc.CreateTenantQuota(ctx, MutateOptions{IdempotencyKey: "wf-quota-1"}, domain.TenantQuota{
		TenantID:          "tenant-a",
		MaxQueuedJobs:     1,
		MaxConcurrentJobs: 10,
	})
	if err != nil {
		t.Fatalf("CreateTenantQuota: %v", err)
	}

	sched, _, err := h.svc.CreateSchedule(ctx, MutateOptions{IdempotencyKey: "wf-sched-quota"},
		makeDiamondWorkflowSchedule(poolID, sourceID, profileID, 20, domain.OverlapAllow))
	if err != nil {
		t.Fatalf("CreateSchedule: %v", err)
	}
	firstDue := sched.NextRunAt.UTC()
	h.clock.Advance(firstDue.Sub(h.clock.Now()))

	// Tick 1 fails with quota exceeded: zero jobs created (no cancelled root),
	// and schedule NextRunAt remains pinned to firstDue.
	rep1, err := h.svc.RunScheduleTick(ctx, 10)
	if err != nil {
		t.Fatalf("RunScheduleTick(1): %v", err)
	}
	if rep1.Admitted != 0 || rep1.Errors != 1 {
		t.Fatalf("tick1 rep=%+v, want Admitted=0 Errors=1", rep1)
	}
	page1, err := h.svc.ListJobs(ctx, JobListFilter{}, "", 20)
	if err != nil {
		t.Fatalf("ListJobs(1): %v", err)
	}
	if len(page1.Items) != 0 {
		t.Fatalf("expected 0 jobs after failed atomic workflow admission, got %d", len(page1.Items))
	}
	afterFail, _, err := h.svc.GetSchedule(ctx, sched.ID)
	if err != nil {
		t.Fatalf("GetSchedule(afterFail): %v", err)
	}
	if afterFail.NextRunAt == nil || !afterFail.NextRunAt.UTC().Equal(firstDue) {
		t.Fatalf("NextRunAt advanced on failed admission: got %v, want %v", afterFail.NextRunAt, firstDue)
	}

	// Raise quota and repeat the exact same scheduled instance (same baseIdemKey).
	quota.MaxQueuedJobs = 10
	ifMatch := domain.ETag(qRev)
	if _, _, err := h.svc.PutTenantQuota(ctx, quota.ID, MutateOptions{
		Precondition: Precondition{IfMatch: &ifMatch},
	}, quota); err != nil {
		t.Fatalf("PutTenantQuota: %v", err)
	}

	rep2, err := h.svc.RunScheduleTick(ctx, 10)
	if err != nil {
		t.Fatalf("RunScheduleTick(2): %v", err)
	}
	if rep2.Admitted != 1 || rep2.Errors != 0 {
		t.Fatalf("tick2 rep=%+v, want Admitted=1 Errors=0", rep2)
	}
	afterOK, _, err := h.svc.GetSchedule(ctx, sched.ID)
	if err != nil {
		t.Fatalf("GetSchedule(afterOK): %v", err)
	}
	if len(afterOK.LastRunJobIDs) != 4 {
		t.Fatalf("len(LastRunJobIDs)=%d, want 4", len(afterOK.LastRunJobIDs))
	}
	page2, err := h.svc.ListJobs(ctx, JobListFilter{}, "", 20)
	if err != nil {
		t.Fatalf("ListJobs(2): %v", err)
	}
	if len(page2.Items) != 4 {
		t.Fatalf("expected exactly 4 jobs (one complete DAG, no cancelled root), got %d", len(page2.Items))
	}
	for _, job := range page2.Items {
		if job.State != domain.JobQueued {
			t.Fatalf("job %s state=%s, want queued (no cancelled parent replay)", job.ID, job.State)
		}
	}
	requireDispatchTraceExists(t, h, afterOK.LastRunJobIDs[0])
	for _, childID := range afterOK.LastRunJobIDs[1:] {
		requireDispatchTraceMissing(t, h, childID)
	}

	// Replaying the exact same instance key returns identical IDs with zero duplicates.
	_, replayIDs, err := h.svc.admitWorkflowOrJob(ctx, afterOK.JobTemplate, afterOK.WorkflowTemplate, scheduleIdempotencyKey(sched.ID, firstDue), false)
	if err != nil {
		t.Fatalf("replay admitWorkflowOrJob: %v", err)
	}
	if len(replayIDs) != 4 {
		t.Fatalf("replay len=%d, want 4", len(replayIDs))
	}
	for i := range replayIDs {
		if replayIDs[i] != afterOK.LastRunJobIDs[i] {
			t.Fatalf("replay[%d]=%s, want %s", i, replayIDs[i], afterOK.LastRunJobIDs[i])
		}
	}
}

func testWorkflowAtomicAdmissionRetryEventTrigger(t *testing.T) {
	ctx := context.Background()
	h := newTestControlHarness(t)
	poolID, sourceID, profileID := seedSchedulePrereqs(t, h, 50)
	wf := makeDiamondWorkflowSchedule(poolID, sourceID, profileID, 20, domain.OverlapAllow).WorkflowTemplate

	quota, qRev, err := h.svc.CreateTenantQuota(ctx, MutateOptions{IdempotencyKey: "ev-quota-1"}, domain.TenantQuota{
		TenantID:          "tenant-a",
		MaxQueuedJobs:     2,
		MaxConcurrentJobs: 10,
	})
	if err != nil {
		t.Fatalf("CreateTenantQuota: %v", err)
	}
	trg, _, err := h.svc.CreateEventTrigger(ctx, MutateOptions{IdempotencyKey: "ev-trg-wf", TenantID: "tenant-a"}, domain.EventTrigger{
		Name:             "deploy-dag-trigger",
		TenantID:         "tenant-a",
		Enabled:          true,
		EventSource:      domain.EventTriggerSourceWebhook,
		EventTypes:       []string{"push"},
		WorkflowTemplate: wf,
	})
	if err != nil {
		t.Fatalf("CreateEventTrigger: %v", err)
	}

	input := TriggerEventInput{
		EventID:   "evt-retry-atomic-1",
		Source:    domain.EventTriggerSourceWebhook,
		TenantID:  "tenant-a",
		EventType: "push",
	}
	res1, err := h.svc.EvaluateEventTriggers(ctx, input)
	if err == nil {
		t.Fatalf("expected quota failure on first evaluation, got res=%+v", res1)
	}
	page1, err := h.svc.ListJobs(ctx, JobListFilter{}, "", 20)
	if err != nil {
		t.Fatalf("ListJobs(1): %v", err)
	}
	if len(page1.Items) != 0 {
		t.Fatalf("expected 0 jobs after failed trigger workflow admission, got %d", len(page1.Items))
	}

	// Recover quota and repeat the exact same event ID.
	quota.MaxQueuedJobs = 10
	ifMatch := domain.ETag(qRev)
	if _, _, err := h.svc.PutTenantQuota(ctx, quota.ID, MutateOptions{
		Precondition: Precondition{IfMatch: &ifMatch},
	}, quota); err != nil {
		t.Fatalf("PutTenantQuota: %v", err)
	}
	res2, err := h.svc.EvaluateEventTriggers(ctx, input)
	if err != nil {
		t.Fatalf("EvaluateEventTriggers(2): %v", err)
	}
	if res2.MatchedTriggers != 1 || len(res2.AdmittedJobIDs) != 4 {
		t.Fatalf("res2=%+v, want MatchedTriggers=1 len(AdmittedJobIDs)=4", res2)
	}
	page2, err := h.svc.ListJobs(ctx, JobListFilter{}, "", 20)
	if err != nil {
		t.Fatalf("ListJobs(2): %v", err)
	}
	if len(page2.Items) != 4 {
		t.Fatalf("expected 4 runnable jobs for trigger %s, got %d", trg.ID, len(page2.Items))
	}
	for _, job := range page2.Items {
		if job.State != domain.JobQueued {
			t.Fatalf("job %s state=%s, want queued", job.ID, job.State)
		}
	}

	// Repeating the same event ID again replays idempotently.
	res3, err := h.svc.EvaluateEventTriggers(ctx, input)
	if err != nil {
		t.Fatalf("EvaluateEventTriggers(3): %v", err)
	}
	if len(res3.AdmittedJobIDs) != 4 {
		t.Fatalf("res3=%+v, want 4 replayed IDs", res3)
	}
	for i := range res3.AdmittedJobIDs {
		if res3.AdmittedJobIDs[i] != res2.AdmittedJobIDs[i] {
			t.Fatalf("replayed ID[%d]=%s, want %s", i, res3.AdmittedJobIDs[i], res2.AdmittedJobIDs[i])
		}
	}
}

func TestWorkflowAtomicAdmissionTransientErrorRecovery(t *testing.T) {
	ctx := context.Background()
	h := newTestControlHarness(t)
	poolID, sourceID, profileID := seedSchedulePrereqs(t, h, 50)
	wf := makeDiamondWorkflowSchedule(poolID, sourceID, profileID, 20, domain.OverlapAllow).WorkflowTemplate

	var attempts atomic.Int32
	h.store.beforeBatchAdmission = func(_ string, _ []redisstore.JobBatchAdmissionEntry) error {
		if attempts.Add(1) == 1 {
			return errors.New("injected transient store timeout")
		}
		return nil
	}

	baseKey := "sched:sch_01J00000000000000000000001:1700000000"
	if _, _, err := h.svc.admitWorkflowOrJob(ctx, domain.ScheduleJobTemplate{}, wf, baseKey, false); err == nil {
		t.Fatal("expected injected transient error on first attempt")
	}
	page1, err := h.svc.ListJobs(ctx, JobListFilter{}, "", 20)
	if err != nil {
		t.Fatalf("ListJobs(1): %v", err)
	}
	if len(page1.Items) != 0 {
		t.Fatalf("expected 0 jobs after failed atomic batch commit, got %d", len(page1.Items))
	}

	// Advance past inflight TTL so the retry enters Phase 2 recovery with the same key.
	h.clock.Advance(h.svc.cfg.IdemInflightTTL + time.Second)
	_, ids, err := h.svc.admitWorkflowOrJob(ctx, domain.ScheduleJobTemplate{}, wf, baseKey, false)
	if err != nil {
		t.Fatalf("recovery admitWorkflowOrJob: %v", err)
	}
	if len(ids) != 4 {
		t.Fatalf("len(ids)=%d, want 4", len(ids))
	}
	page2, err := h.svc.ListJobs(ctx, JobListFilter{}, "", 20)
	if err != nil {
		t.Fatalf("ListJobs(2): %v", err)
	}
	if len(page2.Items) != 4 {
		t.Fatalf("expected exactly 4 jobs after recovery, got %d", len(page2.Items))
	}
	for _, job := range page2.Items {
		if job.State != domain.JobQueued {
			t.Fatalf("job %s state=%s, want queued", job.ID, job.State)
		}
	}
	requireDispatchTraceExists(t, h, ids[0])
	for _, childID := range ids[1:] {
		requireDispatchTraceMissing(t, h, childID)
	}
}

func TestWorkflowConcurrentDispatchCannotRunRootBeforeBatchCommit(t *testing.T) {
	ctx := context.Background()
	h := newTestControlHarness(t)
	poolID, sourceID, profileID := seedSchedulePrereqs(t, h, 50)
	wf := makeDiamondWorkflowSchedule(poolID, sourceID, profileID, 20, domain.OverlapAllow).WorkflowTemplate

	enteredCommit := make(chan struct{})
	releaseCommit := make(chan struct{})
	h.store.beforeBatchAdmission = func(_ string, _ []redisstore.JobBatchAdmissionEntry) error {
		close(enteredCommit)
		<-releaseCommit
		return nil
	}

	type admitResult struct {
		ids []string
		err error
	}
	done := make(chan admitResult, 1)
	go func() {
		_, ids, err := h.svc.admitWorkflowOrJob(ctx, domain.ScheduleJobTemplate{}, wf, "wf:concurrent-dispatch-1", false)
		done <- admitResult{ids: ids, err: err}
	}()

	<-enteredCommit

	// While batch admission is in flight before commit, a concurrent dispatcher
	// must see zero queued jobs, zero waiting dependents, and zero dispatch traces.
	queuedState := domain.JobQueued
	queuedPage, err := h.svc.ListJobs(ctx, JobListFilter{State: &queuedState}, "", 20)
	if err != nil {
		t.Fatalf("concurrent ListJobs: %v", err)
	}
	if len(queuedPage.Items) != 0 {
		t.Fatalf("concurrent dispatcher saw %d queued jobs before batch commit, want 0", len(queuedPage.Items))
	}
	traces, err := listEntities[domain.DecisionTrace](ctx, h.svc, domain.KindDecisionTrace, "", 20)
	if err != nil {
		t.Fatalf("concurrent listEntities(KindDecisionTrace): %v", err)
	}
	if len(traces.Items) != 0 {
		t.Fatalf("concurrent dispatcher saw %d decision traces before batch commit, want 0", len(traces.Items))
	}
	if reconciled, err := h.svc.ReconcileJobDependencies(ctx, 20); err != nil || reconciled != 0 {
		t.Fatalf("concurrent ReconcileJobDependencies=(%d,%v), want (0,nil)", reconciled, err)
	}

	// Release atomic commit and verify the full DAG becomes visible and runnable.
	close(releaseCommit)
	res := <-done
	if res.err != nil {
		t.Fatalf("admitWorkflowOrJob: %v", res.err)
	}
	if len(res.ids) != 4 {
		t.Fatalf("len(ids)=%d, want 4", len(res.ids))
	}
	queuedAfter, err := h.svc.ListJobs(ctx, JobListFilter{State: &queuedState}, "", 20)
	if err != nil {
		t.Fatalf("ListJobs after commit: %v", err)
	}
	if len(queuedAfter.Items) != 4 {
		t.Fatalf("expected 4 queued jobs after atomic commit, got %d", len(queuedAfter.Items))
	}
	requireDispatchTraceExists(t, h, res.ids[0])
	for _, childID := range res.ids[1:] {
		requireDispatchTraceMissing(t, h, childID)
	}
}

func TestValidateBatchItemKeyCountsUnicodeRunes(t *testing.T) {
	// 65 two-byte UTF-8 runes = 130 bytes, but well within the 128-character limit.
	if err := validateBatchItemKey(strings.Repeat("é", 65)); err != nil {
		t.Fatalf("validateBatchItemKey(65 runes / 130 bytes) unexpected error: %v", err)
	}
	if err := validateBatchItemKey(strings.Repeat("é", 128)); err != nil {
		t.Fatalf("validateBatchItemKey(128 runes / 256 bytes) unexpected error: %v", err)
	}
	if err := validateBatchItemKey(strings.Repeat("é", 129)); err == nil {
		t.Fatal("validateBatchItemKey(129 runes) expected error, got nil")
	}
}
