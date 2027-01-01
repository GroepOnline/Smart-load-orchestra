package control

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func makeApprovalGateJob(tenant, idem string, deps []domain.JobDependency) domain.Job {
	return domain.Job{
		TenantID:       tenant,
		Kind:           domain.JobKindApprovalGate,
		Priority:       50,
		TrustTier:      "standard",
		IdempotencyKey: idem,
		DependsOn:      deps,
	}
}

func reviewerMutateOpts(idem, ifMatch string) MutateOptions {
	return MutateOptions{
		IdempotencyKey: idem,
		Reviewer:       "alice-reviewer",
		Scopes:         []string{"control:approve"},
		Precondition:   Precondition{IfMatch: &ifMatch},
	}
}

func completeJobToState(t *testing.T, h *testControlHarness, jobID string, target domain.JobState) domain.Job {
	t.Helper()
	ctx := context.Background()
	cur, rev, err := h.svc.GetJob(ctx, jobID)
	if err != nil {
		t.Fatalf("GetJob(%s): %v", jobID, err)
	}
	next := cur
	switch target {
	case domain.JobSucceeded:
		if next.State == domain.JobQueued {
			if err := next.Apply(domain.JobDispatch); err != nil {
				t.Fatalf("dispatch %s: %v", jobID, err)
			}
			if err := next.Apply(domain.JobAccept); err != nil {
				t.Fatalf("accept %s: %v", jobID, err)
			}
		}
		if err := next.Apply(domain.JobSucceed); err != nil {
			t.Fatalf("succeed %s: %v", jobID, err)
		}
	case domain.JobFailed:
		if next.State == domain.JobQueued {
			if err := next.Apply(domain.JobDispatch); err != nil {
				t.Fatalf("dispatch %s: %v", jobID, err)
			}
		}
		if err := next.Apply(domain.JobFail); err != nil {
			t.Fatalf("fail %s: %v", jobID, err)
		}
	default:
		t.Fatalf("unsupported target state %q", target)
	}
	ifMatch := domain.ETag(rev)
	updated, _, err := h.svc.PutJob(ctx, jobID, MutateOptions{
		TenantID:     cur.TenantID,
		Precondition: Precondition{IfMatch: &ifMatch},
	}, next)
	if err != nil {
		t.Fatalf("PutJob(%s -> %s): %v", jobID, target, err)
	}
	return updated
}

func TestApprovalGateDAGApproveFlow(t *testing.T) {
	ctx := context.Background()
	h, poolID, sourceID, profileID := setupJobDepsHarness(t)

	req := JobBatchRequest{
		Items: []JobBatchItem{
			{Key: "build", Job: makeDepJob(poolID, sourceID, profileID, "tenant-a", "g-build", nil)},
			{Key: "test", Job: makeDepJob(poolID, sourceID, profileID, "tenant-a", "g-test", nil), DependsOn: []JobBatchDependency{{BatchKey: "build"}}},
			{Key: "gate", Kind: domain.JobKindApprovalGate, Job: makeApprovalGateJob("tenant-a", "g-gate", nil), DependsOn: []JobBatchDependency{{BatchKey: "test"}}},
			{Key: "deploy-eu", Job: makeDepJob(poolID, sourceID, profileID, "tenant-a", "g-eu", nil), DependsOn: []JobBatchDependency{{BatchKey: "gate"}}},
			{Key: "deploy-us", Job: makeDepJob(poolID, sourceID, profileID, "tenant-a", "g-us", nil), DependsOn: []JobBatchDependency{{BatchKey: "gate"}}},
		},
	}
	res, err := h.svc.CreateJobBatch(ctx, MutateOptions{IdempotencyKey: "batch-gate-1", TenantID: "tenant-a"}, req)
	if err != nil {
		t.Fatalf("CreateJobBatch: %v", err)
	}
	byKey := make(map[string]domain.Job, len(res.Items))
	for _, it := range res.Items {
		byKey[it.Key] = it.Job
	}
	gateID := byKey["gate"].ID
	if !byKey["gate"].IsApprovalGate() || byKey["gate"].PoolID != "" || byKey["gate"].EstimatedUnits != 0 {
		t.Fatalf("unexpected gate job: %+v", byKey["gate"])
	}

	// Complete build -> reconcile wakes test; gate stays queued.
	completeJobToState(t, h, byKey["build"].ID, domain.JobSucceeded)
	if _, err := h.svc.ReconcileJobDependencies(ctx, 16); err != nil {
		t.Fatalf("ReconcileJobDependencies after build: %v", err)
	}
	// Complete test -> reconcile activates gate without dispatching to runner.
	completeJobToState(t, h, byKey["test"].ID, domain.JobSucceeded)
	if _, err := h.svc.ReconcileJobDependencies(ctx, 16); err != nil {
		t.Fatalf("ReconcileJobDependencies after test: %v", err)
	}

	gateJob, _, err := h.svc.GetJob(ctx, gateID)
	if err != nil {
		t.Fatalf("GetJob(gate): %v", err)
	}
	if gateJob.State != domain.JobAwaitingApproval {
		t.Fatalf("gate state = %q, want awaiting_approval", gateJob.State)
	}
	if gateJob.LatestAttemptID != nil {
		t.Fatalf("gate must not have attempt, got %q", *gateJob.LatestAttemptID)
	}
	requireDispatchTraceMissing(t, h, gateID)

	aprID := approvalGateApprovalID(gateID)
	if gateJob.ApprovalID == nil || *gateJob.ApprovalID != aprID {
		t.Fatalf("gateJob.ApprovalID = %v, want %q", gateJob.ApprovalID, aprID)
	}
	apr, aprRev, err := h.svc.GetApproval(ctx, aprID)
	if err != nil {
		t.Fatalf("GetApproval(%s): %v", aprID, err)
	}
	if apr.Action != domain.ApprovalJobGate || apr.ResourceID != gateID || apr.Status != domain.ApprovalPending {
		t.Fatalf("unexpected pending approval: %+v", apr)
	}

	// Self-approval without reviewer scope must be forbidden.
	ifMatch := domain.ETag(aprRev)
	if _, _, err := h.svc.ApproveApproval(ctx, aprID, MutateOptions{
		IdempotencyKey: "no-scope",
		Reviewer:       "bob",
		Scopes:         []string{"orchestra:jobs:write"},
		Precondition:   Precondition{IfMatch: &ifMatch},
	}); controlErrorCode(err) != ErrCodeForbidden {
		t.Fatalf("expected 403 without reviewer scope, got %v", err)
	}

	// Stale If-Match must fail with 412.
	stale := domain.ETag(aprRev + 5)
	if _, _, err := h.svc.ApproveApproval(ctx, aprID, reviewerMutateOpts("stale-etag", stale)); controlErrorCode(err) != ErrCodePreconditionFailed {
		t.Fatalf("expected 412 on stale If-Match, got %v", err)
	}

	// Approve with reviewer scope + Idempotency-Key.
	approved, _, err := h.svc.ApproveApproval(ctx, aprID, reviewerMutateOpts("approve-gate-1", ifMatch))
	if err != nil {
		t.Fatalf("ApproveApproval: %v", err)
	}
	if approved.Status != domain.ApprovalApproved || approved.Consumption == nil {
		t.Fatalf("expected approved+consumed approval, got %+v", approved)
	}

	// Idempotent replay returns identical approved record without error.
	replayed, _, err := h.svc.ApproveApproval(ctx, aprID, reviewerMutateOpts("approve-gate-1", ifMatch))
	if err != nil {
		t.Fatalf("ApproveApproval replay: %v", err)
	}
	if replayed.Revision != approved.Revision || replayed.Consumption == nil || replayed.Consumption.Token != approved.Consumption.Token {
		t.Fatalf("replay mismatch: got %+v, want %+v", replayed, approved)
	}

	gateJob, _, err = h.svc.GetJob(ctx, gateID)
	if err != nil {
		t.Fatalf("GetJob(gate after approve): %v", err)
	}
	if gateJob.State != domain.JobSucceeded {
		t.Fatalf("gate state = %q, want succeeded", gateJob.State)
	}

	// Reconcile wakes both fan-out deploy jobs.
	requireDispatchTraceMissing(t, h, byKey["deploy-eu"].ID)
	requireDispatchTraceMissing(t, h, byKey["deploy-us"].ID)

	if _, err := h.svc.ReconcileJobDependencies(ctx, 16); err != nil {
		t.Fatalf("ReconcileJobDependencies after gate approve: %v", err)
	}

	requireDispatchTraceExists(t, h, byKey["deploy-eu"].ID)
	requireDispatchTraceExists(t, h, byKey["deploy-us"].ID)
	requireDispatchTraceMissing(t, h, gateID)
}

func TestApprovalGateRejectPropagatesCancellation(t *testing.T) {
	ctx := context.Background()
	h, poolID, sourceID, profileID := setupJobDepsHarness(t)

	req := JobBatchRequest{
		Items: []JobBatchItem{
			{Key: "gate", Kind: domain.JobKindApprovalGate, Job: makeApprovalGateJob("tenant-a", "rej-gate", nil)},
			{Key: "deploy", Job: makeDepJob(poolID, sourceID, profileID, "tenant-a", "rej-deploy", nil), DependsOn: []JobBatchDependency{{BatchKey: "gate"}}},
			{Key: "notify", Job: makeDepJob(poolID, sourceID, profileID, "tenant-a", "rej-notify", nil), DependsOn: []JobBatchDependency{{BatchKey: "gate", AllowFailure: true}}},
		},
	}
	res, err := h.svc.CreateJobBatch(ctx, MutateOptions{IdempotencyKey: "batch-rej-1", TenantID: "tenant-a"}, req)
	if err != nil {
		t.Fatalf("CreateJobBatch: %v", err)
	}
	byKey := make(map[string]domain.Job, len(res.Items))
	for _, it := range res.Items {
		byKey[it.Key] = it.Job
	}
	gateID := byKey["gate"].ID
	aprID := approvalGateApprovalID(gateID)
	_, aprRev, err := h.svc.GetApproval(ctx, aprID)
	if err != nil {
		t.Fatalf("GetApproval: %v", err)
	}
	if _, _, err := h.svc.RejectApproval(ctx, aprID, reviewerMutateOpts("reject-gate-1", domain.ETag(aprRev))); err != nil {
		t.Fatalf("RejectApproval: %v", err)
	}
	gateJob, _, err := h.svc.GetJob(ctx, gateID)
	if err != nil {
		t.Fatalf("GetJob(gate): %v", err)
	}
	if gateJob.State != domain.JobCancelled {
		t.Fatalf("gate state = %q, want cancelled", gateJob.State)
	}
	if _, err := h.svc.ReconcileJobDependencies(ctx, 16); err != nil {
		t.Fatalf("ReconcileJobDependencies: %v", err)
	}
	deployJob, _, err := h.svc.GetJob(ctx, byKey["deploy"].ID)
	if err != nil {
		t.Fatalf("GetJob(deploy): %v", err)
	}
	if deployJob.State != domain.JobCancelled {
		t.Fatalf("deploy state = %q, want cancelled", deployJob.State)
	}
	requireDispatchTraceMissing(t, h, gateID)
	requireDispatchTraceMissing(t, h, byKey["deploy"].ID)
	requireDispatchTraceExists(t, h, byKey["notify"].ID)
}

func TestApprovalGateUpstreamFailureSkipsApprovalCreation(t *testing.T) {
	ctx := context.Background()
	h, poolID, sourceID, profileID := setupJobDepsHarness(t)

	req := JobBatchRequest{
		Items: []JobBatchItem{
			{Key: "build", Job: makeDepJob(poolID, sourceID, profileID, "tenant-a", "up-build", nil)},
			{Key: "gate", Kind: domain.JobKindApprovalGate, Job: makeApprovalGateJob("tenant-a", "up-gate", nil), DependsOn: []JobBatchDependency{{BatchKey: "build"}}},
			{Key: "deploy", Job: makeDepJob(poolID, sourceID, profileID, "tenant-a", "up-deploy", nil), DependsOn: []JobBatchDependency{{BatchKey: "gate"}}},
		},
	}
	res, err := h.svc.CreateJobBatch(ctx, MutateOptions{IdempotencyKey: "batch-upfail-1", TenantID: "tenant-a"}, req)
	if err != nil {
		t.Fatalf("CreateJobBatch: %v", err)
	}
	byKey := make(map[string]domain.Job, len(res.Items))
	for _, it := range res.Items {
		byKey[it.Key] = it.Job
	}
	completeJobToState(t, h, byKey["build"].ID, domain.JobFailed)
	if _, err := h.svc.ReconcileJobDependencies(ctx, 16); err != nil {
		t.Fatalf("ReconcileJobDependencies (1): %v", err)
	}
	if _, err := h.svc.ReconcileJobDependencies(ctx, 16); err != nil {
		t.Fatalf("ReconcileJobDependencies (2): %v", err)
	}
	gateJob, _, err := h.svc.GetJob(ctx, byKey["gate"].ID)
	if err != nil {
		t.Fatalf("GetJob(gate): %v", err)
	}
	if gateJob.State != domain.JobCancelled {
		t.Fatalf("gate state = %q, want cancelled", gateJob.State)
	}
	if _, _, err := h.svc.GetApproval(ctx, approvalGateApprovalID(gateJob.ID)); controlErrorCode(err) != ErrCodeNotFound {
		t.Fatalf("expected no approval created for cancelled gate, got %v", err)
	}
	deployJob, _, err := h.svc.GetJob(ctx, byKey["deploy"].ID)
	if err != nil {
		t.Fatalf("GetJob(deploy): %v", err)
	}
	if deployJob.State != domain.JobCancelled {
		t.Fatalf("deploy state = %q, want cancelled", deployJob.State)
	}
}

func TestApprovalGateDirectCancelInvalidatesPendingApproval(t *testing.T) {
	ctx := context.Background()
	h, _, _, _ := setupJobDepsHarness(t)

	res, err := h.svc.CreateJobBatch(ctx, MutateOptions{IdempotencyKey: "batch-direct-cancel", TenantID: "tenant-a"}, JobBatchRequest{
		Items: []JobBatchItem{
			{Key: "gate", Kind: domain.JobKindApprovalGate, Job: makeApprovalGateJob("tenant-a", "dc-gate", nil)},
		},
	})
	if err != nil {
		t.Fatalf("CreateJobBatch: %v", err)
	}
	gateID := res.Items[0].Job.ID
	aprID := approvalGateApprovalID(gateID)
	_, aprRev, err := h.svc.GetApproval(ctx, aprID)
	if err != nil {
		t.Fatalf("GetApproval: %v", err)
	}

	cancelled, _, err := h.svc.CancelJob(ctx, MutateOptions{IdempotencyKey: "cancel-gate-1", TenantID: "tenant-a"}, gateID)
	if err != nil {
		t.Fatalf("CancelJob: %v", err)
	}
	if cancelled.State != domain.JobCancelled {
		t.Fatalf("cancelled state = %q, want cancelled", cancelled.State)
	}

	apr, _, err := h.svc.GetApproval(ctx, aprID)
	if err != nil {
		t.Fatalf("GetApproval after cancel: %v", err)
	}
	if apr.Status != domain.ApprovalRejected {
		t.Fatalf("approval status = %q, want rejected", apr.Status)
	}

	// Stale ApproveApproval using old or current ETag must fail and never succeed the cancelled gate.
	if _, _, err := h.svc.ApproveApproval(ctx, aprID, reviewerMutateOpts("late-approve", domain.ETag(aprRev))); err == nil {
		t.Fatal("expected late ApproveApproval on invalidated gate approval to fail")
	}
	if _, _, err := h.svc.ApproveApproval(ctx, aprID, reviewerMutateOpts("late-approve-2", domain.ETag(apr.Revision))); controlErrorCode(err) != ErrCodeStateConflict {
		t.Fatalf("expected 409 conflict on rejected gate approval, got %v", err)
	}
	gateAfter, _, err := h.svc.GetJob(ctx, gateID)
	if err != nil {
		t.Fatalf("GetJob after late approve: %v", err)
	}
	if gateAfter.State != domain.JobCancelled {
		t.Fatalf("gate state = %q, want cancelled", gateAfter.State)
	}
}

func TestApprovalGateCrashRecoveryReconcilesCommittedApproval(t *testing.T) {
	ctx := context.Background()
	h, _, _, _ := setupJobDepsHarness(t)

	res, err := h.svc.CreateJobBatch(ctx, MutateOptions{IdempotencyKey: "batch-recover", TenantID: "tenant-a"}, JobBatchRequest{
		Items: []JobBatchItem{
			{Key: "gate", Kind: domain.JobKindApprovalGate, Job: makeApprovalGateJob("tenant-a", "rec-gate", nil)},
		},
	})
	if err != nil {
		t.Fatalf("CreateJobBatch: %v", err)
	}
	gateID := res.Items[0].Job.ID
	aprID := approvalGateApprovalID(gateID)
	prevRaw, curRev, lifecycle, err := h.store.LoadWithLifecycle(ctx, domain.KindApproval, aprID)
	if err != nil {
		t.Fatalf("LoadWithLifecycle: %v", err)
	}
	var next domain.Approval
	if err := json.Unmarshal(prevRaw, &next); err != nil {
		t.Fatalf("unmarshal approval: %v", err)
	}
	if err := next.Apply(domain.DecisionApprove); err != nil {
		t.Fatalf("apply approve: %v", err)
	}
	reviewer := "alice-reviewer"
	next.Reviewer = &reviewer
	next.Consumption = &domain.ApprovalConsumption{Token: "tok-recover", ConsumedAt: time.Now().UTC()}
	next.Revision = curRev + 1
	next.UpdatedAt = time.Now().UTC()
	nextRaw, err := json.Marshal(next)
	if err != nil {
		t.Fatalf("marshal next approval: %v", err)
	}
	ev := h.svc.newEventWithID("ev_01J00000000000000000000999", "approval.approve", aprID, nil, nil, map[string]any{"approval_id": aprID})
	journal, err := buildEntityMutationJournal(ev.ID, "put", domain.KindApproval, aprID, curRev, next.Revision, prevRaw, nextRaw, lifecycle, ev)
	if err != nil {
		t.Fatalf("buildEntityMutationJournal: %v", err)
	}
	if _, err := h.store.SaveWithJournal(ctx, domain.KindApproval, nextRaw, curRev, ev.ID, journal, time.Minute, lifecycle); err != nil {
		t.Fatalf("SaveWithJournal: %v", err)
	}

	// Simulate crash before reconcileApprovalGateJobDecision ran: gate is still awaiting_approval.
	gateBefore, _, err := h.svc.GetJob(ctx, gateID)
	if err != nil || gateBefore.State != domain.JobAwaitingApproval {
		t.Fatalf("expected gate awaiting_approval before replay, got %q err=%v", gateBefore.State, err)
	}
	if _, err := h.svc.PublishMutationJournals(ctx, 16); err != nil {
		t.Fatalf("PublishMutationJournals: %v", err)
	}
	gateAfter, _, err := h.svc.GetJob(ctx, gateID)
	if err != nil {
		t.Fatalf("GetJob after replay: %v", err)
	}
	if gateAfter.State != domain.JobSucceeded {
		t.Fatalf("gate state after crash recovery = %q, want succeeded", gateAfter.State)
	}
}

func TestWorkflowTemplateExpansionWithApprovalGate(t *testing.T) {
	ctx := context.Background()
	h, poolID, sourceID, profileID := setupJobDepsHarness(t)

	tpl := domain.WorkflowTemplate{
		Steps: []domain.WorkflowStepTemplate{
			{
				StepID:         "build",
				TenantID:       "tenant-a",
				PoolID:         poolID,
				SourceID:       sourceID,
				ProfileID:      profileID,
				Priority:       50,
				TrustTier:      "trusted",
				HandoffMode:    domain.HandoffJITEphemeral,
				EstimatedUnits: 1,
			},
			{
				StepID:    "gate",
				Kind:      domain.JobKindApprovalGate,
				TenantID:  "tenant-a",
				Priority:  50,
				TrustTier: "trusted",
				DependsOn: []domain.WorkflowStepDependency{{StepID: "build"}},
			},
		},
	}
	_, jobIDs, err := h.svc.admitWorkflowOrJobWithTrigger(ctx, domain.ScheduleJobTemplate{}, &tpl, "wf-gate-1", false, nil, nil)
	if err != nil {
		t.Fatalf("admitWorkflowOrJob: %v", err)
	}
	if len(jobIDs) != 2 {
		t.Fatalf("expected 2 expanded jobs, got %d", len(jobIDs))
	}
	gateJob, _, err := h.svc.GetJob(ctx, jobIDs[1])
	if err != nil {
		t.Fatalf("GetJob(expanded gate): %v", err)
	}
	if !gateJob.IsApprovalGate() || gateJob.PoolID != "" || len(gateJob.DependsOn) != 1 || gateJob.DependsOn[0].JobID != jobIDs[0] {
		t.Fatalf("unexpected expanded gate job: %+v", gateJob)
	}
}

type failingApprovalCreateStore struct {
	domain.EntityStore
	failCreate bool
}

func (f *failingApprovalCreateStore) Create(ctx context.Context, kind domain.EntityKind, raw json.RawMessage) error {
	if f.failCreate && kind == domain.KindApproval {
		return errors.New("injected approval create failure")
	}
	return f.EntityStore.Create(ctx, kind, raw)
}

func TestActivateApprovalGateDoesNotLinkWhenApprovalCreateFails(t *testing.T) {
	ctx := context.Background()
	h, _, _, _ := setupJobDepsHarness(t)

	res, err := h.svc.CreateJobBatch(ctx, MutateOptions{IdempotencyKey: "batch-fail-apr", TenantID: "tenant-a"}, JobBatchRequest{
		Items: []JobBatchItem{
			{Key: "gate", Kind: domain.JobKindApprovalGate, Job: makeApprovalGateJob("tenant-a", "fail-apr-gate", nil)},
		},
	})
	if err != nil {
		t.Fatalf("CreateJobBatch: %v", err)
	}
	gateID := res.Items[0].Job.ID

	depGate, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "gate-fail-direct", TenantID: "tenant-a"}, makeApprovalGateJob("tenant-a", "gate-fail-direct", []domain.JobDependency{{JobID: gateID}}))
	if err != nil {
		t.Fatalf("CreateJob(depGate): %v", err)
	}
	origEntities := h.svc.deps.Entities
	h.svc.deps.Entities = &failingApprovalCreateStore{EntityStore: origEntities, failCreate: true}
	if _, err := h.svc.activateApprovalGate(ctx, depGate); err == nil {
		t.Fatal("expected activateApprovalGate to fail when approval creation fails")
	}
	h.svc.deps.Entities = origEntities

	reloaded, _, err := h.svc.GetJob(ctx, depGate.ID)
	if err != nil {
		t.Fatalf("GetJob(depGate): %v", err)
	}
	if reloaded.State != domain.JobQueued || reloaded.ApprovalID != nil {
		t.Fatalf("job must remain queued with nil ApprovalID on approval create failure; got state=%q approval_id=%v", reloaded.State, reloaded.ApprovalID)
	}
	depAprID := approvalGateApprovalID(depGate.ID)
	if _, _, err := h.svc.GetApproval(ctx, depAprID); controlErrorCode(err) != ErrCodeNotFound {
		t.Fatalf("expected missing approval %s after create failure, got err=%v", depAprID, err)
	}

	// Clearing the fault and retrying activation creates the approval and links the job cleanly.
	transitioned, err := h.svc.activateApprovalGate(ctx, reloaded)
	if err != nil || !transitioned {
		t.Fatalf("retry activateApprovalGate: transitioned=%t err=%v", transitioned, err)
	}
	activated, _, err := h.svc.GetJob(ctx, depGate.ID)
	if err != nil {
		t.Fatalf("GetJob(activated): %v", err)
	}
	if activated.State != domain.JobAwaitingApproval || activated.ApprovalID == nil || *activated.ApprovalID != depAprID {
		t.Fatalf("expected awaiting_approval with ApprovalID=%q, got state=%q approval_id=%v", depAprID, activated.State, activated.ApprovalID)
	}
	if apr, _, err := h.svc.GetApproval(ctx, depAprID); err != nil || apr.Status != domain.ApprovalPending {
		t.Fatalf("expected pending approval %s, got %+v err=%v", depAprID, apr, err)
	}
}

func TestActivateApprovalGateInvalidatesApprovalOnConcurrentCancel(t *testing.T) {
	ctx := context.Background()
	h, _, _, _ := setupJobDepsHarness(t)

	res, err := h.svc.CreateJobBatch(ctx, MutateOptions{IdempotencyKey: "batch-race-cancel", TenantID: "tenant-a"}, JobBatchRequest{
		Items: []JobBatchItem{
			{Key: "upstream", Kind: domain.JobKindApprovalGate, Job: makeApprovalGateJob("tenant-a", "race-up", nil)},
			{Key: "gate", Kind: domain.JobKindApprovalGate, Job: makeApprovalGateJob("tenant-a", "race-gate", nil), DependsOn: []JobBatchDependency{{BatchKey: "upstream"}}},
		},
	})
	if err != nil {
		t.Fatalf("CreateJobBatch: %v", err)
	}
	staleGate := res.Items[1].Job
	if staleGate.State != domain.JobQueued {
		t.Fatalf("expected queued gate, got %q", staleGate.State)
	}

	// Concurrently cancel the gate before activateApprovalGate commits PutJob with stale revision.
	if _, _, err := h.svc.CancelJob(ctx, MutateOptions{IdempotencyKey: "cancel-race", TenantID: "tenant-a"}, staleGate.ID); err != nil {
		t.Fatalf("CancelJob: %v", err)
	}
	transitioned, err := h.svc.activateApprovalGate(ctx, staleGate)
	if err != nil || transitioned {
		t.Fatalf("activateApprovalGate on concurrently cancelled job: transitioned=%t err=%v", transitioned, err)
	}
	aprID := approvalGateApprovalID(staleGate.ID)
	apr, _, err := h.svc.GetApproval(ctx, aprID)
	if err != nil {
		t.Fatalf("GetApproval(%s): %v", aprID, err)
	}
	if apr.Status != domain.ApprovalRejected {
		t.Fatalf("expected pre-created approval to be invalidated to rejected on concurrent cancel, got %q", apr.Status)
	}
}
