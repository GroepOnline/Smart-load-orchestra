package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func seedJobAndAttemptForRetryReconcile(t *testing.T, env *nodeTestEnv, poolID, sysID string, policy *domain.RetryPolicy, attemptCount int64) (string, string) {
	t.Helper()
	ctx := context.Background()
	attemptID, jobID := env.id(t, domain.KindAttempt), env.id(t, domain.KindJob)
	now := env.clock.Now().UTC()
	job := domain.Job{
		ID: jobID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		TenantID:       "tenant-retry",
		PoolID:         poolID,
		SourceID:       env.id(t, domain.KindSource),
		ProfileID:      env.id(t, domain.KindExecutionProfile),
		Priority:       1,
		TrustTier:      "trusted",
		HandoffMode:    domain.HandoffJITEphemeral,
		EstimatedUnits: 1,
		IdempotencyKey: "job-retry-" + jobID,
		State:          domain.JobRunning,
		RetryPolicy:    policy,
		AttemptCount:   attemptCount,
	}
	rawJob, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindJob, rawJob); err != nil {
		t.Fatal(err)
	}
	att := domain.Attempt{
		ID: attemptID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		JobID:            jobID,
		SystemID:         sysID,
		FenceToken:       1,
		LeaseExpiresAtMs: now.Add(time.Minute).UnixMilli(),
		HandoffMode:      domain.HandoffJITEphemeral,
		IsolationClass:   "moby-rootless",
		EstimatedUnits:   1,
		State:            domain.AttemptRunning,
	}
	rawAtt, err := json.Marshal(att)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindAttempt, rawAtt); err != nil {
		t.Fatal(err)
	}
	return jobID, attemptID
}

func runAttemptToOutcome(t *testing.T, env *nodeTestEnv, poolID, sysID, jobID, attemptID string, outcomeClass string) Attempt {
	t.Helper()
	ctx := context.Background()
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)
	claimRaw := []byte(`{"attempt_id":"` + attemptID + `"}`)
	claimed, _, _, err := env.svc.ClaimLease(ctx, sysID, "claim-"+attemptID, claimRaw, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	completeRaw := []byte(`{"exit_code":1,"outcome_class":"` + outcomeClass + `","measured_usage":1}`)
	measured := int64(1)
	completed, _, _, err := env.svc.CompleteAttemptWithOutcomeClass(
		ctx, sysID, attemptID, claimed.FenceToken, 1, outcomeClass, "", &measured, nil, nil, "complete-"+attemptID, completeRaw,
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := env.svc.ReconcileBudgetActions(ctx, env.svc.cfg.SettlementRetryInterval); err != nil {
		t.Fatalf("reconcile budget actions: %v", err)
	}
	if err := env.svc.reconcileTerminalAttempt(ctx, completed); err != nil {
		t.Fatalf("reconcile terminal attempt: %v", err)
	}
	return completed
}

func loadCanonicalJob(t *testing.T, env *nodeTestEnv, jobID string) domain.Job {
	t.Helper()
	raw, _, err := env.entities.Load(context.Background(), domain.KindJob, jobID)
	if err != nil {
		t.Fatal(err)
	}
	var job domain.Job
	if err := json.Unmarshal(raw, &job); err != nil {
		t.Fatal(err)
	}
	return job
}

func TestReconcileRetryableFailureSchedulesRetryWaitAndIndex(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	initialDelay := int64(5000)
	jitter := 0.0
	policy := &domain.RetryPolicy{
		MaxAttempts:    3,
		InitialDelayMs: &initialDelay,
		JitterRatio:    &jitter,
	}
	jobID, attemptID := seedJobAndAttemptForRetryReconcile(t, env, poolID, sysID, policy, 0)
	completed := runAttemptToOutcome(t, env, poolID, sysID, jobID, attemptID, string(domain.OutcomeClassInfraError))

	got := loadCanonicalJob(t, env, jobID)
	if got.State != domain.JobRetryWait {
		t.Fatalf("job state=%s, want retry_wait", got.State)
	}
	if got.AttemptCount != 1 {
		t.Fatalf("attempt_count=%d, want 1", got.AttemptCount)
	}
	if got.NextRetryAt == nil {
		t.Fatal("next_retry_at must be set in retry_wait")
	}
	wantNext := env.clock.Now().UTC().Add(5 * time.Second)
	if !got.NextRetryAt.Equal(wantNext) {
		t.Fatalf("next_retry_at=%s, want %s", got.NextRetryAt, wantNext)
	}

	// Due index must not return the job before next_retry_at, and must return it at next_retry_at.
	dueBefore, err := env.entities.ListDueJobRetryIDs(ctx, wantNext.Add(-time.Millisecond), 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(dueBefore) != 0 {
		t.Fatalf("unexpected early due retries: %v", dueBefore)
	}
	dueAt, err := env.entities.ListDueJobRetryIDs(ctx, wantNext, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(dueAt) != 1 || dueAt[0] != jobID {
		t.Fatalf("due retries=%v, want [%s]", dueAt, jobID)
	}

	// Duplicate reconciliation must be idempotent.
	if err := env.svc.reconcileTerminalAttempt(ctx, completed); err != nil {
		t.Fatalf("duplicate reconciliation failed: %v", err)
	}
	gotAgain := loadCanonicalJob(t, env, jobID)
	if gotAgain.Revision != got.Revision || gotAgain.AttemptCount != 1 {
		t.Fatalf("duplicate reconciliation mutated job: rev %d->%d count=%d", got.Revision, gotAgain.Revision, gotAgain.AttemptCount)
	}
}

func TestReconcileNonRetryableOrExhaustedFailureTransitionsToFailed(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	initialDelay := int64(2000)
	policy := &domain.RetryPolicy{
		MaxAttempts:    3,
		InitialDelayMs: &initialDelay,
	}

	// Non-retryable outcome class "failed" must transition immediately to terminal failed.
	nonRetryJobID, nonRetryAttID := seedJobAndAttemptForRetryReconcile(t, env, poolID, sysID, policy, 0)
	runAttemptToOutcome(t, env, poolID, sysID, nonRetryJobID, nonRetryAttID, string(domain.OutcomeClassFailed))
	nonRetryJob := loadCanonicalJob(t, env, nonRetryJobID)
	if nonRetryJob.State != domain.JobFailed || nonRetryJob.AttemptCount != 1 || nonRetryJob.NextRetryAt != nil {
		t.Fatalf("non-retryable job=%+v, want failed count=1 next_retry_at=nil", nonRetryJob)
	}

	// Exhausted retry budget (attempt_count=2, max_attempts=3) must transition to terminal failed.
	exhaustedJobID, exhaustedAttID := seedJobAndAttemptForRetryReconcile(t, env, poolID, sysID, policy, 2)
	runAttemptToOutcome(t, env, poolID, sysID, exhaustedJobID, exhaustedAttID, string(domain.OutcomeClassInfraError))
	exhaustedJob := loadCanonicalJob(t, env, exhaustedJobID)
	if exhaustedJob.State != domain.JobFailed || exhaustedJob.AttemptCount != 3 || exhaustedJob.NextRetryAt != nil {
		t.Fatalf("exhausted job=%+v, want failed count=3 next_retry_at=nil", exhaustedJob)
	}

	due, err := env.entities.ListDueJobRetryIDs(ctx, env.clock.Now().UTC().Add(time.Hour), 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(due) != 0 {
		t.Fatalf("terminal failed jobs must not be in retry index: %v", due)
	}
}

type flakyRetryOutbox struct {
	domain.EventOutbox
	failRetryScheduled bool
	retryEvents        []domain.Event
}

func (f *flakyRetryOutbox) Append(ctx context.Context, ev domain.Event) error {
	if ev.Type == "job.retry_scheduled" {
		if f.failRetryScheduled {
			return errors.New("injected outbox append failure")
		}
		f.retryEvents = append(f.retryEvents, ev)
	}
	return f.EventOutbox.Append(ctx, ev)
}

func TestReconcileRetryableFailurePropagatesOutboxErrorAndRepublishesOnRetry(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	outbox := &flakyRetryOutbox{
		EventOutbox:        env.svc.deps.Outbox,
		failRetryScheduled: true,
	}
	env.svc.deps.Outbox = outbox

	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	policy := &domain.RetryPolicy{
		MaxAttempts:    3,
		InitialDelayMs: new(int64(5000)),
		JitterRatio:    new(0.0),
	}
	jobID, attemptID := seedJobAndAttemptForRetryReconcile(t, env, poolID, sysID, policy, 0)
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)
	claimRaw := []byte(`{"attempt_id":"` + attemptID + `"}`)
	claimed, _, _, err := env.svc.ClaimLease(ctx, sysID, "claim-"+attemptID, claimRaw, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	completeRaw := []byte(`{"exit_code":1,"outcome_class":"infra_error","measured_usage":1}`)
	measured := int64(1)
	completed, _, _, err := env.svc.CompleteAttemptWithOutcomeClass(
		ctx, sysID, attemptID, claimed.FenceToken, 1, string(domain.OutcomeClassInfraError), "", &measured, nil, nil, "complete-"+attemptID, completeRaw,
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := env.svc.ReconcileBudgetActions(ctx, env.svc.cfg.SettlementRetryInterval); err != nil {
		t.Fatalf("reconcile budget actions: %v", err)
	}

	// First reconciliation must propagate the outbox append failure.
	if err := env.svc.reconcileTerminalAttempt(ctx, completed); err == nil {
		t.Fatal("expected outbox append error to propagate from reconcileTerminalAttempt")
	}
	saved := loadCanonicalJob(t, env, jobID)
	if saved.State != domain.JobRetryWait {
		t.Fatalf("job state=%s, want retry_wait", saved.State)
	}
	if len(outbox.retryEvents) != 0 {
		t.Fatalf("retryEvents=%d, want 0 while outbox failing", len(outbox.retryEvents))
	}

	// Retry reconciliation after outbox recovers: must republish job.retry_scheduled without mutating job.
	outbox.failRetryScheduled = false
	if err := env.svc.reconcileTerminalAttempt(ctx, completed); err != nil {
		t.Fatalf("retry reconciliation after outbox recovery failed: %v", err)
	}
	if len(outbox.retryEvents) != 1 {
		t.Fatalf("retryEvents=%d, want 1 after outbox recovery", len(outbox.retryEvents))
	}
	after := loadCanonicalJob(t, env, jobID)
	if after.Revision != saved.Revision || after.AttemptCount != saved.AttemptCount {
		t.Fatalf("retry reconciliation mutated job: rev %d->%d count %d->%d", saved.Revision, after.Revision, saved.AttemptCount, after.AttemptCount)
	}
}

type flakyRetryIndexEntityStore struct {
	domain.EntityStore
	saver       jobAdmissionSaver
	enqueuer    jobRetryIndexEnqueuer
	failEnqueue bool
}

func (f *flakyRetryIndexEntityStore) SaveJobAdmission(ctx context.Context, payload json.RawMessage, ifMatch int64, tenantID, oldClass, newClass string) (int64, error) {
	return f.saver.SaveJobAdmission(ctx, payload, ifMatch, tenantID, oldClass, newClass)
}

func (f *flakyRetryIndexEntityStore) EnqueueJobRetry(ctx context.Context, jobID string, nextRetryAt time.Time) error {
	if f.failEnqueue {
		return errors.New("injected retry index enqueue failure")
	}
	return f.enqueuer.EnqueueJobRetry(ctx, jobID, nextRetryAt)
}

func TestReconcileRetryableFailureRollsBackWhenRetryIndexEnqueueFails(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	flakyStore := &flakyRetryIndexEntityStore{
		EntityStore: env.entities,
		saver:       env.entities,
		enqueuer:    env.entities,
		failEnqueue: true,
	}
	env.svc.deps.Entities = flakyStore

	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	policy := &domain.RetryPolicy{
		MaxAttempts:    3,
		InitialDelayMs: new(int64(5000)),
		JitterRatio:    new(0.0),
	}
	jobID, attemptID := seedJobAndAttemptForRetryReconcile(t, env, poolID, sysID, policy, 0)
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)
	claimRaw := []byte(`{"attempt_id":"` + attemptID + `"}`)
	claimed, _, _, err := env.svc.ClaimLease(ctx, sysID, "claim-"+attemptID, claimRaw, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	completeRaw := []byte(`{"exit_code":1,"outcome_class":"infra_error","measured_usage":1}`)
	measured := int64(1)
	completed, _, _, err := env.svc.CompleteAttemptWithOutcomeClass(
		ctx, sysID, attemptID, claimed.FenceToken, 1, string(domain.OutcomeClassInfraError), "", &measured, nil, nil, "complete-"+attemptID, completeRaw,
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := env.svc.ReconcileBudgetActions(ctx, env.svc.cfg.SettlementRetryInterval); err != nil {
		t.Fatalf("reconcile budget actions: %v", err)
	}

	// Failed retry index write must roll back the canonical job instead of stranding it in retry_wait.
	if err := env.svc.reconcileTerminalAttempt(ctx, completed); err == nil {
		t.Fatal("expected retry index enqueue failure to propagate")
	}
	rolledBack := loadCanonicalJob(t, env, jobID)
	if rolledBack.State != domain.JobRunning || rolledBack.AttemptCount != 0 || rolledBack.NextRetryAt != nil {
		t.Fatalf("expected job rolled back to running, got state=%s attempt_count=%d next_retry_at=%v", rolledBack.State, rolledBack.AttemptCount, rolledBack.NextRetryAt)
	}

	// Once the retry index recovers, replaying reconciliation commits retry_wait and indexes it.
	flakyStore.failEnqueue = false
	if err := env.svc.reconcileTerminalAttempt(ctx, completed); err != nil {
		t.Fatalf("reconcile after retry index recovery failed: %v", err)
	}
	recovered := loadCanonicalJob(t, env, jobID)
	if recovered.State != domain.JobRetryWait || recovered.NextRetryAt == nil {
		t.Fatalf("expected retry_wait after recovery, got state=%s next_retry_at=%v", recovered.State, recovered.NextRetryAt)
	}
	due, err := env.entities.ListDueJobRetryIDs(ctx, recovered.NextRetryAt.Add(time.Second), 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(due) != 1 || due[0] != jobID {
		t.Fatalf("expected job %q in retry index after recovery, got %v", jobID, due)
	}
}

func TestReconcileExistingRetryWaitPreservesOriginalDelayAfterUpdatedAtChanges(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	outbox := &flakyRetryOutbox{
		EventOutbox:        env.svc.deps.Outbox,
		failRetryScheduled: true,
	}
	env.svc.deps.Outbox = outbox

	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	policy := &domain.RetryPolicy{
		MaxAttempts:    3,
		InitialDelayMs: new(int64(5000)),
		JitterRatio:    new(0.5),
	}
	jobID, attemptID := seedJobAndAttemptForRetryReconcile(t, env, poolID, sysID, policy, 0)
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)
	claimRaw := []byte(`{"attempt_id":"` + attemptID + `"}`)
	claimed, _, _, err := env.svc.ClaimLease(ctx, sysID, "claim-"+attemptID, claimRaw, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	completeRaw := []byte(`{"exit_code":1,"outcome_class":"infra_error","measured_usage":1}`)
	measured := int64(1)
	completed, _, _, err := env.svc.CompleteAttemptWithOutcomeClass(
		ctx, sysID, attemptID, claimed.FenceToken, 1, string(domain.OutcomeClassInfraError), "", &measured, nil, nil, "complete-"+attemptID, completeRaw,
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := env.svc.ReconcileBudgetActions(ctx, env.svc.cfg.SettlementRetryInterval); err != nil {
		t.Fatalf("reconcile budget actions: %v", err)
	}
	if err := env.svc.reconcileTerminalAttempt(ctx, completed); err == nil {
		t.Fatal("expected outbox append error on first reconcile")
	}

	saved := loadCanonicalJob(t, env, jobID)
	if saved.NextRetryAt == nil {
		t.Fatal("expected next_retry_at set")
	}
	origDelayMs := saved.NextRetryAt.Sub(saved.UpdatedAt).Milliseconds()
	if origDelayMs <= 0 {
		t.Fatalf("expected positive original delay, got %d", origDelayMs)
	}

	// Simulate a later write advancing UpdatedAt past NextRetryAt without changing NextRetryAt.
	mutated := saved
	mutated.Revision = saved.Revision + 1
	mutated.UpdatedAt = saved.NextRetryAt.Add(10 * time.Second)
	rawMutated, err := json.Marshal(mutated)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := env.entities.SaveJobAdmission(ctx, rawMutated, saved.Revision, mutated.TenantID, nodeJobAdmissionClass(domain.JobRetryWait), nodeJobAdmissionClass(domain.JobRetryWait)); err != nil {
		t.Fatalf("save mutated UpdatedAt: %v", err)
	}

	outbox.failRetryScheduled = false
	if err := env.svc.reconcileTerminalAttempt(ctx, completed); err != nil {
		t.Fatalf("replay reconcile failed: %v", err)
	}
	if len(outbox.retryEvents) != 1 {
		t.Fatalf("retryEvents=%d, want 1", len(outbox.retryEvents))
	}
	gotDelayMs, ok := outbox.retryEvents[0].Data["delay_ms"].(int64)
	if !ok {
		t.Fatalf("delay_ms type=%T, want int64", outbox.retryEvents[0].Data["delay_ms"])
	}
	if gotDelayMs != origDelayMs {
		t.Fatalf("replayed delay_ms=%d, want originally scheduled %d", gotDelayMs, origDelayMs)
	}
}
