package nodeapi

import (
	"context"
	"encoding/json"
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
