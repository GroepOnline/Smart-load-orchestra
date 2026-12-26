package nodeapi

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func createLifecyclePool(t *testing.T, env *nodeTestEnv) string {
	t.Helper()
	poolID := env.id(t, domain.KindPool)
	now := env.clock.Now().UTC()
	pool := domain.Pool{
		Envelope: domain.Envelope{ID: poolID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Name:     "lifecycle",
		Tiers:    []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
	}
	raw, err := json.Marshal(pool)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(context.Background(), domain.KindPool, raw); err != nil {
		t.Fatal(err)
	}
	return poolID
}

func createLifecycleCanonicalPair(t *testing.T, env *nodeTestEnv, poolID, sysID string) (string, string, redisstore.OfferedAttempt) {
	t.Helper()
	return createLifecycleCanonicalPairWithPreOfferHook(t, env, poolID, sysID, nil)
}

func createLifecycleCanonicalPairWithPreOfferHook(t *testing.T, env *nodeTestEnv, poolID, sysID string, beforeOffer func(jobID, attemptID string)) (string, string, redisstore.OfferedAttempt) {
	t.Helper()
	ctx := context.Background()
	jobID, attemptID := env.id(t, domain.KindJob), env.id(t, domain.KindAttempt)
	now := env.clock.Now().UTC()
	job := domain.Job{
		Envelope:       domain.Envelope{ID: jobID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		TenantID:       "tenant-a",
		PoolID:         poolID,
		SourceID:       env.id(t, domain.KindSource),
		ProfileID:      env.id(t, domain.KindExecutionProfile),
		Priority:       1,
		TrustTier:      "trusted",
		HandoffMode:    domain.HandoffJITEphemeral,
		EstimatedUnits: 1,
		IdempotencyKey: "lifecycle-" + attemptID,
		State:          domain.JobQueued,
	}
	raw, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindJob, raw); err != nil {
		t.Fatal(err)
	}
	if beforeOffer != nil {
		beforeOffer(jobID, attemptID)
	}

	offer, err := env.store.OfferAttempt(ctx, redisstore.OfferAttemptInput{
		PoolID: poolID, SystemID: sysID, AttemptID: attemptID, JobID: jobID,
		HandoffMode: domain.HandoffJITEphemeral, Isolation: "moby-rootless", EstimatedUnits: 1,
		Resources: domain.Resources{CPUMillis: 100, MemoryBytes: 100}, AcceptTTL: 30 * time.Second,
	}, redisstore.Pin{})
	if err != nil {
		t.Fatalf("offer attempt: %v", err)
	}
	attempt := domain.Attempt{
		Envelope:         domain.Envelope{ID: attemptID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		JobID:            jobID,
		SystemID:         sysID,
		FenceToken:       offer.FenceToken,
		LeaseExpiresAtMs: offer.LeaseExpiresAtMs,
		HandoffMode:      domain.HandoffJITEphemeral,
		IsolationClass:   "moby-rootless",
		EstimatedUnits:   1,
		State:            domain.AttemptOffered,
	}
	raw, err = json.Marshal(attempt)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindAttempt, raw); err != nil {
		t.Fatal(err)
	}
	if err := env.store.EnqueueBudgetAction(ctx, poolID, attemptID, env.clock.Now().UnixMilli(), redisstore.Pin{}); err != nil {
		t.Fatalf("enqueue offered lifecycle: %v", err)
	}
	return jobID, attemptID, offer
}

func loadLifecycleEntity[T any](t *testing.T, env *nodeTestEnv, kind domain.EntityKind, id string) T {
	t.Helper()
	raw, _, err := env.entities.Load(context.Background(), kind, id)
	if err != nil {
		t.Fatal(err)
	}
	var out T
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func reconcileLifecycleOnce(t *testing.T, env *nodeTestEnv) int {
	t.Helper()
	processed, err := env.svc.ReconcileBudgetActions(context.Background(), 10*time.Millisecond)
	if err != nil {
		t.Fatalf("reconcile lifecycle actions: %v", err)
	}
	return processed
}

func claimLifecycleAttempt(t *testing.T, env *nodeTestEnv, sysID, attemptID string) Attempt {
	t.Helper()
	att, status, _, err := env.svc.ClaimLease(context.Background(), sysID, "claim-"+attemptID, []byte(`{"attempt_id":"`+attemptID+`"}`), attemptID)
	if err != nil || status != 200 {
		t.Fatalf("claim status=%d err=%v", status, err)
	}
	return att
}

func TestLifecycleProjectionCatchesUpAfterClaimAndFirstRenew(t *testing.T) {
	env := newNodeTestEnv(t)
	poolID := createLifecyclePool(t, env)
	sysID := env.createSystemInPool(t, domain.SystemOnline, poolID)
	jobID, attemptID, offer := createLifecycleCanonicalPair(t, env, poolID, sysID)

	claimed := claimLifecycleAttempt(t, env, sysID, attemptID)
	if _, status, _, err := env.svc.RenewLease(context.Background(), sysID, attemptID, claimed.FenceToken, "renew-"+attemptID, []byte(`{}`)); err != nil || status != 200 {
		t.Fatalf("renew status=%d err=%v", status, err)
	}

	beforeJob := loadLifecycleEntity[domain.Job](t, env, domain.KindJob, jobID)
	beforeAttempt := loadLifecycleEntity[domain.Attempt](t, env, domain.KindAttempt, attemptID)
	if beforeJob.State != domain.JobQueued || beforeAttempt.State != domain.AttemptOffered {
		t.Fatalf("pre-reconciliation canonical states=%s/%s, want queued/offered", beforeJob.State, beforeAttempt.State)
	}

	restarted, err := NewService(env.svc.cfg, env.svc.deps)
	if err != nil {
		t.Fatal(err)
	}
	processed, err := restarted.ReconcileBudgetActions(context.Background(), 10*time.Millisecond)
	if err != nil || processed != 1 {
		t.Fatalf("restarted processed=%d err=%v, want one attempt obligation", processed, err)
	}
	job := loadLifecycleEntity[domain.Job](t, env, domain.KindJob, jobID)
	attempt := loadLifecycleEntity[domain.Attempt](t, env, domain.KindAttempt, attemptID)
	runtimeAttempt, err := env.svc.readAttempt(context.Background(), poolID, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	if job.State != domain.JobRunning || job.Revision != 2 {
		t.Fatalf("job=%+v, want running revision 2", job)
	}
	if attempt.State != domain.AttemptRunning || attempt.FenceToken != runtimeAttempt.FenceToken || attempt.LeaseExpiresAtMs != runtimeAttempt.LeaseExpiresAtMs {
		t.Fatalf("attempt=%+v runtime=%+v, want exact running projection", attempt, runtimeAttempt)
	}
	if attempt.LeaseExpiresAtMs == offer.LeaseExpiresAtMs {
		t.Fatal("running projection kept the accept lease deadline")
	}
	if pending, err := env.store.PendingBudgetActions(context.Background(), poolID, 10); err != nil || len(pending) != 0 {
		t.Fatalf("pending=%v err=%v, want acknowledged", pending, err)
	}
}

func TestLifecycleProjectionAdvancesOfferedWithoutClaimEvidence(t *testing.T) {
	env := newNodeTestEnv(t)
	poolID := createLifecyclePool(t, env)
	sysID := env.createSystemInPool(t, domain.SystemOnline, poolID)
	jobID, attemptID, offer := createLifecycleCanonicalPair(t, env, poolID, sysID)

	if processed := reconcileLifecycleOnce(t, env); processed != 1 {
		t.Fatalf("processed=%d, want one", processed)
	}
	job := loadLifecycleEntity[domain.Job](t, env, domain.KindJob, jobID)
	attempt := loadLifecycleEntity[domain.Attempt](t, env, domain.KindAttempt, attemptID)
	if job.State != domain.JobDispatching || attempt.State != domain.AttemptOffered {
		t.Fatalf("states=%s/%s, want dispatching/offered", job.State, attempt.State)
	}
	if attempt.FenceToken != offer.FenceToken || attempt.LeaseExpiresAtMs != offer.LeaseExpiresAtMs {
		t.Fatalf("offered projection=%+v, want original offer %#v", attempt, offer)
	}
}

func TestLifecycleProjectionReconcilesClaimedLeaseLossWithoutFabricatingStart(t *testing.T) {
	env := newNodeTestEnv(t)
	poolID := createLifecyclePool(t, env)
	sysID := env.createSystemInPool(t, domain.SystemOnline, poolID)
	jobID, attemptID, _ := createLifecycleCanonicalPair(t, env, poolID, sysID)
	claimLifecycleAttempt(t, env, sysID, attemptID)

	env.clock.Advance(46 * time.Second)
	if reaped, err := env.store.ReapExpiredLeases(context.Background(), poolID, 10, redisstore.Pin{}); err != nil || len(reaped) != 1 {
		t.Fatalf("reaped=%v err=%v", reaped, err)
	}
	if processed := reconcileLifecycleOnce(t, env); processed != 1 {
		t.Fatalf("processed=%d, want one", processed)
	}
	job := loadLifecycleEntity[domain.Job](t, env, domain.KindJob, jobID)
	attempt := loadLifecycleEntity[domain.Attempt](t, env, domain.KindAttempt, attemptID)
	runtimeAttempt, err := env.svc.readAttempt(context.Background(), poolID, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	if job.State != domain.JobReconciling || attempt.State != domain.AttemptReconciling {
		t.Fatalf("states=%s/%s, want reconciling/reconciling", job.State, attempt.State)
	}
	if attempt.FenceToken != runtimeAttempt.FenceToken {
		t.Fatalf("canonical fence=%d runtime fence=%d, want exact loss fencing", attempt.FenceToken, runtimeAttempt.FenceToken)
	}
}

func TestLifecycleProjectionDefersIdentityConflictAndKeepsObligation(t *testing.T) {
	env := newNodeTestEnv(t)
	poolID := createLifecyclePool(t, env)
	sysID := env.createSystemInPool(t, domain.SystemOnline, poolID)
	_, attemptID, _ := createLifecycleCanonicalPair(t, env, poolID, sysID)

	raw, revision, err := env.entities.Load(context.Background(), domain.KindAttempt, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	var canonical domain.Attempt
	if err := json.Unmarshal(raw, &canonical); err != nil {
		t.Fatal(err)
	}
	canonical.JobID = env.id(t, domain.KindJob)
	mutated, err := json.Marshal(canonical)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := env.entities.Save(context.Background(), domain.KindAttempt, mutated, revision); err != nil {
		t.Fatal(err)
	}

	processed, err := env.svc.ReconcileBudgetActions(context.Background(), 10*time.Millisecond)
	if err == nil || !strings.Contains(err.Error(), "identity conflicts") || processed != 0 {
		t.Fatalf("processed=%d err=%v, want deferred identity conflict", processed, err)
	}
	env.clock.Advance(11 * time.Millisecond)
	pending, err := env.store.PendingBudgetActions(context.Background(), poolID, 10)
	if err != nil || len(pending) != 1 || pending[0] != attemptID {
		t.Fatalf("pending=%v err=%v, want obligation retained", pending, err)
	}
}

func TestLifecycleProjectionDefersMissingCanonicalAttemptWhenJobExists(t *testing.T) {
	env := newNodeTestEnv(t)
	poolID := createLifecyclePool(t, env)
	sysID := env.createSystemInPool(t, domain.SystemOnline, poolID)
	_, attemptID, _ := createLifecycleCanonicalPair(t, env, poolID, sysID)

	raw, revision, err := env.entities.Load(context.Background(), domain.KindAttempt, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	var canonical domain.Attempt
	if err := json.Unmarshal(raw, &canonical); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Remove(context.Background(), domain.KindAttempt, attemptID, revision); err != nil {
		t.Fatal(err)
	}

	processed, err := env.svc.ReconcileBudgetActions(context.Background(), 10*time.Millisecond)
	if err == nil || !strings.Contains(err.Error(), "not yet durable") || processed != 0 {
		t.Fatalf("processed=%d err=%v, want missing canonical projection deferred", processed, err)
	}
	env.clock.Advance(11 * time.Millisecond)
	pending, err := env.store.PendingBudgetActions(context.Background(), poolID, 10)
	if err != nil || len(pending) != 1 || pending[0] != attemptID {
		t.Fatalf("pending=%v err=%v, want obligation retained", pending, err)
	}
}

func TestLifecycleProjectionDoesNotRewindTerminalCanonicalAttempt(t *testing.T) {
	env := newNodeTestEnv(t)
	poolID := createLifecyclePool(t, env)
	sysID := env.createSystemInPool(t, domain.SystemOnline, poolID)
	jobID, attemptID, _ := createLifecycleCanonicalPair(t, env, poolID, sysID)

	raw, revision, err := env.entities.Load(context.Background(), domain.KindAttempt, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	var canonical domain.Attempt
	if err := json.Unmarshal(raw, &canonical); err != nil {
		t.Fatal(err)
	}
	usage, duration := int64(1), int64(1)
	logComplete := true
	canonical.State = domain.AttemptSucceeded
	canonical.MeasuredUsage = &usage
	canonical.MeasuredDurationMS = &duration
	canonical.LogComplete = &logComplete
	mutated, err := json.Marshal(canonical)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := env.entities.Save(context.Background(), domain.KindAttempt, mutated, revision); err != nil {
		t.Fatal(err)
	}

	processed, err := env.svc.ReconcileBudgetActions(context.Background(), 10*time.Millisecond)
	if err == nil || !strings.Contains(err.Error(), "already has terminal state") || processed != 0 {
		t.Fatalf("processed=%d err=%v, want terminal conflict deferred", processed, err)
	}
	attempt := loadLifecycleEntity[domain.Attempt](t, env, domain.KindAttempt, attemptID)
	job := loadLifecycleEntity[domain.Job](t, env, domain.KindJob, jobID)
	if attempt.State != domain.AttemptSucceeded || job.State != domain.JobQueued {
		t.Fatalf("states=%s/%s, terminal attempt must not rewind and stale job projection must not advance", attempt.State, job.State)
	}
	env.clock.Advance(11 * time.Millisecond)
	pending, err := env.store.PendingBudgetActions(context.Background(), poolID, 10)
	if err != nil || len(pending) != 1 || pending[0] != attemptID {
		t.Fatalf("pending=%v err=%v, want conflicting obligation retained", pending, err)
	}
}

func TestTerminalReconciliationReplaysCanonicalJobLifecycle(t *testing.T) {
	env := newNodeTestEnv(t)
	poolID := createLifecyclePool(t, env)
	sysID := env.createSystemInPool(t, domain.SystemOnline, poolID)
	jobID, attemptID, _ := createLifecycleCanonicalPair(t, env, poolID, sysID)
	claimed := claimLifecycleAttempt(t, env, sysID, attemptID)
	if _, status, _, err := env.svc.RenewLease(context.Background(), sysID, attemptID, claimed.FenceToken, "terminal-renew-"+attemptID, []byte(`{}`)); err != nil || status != 200 {
		t.Fatalf("renew status=%d err=%v", status, err)
	}
	measured := int64(1)
	if _, status, _, err := env.svc.CompleteAttempt(context.Background(), sysID, attemptID, claimed.FenceToken, 0, &measured, "terminal-complete-"+attemptID, []byte(`{"exit_code":0,"measured_usage":1}`)); err != nil || status != 200 {
		t.Fatalf("complete status=%d err=%v", status, err)
	}

	before := loadLifecycleEntity[domain.Job](t, env, domain.KindJob, jobID)
	if before.State != domain.JobQueued {
		t.Fatalf("pre-reconciliation job state=%s, want queued", before.State)
	}
	if processed := reconcileLifecycleOnce(t, env); processed != 1 {
		t.Fatalf("processed=%d, want one terminal obligation", processed)
	}
	job := loadLifecycleEntity[domain.Job](t, env, domain.KindJob, jobID)
	attempt := loadLifecycleEntity[domain.Attempt](t, env, domain.KindAttempt, attemptID)
	if job.State != domain.JobSucceeded || job.Revision != 2 {
		t.Fatalf("job=%+v, want succeeded revision 2", job)
	}
	if attempt.State != domain.AttemptSucceeded || attempt.MeasuredUsage == nil || *attempt.MeasuredUsage != 1 {
		t.Fatalf("attempt=%+v, want measured terminal success", attempt)
	}
}

func TestTerminalLifecycleRejectsSuccessWithoutClaimEvidence(t *testing.T) {
	job := domain.Job{State: domain.JobQueued}
	att := Attempt{ID: "att_missing_claim", State: domain.AttemptSucceeded}
	if err := advanceJobTerminalLifecycle(&job, att); err == nil || !strings.Contains(err.Error(), "lacks exact claim evidence") {
		t.Fatalf("success without claim err=%v, want fail-closed evidence error", err)
	}
	att.State = domain.AttemptCancelled
	if err := advanceJobTerminalLifecycle(&job, att); err != nil {
		t.Fatalf("unclaimed cancellation must remain legal: %v", err)
	}
	if job.State != domain.JobCancelled {
		t.Fatalf("job state=%s, want cancelled", job.State)
	}
}

func TestCanonicalAttemptLifecycleMutationBoundaries(t *testing.T) {
	base := domain.Attempt{State: domain.AttemptOffered, LeaseExpiresAtMs: 100, FenceToken: 1}

	missingClaim := base
	if _, err := canonicalAttemptLifecycleMutation(&missingClaim, Attempt{ID: "att_boundary", State: domain.AttemptClaimed}); err == nil || !strings.Contains(err.Error(), "lacks exact claim timestamp") {
		t.Fatalf("missing claim timestamp err=%v, want fail-closed evidence error", err)
	}

	newerCanonical := base
	newerCanonical.State = domain.AttemptRunning
	changed, err := canonicalAttemptLifecycleMutation(&newerCanonical, Attempt{ID: "att_boundary", State: domain.AttemptClaimed, claimedAtMs: 1, FenceToken: 1, LeaseExpiresAtMs: 100})
	if err != nil || changed {
		t.Fatalf("stale claimed projection changed=%v err=%v, want no-op", changed, err)
	}
	if newerCanonical.State != domain.AttemptRunning {
		t.Fatalf("stale projection rewound canonical state to %s", newerCanonical.State)
	}

	missingReconcile := base
	missingReconcile.State = domain.AttemptClaimed
	if _, err := canonicalAttemptLifecycleMutation(&missingReconcile, Attempt{ID: "att_boundary", State: domain.AttemptReconciling, claimedAtMs: 1}); err == nil || !strings.Contains(err.Error(), "reconciliation timestamp") {
		t.Fatalf("missing reconciliation timestamp err=%v, want fail-closed evidence error", err)
	}
}

func cancelCanonicalLifecycleJob(t *testing.T, env *nodeTestEnv, jobID string) {
	t.Helper()
	raw, revision, err := env.entities.Load(context.Background(), domain.KindJob, jobID)
	if err != nil {
		t.Fatal(err)
	}
	var job domain.Job
	if err := json.Unmarshal(raw, &job); err != nil {
		t.Fatal(err)
	}
	if err := job.Apply(domain.JobCancel); err != nil {
		t.Fatal(err)
	}
	job.Revision = revision + 1
	job.UpdatedAt = env.clock.Now().UTC()
	mutated, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := env.entities.Save(context.Background(), domain.KindJob, mutated, revision); err != nil {
		t.Fatal(err)
	}
}

func TestLifecycleCancellationCancelsUnclaimedOfferAndConvergesTerminal(t *testing.T) {
	env := newNodeTestEnv(t)
	poolID := createLifecyclePool(t, env)
	sysID := env.createSystemInPool(t, domain.SystemOnline, poolID)
	jobID, attemptID, _ := createLifecycleCanonicalPair(t, env, poolID, sysID)
	cancelCanonicalLifecycleJob(t, env, jobID)

	if processed := reconcileLifecycleOnce(t, env); processed != 1 {
		t.Fatalf("processed=%d, want one cancellation propagation pass", processed)
	}
	runtimeAttempt, err := env.svc.readAttempt(context.Background(), poolID, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	if runtimeAttempt.State != domain.AttemptCancelled || runtimeAttempt.OutcomeClass == nil || *runtimeAttempt.OutcomeClass != domain.OutcomeClassCancelled {
		t.Fatalf("runtime attempt=%+v, want cancelled terminal outcome", runtimeAttempt)
	}
	if runtimeAttempt.MeasuredUsage == nil || *runtimeAttempt.MeasuredUsage != 0 {
		t.Fatalf("unclaimed cancellation measured usage=%v, want exact zero", runtimeAttempt.MeasuredUsage)
	}
	if runtimeAttempt.LeaseExpiresAtMs != 0 {
		t.Fatalf("cancelled offer kept lease deadline %d", runtimeAttempt.LeaseExpiresAtMs)
	}
	pending, err := env.store.PendingBudgetActions(context.Background(), poolID, 10)
	if err != nil || len(pending) != 1 || pending[0] != attemptID {
		t.Fatalf("pending=%v err=%v, want terminal obligation retained after stale active ack compare", pending, err)
	}

	if processed := reconcileLifecycleOnce(t, env); processed != 1 {
		t.Fatalf("processed=%d, want one terminal convergence pass", processed)
	}
	attempt := loadLifecycleEntity[domain.Attempt](t, env, domain.KindAttempt, attemptID)
	job := loadLifecycleEntity[domain.Job](t, env, domain.KindJob, jobID)
	if attempt.State != domain.AttemptCancelled || attempt.MeasuredUsage == nil || *attempt.MeasuredUsage != 0 {
		t.Fatalf("canonical attempt=%+v, want zero-usage cancellation", attempt)
	}
	if job.State != domain.JobCancelled {
		t.Fatalf("canonical job state=%s, want cancelled", job.State)
	}
	pending, err = env.store.PendingBudgetActions(context.Background(), poolID, 10)
	if err != nil || len(pending) != 0 {
		t.Fatalf("pending=%v err=%v, want cancellation obligation acknowledged", pending, err)
	}
}

func TestLifecycleCancellationBeforeOfferSurvivesAndConverges(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	poolID := createLifecyclePool(t, env)
	sysID := env.createSystemInPool(t, domain.SystemOnline, poolID)
	var jobID, attemptID string
	jobID, attemptID, _ = createLifecycleCanonicalPairWithPreOfferHook(t, env, poolID, sysID, func(jobID, attemptID string) {
		if state, err := env.store.RequestAttemptCancellation(ctx, poolID, attemptID, jobID, redisstore.Pin{}); err != nil || state != "missing" {
			t.Fatalf("pre-offer cancellation request state=%q err=%v, want missing", state, err)
		}
		cancelCanonicalLifecycleJob(t, env, jobID)
		if state, err := env.store.ActivateAttemptCancellation(ctx, poolID, attemptID, jobID, redisstore.Pin{}); err != nil || state != "missing" {
			t.Fatalf("pre-offer cancellation activation state=%q err=%v, want missing", state, err)
		}
		if processed, err := env.svc.ReconcileBudgetActions(ctx, time.Millisecond); err != nil || processed != 1 {
			t.Fatalf("missing-placeholder cancellation reconciliation processed=%d err=%v, want one deferred obligation", processed, err)
		}
		env.clock.Advance(2 * time.Millisecond)
	})

	processed, err := env.svc.ReconcileBudgetActions(ctx, 10*time.Millisecond)
	if err != nil {
		t.Fatalf("pre-offer cancellation reconciliation: %v", err)
	}
	if processed != 2 {
		t.Fatalf("processed=%d, want cancellation plus terminal convergence", processed)
	}
	runtimeAttempt, err := env.svc.readAttempt(ctx, poolID, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	if runtimeAttempt.State != domain.AttemptCancelled || runtimeAttempt.MeasuredUsage == nil || *runtimeAttempt.MeasuredUsage != 0 {
		t.Fatalf("pre-offer runtime attempt=%+v, want exact zero-use cancellation", runtimeAttempt)
	}
	canonical := loadLifecycleEntity[domain.Attempt](t, env, domain.KindAttempt, attemptID)
	if canonical.State != domain.AttemptCancelled || canonical.MeasuredUsage == nil || *canonical.MeasuredUsage != 0 {
		t.Fatalf("pre-offer canonical attempt=%+v, want exact zero-use cancellation", canonical)
	}
	if job := loadLifecycleEntity[domain.Job](t, env, domain.KindJob, jobID); job.State != domain.JobCancelled {
		t.Fatalf("pre-offer canonical job state=%s, want cancelled", job.State)
	}
	cancelActionsKey, err := redisstore.PoolCancelActionsKey(poolID)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := env.fake.zset(cancelActionsKey)[attemptID]; ok {
		t.Fatal("fulfilled pre-offer cancellation obligation remained open")
	}
}

func TestLifecycleCancellationAfterClaimPropagatesWithoutFabricatingEvidence(t *testing.T) {
	env := newNodeTestEnv(t)
	poolID := createLifecyclePool(t, env)
	sysID := env.createSystemInPool(t, domain.SystemOnline, poolID)
	jobID, attemptID, _ := createLifecycleCanonicalPair(t, env, poolID, sysID)
	claimLifecycleAttempt(t, env, sysID, attemptID)
	cancelCanonicalLifecycleJob(t, env, jobID)

	processed, err := env.svc.ReconcileBudgetActions(context.Background(), 10*time.Millisecond)
	if err != nil || processed != 1 {
		t.Fatalf("processed=%d err=%v, want claimed cancellation obligation retained without reconciliation error", processed, err)
	}
	claimed := loadLifecycleEntity[domain.Attempt](t, env, domain.KindAttempt, attemptID)
	renewed, status, _, err := env.svc.RenewLease(context.Background(), sysID, attemptID, claimed.FenceToken, "cancel-renew-"+attemptID, []byte(`{}`))
	if err != nil || status != 200 {
		t.Fatalf("renew after cancellation status=%d err=%v", status, err)
	}
	if renewed.CancelRequested == nil || !*renewed.CancelRequested {
		t.Fatalf("renewal cancel_requested=%v, want exact true", renewed.CancelRequested)
	}
	runtimeAttempt, err := env.svc.readAttempt(context.Background(), poolID, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	if runtimeAttempt.State != domain.AttemptRunning || runtimeAttempt.MeasuredUsage != nil || runtimeAttempt.OutcomeClass != nil {
		t.Fatalf("active attempt=%+v, cancellation must not fabricate terminal evidence", runtimeAttempt)
	}
	cancelActionsKey, err := redisstore.PoolCancelActionsKey(poolID)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := env.fake.zset(cancelActionsKey)[attemptID]; !ok {
		t.Fatal("renewal dropped the active cancellation obligation")
	}
	processed, err = env.svc.ReconcileBudgetActions(context.Background(), 10*time.Millisecond)
	if err != nil || processed != 2 {
		t.Fatalf("second processed=%d err=%v, want cancellation plus running lifecycle passes", processed, err)
	}
	if score, ok := env.fake.zset(cancelActionsKey)[attemptID]; !ok || score <= env.clock.Now().UnixMilli() {
		t.Fatalf("cancellation obligation score=%d ok=%v, want deferred open obligation", score, ok)
	}
}

func TestLifecycleCancellationAcknowledgesRecoveredTerminalEvidence(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	poolID := createLifecyclePool(t, env)
	sysID := env.createSystemInPool(t, domain.SystemOnline, poolID)
	jobID, attemptID, _ := createLifecycleCanonicalPair(t, env, poolID, sysID)
	claimed := claimLifecycleAttempt(t, env, sysID, attemptID)
	if err := env.store.CompleteAttemptWithLegacyBudgetEvidence(ctx, poolID, sysID, attemptID, claimed.FenceToken, redisstore.OutcomeCancelled, domain.OutcomeClassCancelled, "cancelled runner completion", "", 1, nil, nil, "", redisstore.Pin{}); err != nil {
		t.Fatalf("terminal cancelled completion: %v", err)
	}
	cancelCanonicalLifecycleJob(t, env, jobID)
	cancelActionsKey, err := redisstore.PoolCancelActionsKey(poolID)
	if err != nil {
		t.Fatal(err)
	}
	// Model a crash/recovery window in which terminal cancelled evidence is
	// already durable but the independent propagation obligation survived.
	env.fake.mu.Lock()
	env.fake.zset(cancelActionsKey)[attemptID] = env.clock.Now().UnixMilli()
	env.fake.mu.Unlock()

	if _, err := env.svc.ReconcileBudgetActions(ctx, 10*time.Millisecond); err != nil {
		t.Fatalf("recovered terminal cancellation reconciliation: %v", err)
	}
	if _, ok := env.fake.zset(cancelActionsKey)[attemptID]; ok {
		t.Fatal("recovered terminal cancellation obligation was not acknowledged")
	}
}

func TestLifecycleCancellationAcknowledgesConvergentTerminalEvidence(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	poolID := createLifecyclePool(t, env)
	sysID := env.createSystemInPool(t, domain.SystemOnline, poolID)
	jobID, attemptID, _ := createLifecycleCanonicalPair(t, env, poolID, sysID)
	claimed := claimLifecycleAttempt(t, env, sysID, attemptID)
	if state, err := env.store.RequestAttemptCancellation(ctx, poolID, attemptID, jobID, redisstore.Pin{}); err != nil || state != string(domain.AttemptClaimed) {
		t.Fatalf("request cancellation state=%q err=%v, want claimed", state, err)
	}
	if err := env.store.CompleteAttemptWithLegacyBudgetEvidence(ctx, poolID, sysID, attemptID, claimed.FenceToken, redisstore.OutcomeCancelled, domain.OutcomeClassSkipped, "skipped before cancellation activation", "", 1, nil, nil, "", redisstore.Pin{}); err != nil {
		t.Fatalf("terminal skipped completion before activation: %v", err)
	}
	cancelCanonicalLifecycleJob(t, env, jobID)

	if _, err := env.svc.ReconcileBudgetActions(ctx, 10*time.Millisecond); err != nil {
		t.Fatalf("convergent terminal cancellation reconciliation: %v", err)
	}
	cancelActionsKey, err := redisstore.PoolCancelActionsKey(poolID)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := env.fake.zset(cancelActionsKey)[attemptID]; ok {
		t.Fatal("convergent terminal evidence left cancellation obligation open")
	}
}

func TestLifecycleCancellationLostRunnerStaysOpenWithoutFabricatingEvidence(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	poolID := createLifecyclePool(t, env)
	sysID := env.createSystemInPool(t, domain.SystemOnline, poolID)
	jobID, attemptID, _ := createLifecycleCanonicalPair(t, env, poolID, sysID)
	claimLifecycleAttempt(t, env, sysID, attemptID)
	if state, err := env.store.RequestAttemptCancellation(ctx, poolID, attemptID, jobID, redisstore.Pin{}); err != nil || state != string(domain.AttemptClaimed) {
		t.Fatalf("request cancellation state=%q err=%v, want claimed", state, err)
	}
	cancelCanonicalLifecycleJob(t, env, jobID)
	if processed, err := env.svc.ReconcileBudgetActions(ctx, 10*time.Millisecond); err != nil {
		t.Fatalf("activate cancellation before lease loss processed=%d: %v", processed, err)
	}

	env.clock.Advance(46 * time.Second)
	reaped, err := env.svc.ReapExpiredLeases(ctx)
	if err != nil || reaped != 1 {
		t.Fatalf("reaped=%d err=%v, want one expired claimed lease", reaped, err)
	}
	processed, err := env.svc.ReconcileBudgetActions(ctx, 10*time.Millisecond)
	if err != nil {
		t.Fatalf("reconcile lost-runner cancellation processed=%d: %v", processed, err)
	}
	if processed == 0 {
		t.Fatal("lost-runner reconciliation processed no obligations")
	}
	runtimeAttempt, err := env.svc.readAttempt(ctx, poolID, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	if runtimeAttempt.State != domain.AttemptReconciling || runtimeAttempt.OutcomeClass != nil || runtimeAttempt.MeasuredUsage != nil {
		t.Fatalf("lost-runner runtime attempt=%+v, want nonterminal reconciling without fabricated evidence", runtimeAttempt)
	}
	canonical := loadLifecycleEntity[domain.Attempt](t, env, domain.KindAttempt, attemptID)
	if canonical.State != domain.AttemptReconciling || canonical.OutcomeClass != nil || canonical.MeasuredUsage != nil {
		t.Fatalf("lost-runner canonical attempt=%+v, want nonterminal reconciling without fabricated evidence", canonical)
	}
	cancelActionsKey, err := redisstore.PoolCancelActionsKey(poolID)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := env.fake.zset(cancelActionsKey)[attemptID]; !ok {
		t.Fatal("lost-runner cancellation obligation was removed without terminal evidence")
	}
	budgetActionsKey, err := redisstore.PoolBudgetActionsKey(poolID)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := env.fake.zset(budgetActionsKey)[attemptID]; ok {
		t.Fatal("lost-runner budget release obligation was not reconciled independently")
	}
}

func TestClaimLeaseReportsCanonicalCancellationWhenClaimWinsRace(t *testing.T) {
	env := newNodeTestEnv(t)
	poolID := createLifecyclePool(t, env)
	sysID := env.createSystemInPool(t, domain.SystemOnline, poolID)
	jobID, attemptID, _ := createLifecycleCanonicalPair(t, env, poolID, sysID)
	if state, err := env.store.RequestAttemptCancellation(context.Background(), poolID, attemptID, jobID, redisstore.Pin{}); err != nil || state != string(domain.AttemptOffered) {
		t.Fatalf("request cancellation state=%q err=%v, want offered marker", state, err)
	}
	cancelCanonicalLifecycleJob(t, env, jobID)
	if state, err := env.store.ActivateAttemptCancellation(context.Background(), poolID, attemptID, jobID, redisstore.Pin{}); err != nil || state != string(domain.AttemptOffered) {
		t.Fatalf("activate cancellation state=%q err=%v, want offered marker", state, err)
	}

	claimed, status, _, err := env.svc.ClaimLease(context.Background(), sysID, "cancel-claim-"+attemptID, []byte(`{"attempt_id":"`+attemptID+`"}`), attemptID)
	if err != nil || status != 200 {
		t.Fatalf("claim status=%d err=%v", status, err)
	}
	if claimed.CancelRequested == nil || !*claimed.CancelRequested {
		t.Fatalf("claim cancel_requested=%v, want exact true", claimed.CancelRequested)
	}
}

func TestLifecycleCancellationPlaceholderDrainsPastGraceWindow(t *testing.T) {
	for _, tc := range []struct {
		name      string
		cancelJob bool
		expireKey bool
	}{
		{name: "aborted mutation on uncancelled queued job", cancelJob: false},
		{name: "cancelled queued job never dispatched", cancelJob: true},
		{name: "ttl-expired placeholder drains orphaned queue entry", expireKey: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newNodeTestEnv(t)
			ctx := context.Background()
			poolID := createLifecyclePool(t, env)
			jobID := env.id(t, domain.KindJob)
			attemptID := env.id(t, domain.KindAttempt)
			now := env.clock.Now().UTC()
			job := domain.Job{
				Envelope:       domain.Envelope{ID: jobID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
				TenantID:       "tenant-1",
				SourceID:       env.id(t, domain.KindSource),
				ProfileID:      env.id(t, domain.KindExecutionProfile),
				PoolID:         poolID,
				Priority:       1,
				TrustTier:      "trusted",
				HandoffMode:    domain.HandoffJITEphemeral,
				EstimatedUnits: 1,
				IdempotencyKey: "placeholder-" + attemptID,
				State:          domain.JobQueued,
			}
			raw, err := json.Marshal(job)
			if err != nil {
				t.Fatal(err)
			}
			if err := env.entities.Create(ctx, domain.KindJob, raw); err != nil {
				t.Fatal(err)
			}
			if state, err := env.store.RequestAttemptCancellation(ctx, poolID, attemptID, jobID, redisstore.Pin{}); err != nil || state != "missing" {
				t.Fatalf("request cancellation state=%q err=%v", state, err)
			}
			if tc.cancelJob {
				cancelCanonicalLifecycleJob(t, env, jobID)
			}
			attKey, err := redisstore.PoolAttemptKey(poolID, attemptID)
			if err != nil {
				t.Fatal(err)
			}
			if tc.expireKey {
				env.fake.mu.Lock()
				delete(env.fake.db, attKey)
				env.fake.mu.Unlock()
			} else {
				// Within grace window: placeholder and queue entry stay durable.
				if processed, err := env.svc.ReconcileBudgetActions(ctx, 10*time.Millisecond); err != nil || processed != 1 {
					t.Fatalf("within grace window processed=%d err=%v, want 1", processed, err)
				}
				if active, err := env.store.HasPoolRuntimeState(ctx, poolID); err != nil || !active {
					t.Fatalf("pool runtime state within grace=%v err=%v, want true", active, err)
				}
				env.clock.Advance(env.svc.cfg.AcceptLeaseTTL + 20*time.Millisecond)
			}

			if processed, err := env.svc.ReconcileBudgetActions(ctx, 10*time.Millisecond); err != nil || processed != 1 {
				t.Fatalf("past grace window processed=%d err=%v, want 1", processed, err)
			}
			env.fake.mu.Lock()
			_, hashExists := env.fake.db[attKey]
			env.fake.mu.Unlock()
			if hashExists {
				t.Fatal("stale placeholder hash was not deleted past grace window")
			}
			if active, err := env.store.HasPoolRuntimeState(ctx, poolID); err != nil || active {
				t.Fatalf("pool runtime state after cleanup=%v err=%v, want false (DeletePool unblocked)", active, err)
			}
		})
	}
}

func TestLifecycleLostCancellationRaceConvergesTelemetryBudgetAndQueues(t *testing.T) {
	for _, tc := range []struct {
		name         string
		outcome      redisstore.Outcome
		outcomeClass domain.OutcomeClass
		wantState    domain.AttemptState
	}{
		{name: "attempt succeeded before cancel activated", outcome: redisstore.OutcomeSucceeded, outcomeClass: domain.OutcomeClassPassed, wantState: domain.AttemptSucceeded},
		{name: "attempt failed before cancel activated", outcome: redisstore.OutcomeFailed, outcomeClass: domain.OutcomeClassFailed, wantState: domain.AttemptFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newNodeTestEnv(t)
			ctx := context.Background()
			poolID := createLifecyclePool(t, env)
			sysID := env.createSystemInPool(t, domain.SystemOnline, poolID)
			budgetID := env.id(t, domain.KindBudget)
			if err := env.entities.SyncBudgetLimit(ctx, budgetID, 10, 1); err != nil {
				t.Fatal(err)
			}
			jobID, attemptID := env.id(t, domain.KindJob), env.id(t, domain.KindAttempt)
			now := env.clock.Now().UTC()
			job := domain.Job{
				Envelope:       domain.Envelope{ID: jobID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
				TenantID:       "tenant-a",
				PoolID:         poolID,
				SourceID:       env.id(t, domain.KindSource),
				ProfileID:      env.id(t, domain.KindExecutionProfile),
				Priority:       1,
				TrustTier:      "trusted",
				HandoffMode:    domain.HandoffJITEphemeral,
				EstimatedUnits: 5,
				IdempotencyKey: "lost-cancel-" + attemptID,
				State:          domain.JobQueued,
			}
			jobRaw, err := json.Marshal(job)
			if err != nil {
				t.Fatal(err)
			}
			if err := env.entities.Create(ctx, domain.KindJob, jobRaw); err != nil {
				t.Fatal(err)
			}
			if _, _, err := env.entities.ReserveBudget(ctx, budgetID, attemptID, 5, env.clock.Now().Add(time.Minute).UnixMilli()); err != nil {
				t.Fatal(err)
			}
			offer, err := env.store.OfferAttempt(ctx, redisstore.OfferAttemptInput{
				PoolID: poolID, SystemID: sysID, AttemptID: attemptID, JobID: jobID, BudgetID: budgetID,
				HandoffMode: domain.HandoffJITEphemeral, Isolation: "moby-rootless", EstimatedUnits: 5,
				Resources: domain.Resources{CPUMillis: 100, MemoryBytes: 100}, AcceptTTL: 30 * time.Second,
			}, redisstore.Pin{})
			if err != nil {
				t.Fatalf("offer attempt: %v", err)
			}
			canonicalAttempt := domain.Attempt{
				Envelope:         domain.Envelope{ID: attemptID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
				JobID:            jobID,
				SystemID:         sysID,
				FenceToken:       offer.FenceToken,
				LeaseExpiresAtMs: offer.LeaseExpiresAtMs,
				HandoffMode:      domain.HandoffJITEphemeral,
				IsolationClass:   "moby-rootless",
				EstimatedUnits:   5,
				State:            domain.AttemptOffered,
			}
			attRaw, err := json.Marshal(canonicalAttempt)
			if err != nil {
				t.Fatal(err)
			}
			if err := env.entities.Create(ctx, domain.KindAttempt, attRaw); err != nil {
				t.Fatal(err)
			}
			claimed := claimLifecycleAttempt(t, env, sysID, attemptID)
			if state, err := env.store.RequestAttemptCancellation(ctx, poolID, attemptID, jobID, redisstore.Pin{}); err != nil || state != string(domain.AttemptClaimed) {
				t.Fatalf("pending cancellation state=%q err=%v, want claimed", state, err)
			}
			// Runner finishes while cancel_pending is set, before ActivateAttemptCancellation runs.
			if err := env.store.CompleteAttemptWithLegacyBudgetEvidence(ctx, poolID, sysID, attemptID, claimed.FenceToken, tc.outcome, tc.outcomeClass, "late completion", "", 3, nil, nil, budgetID, redisstore.Pin{}); err != nil {
				t.Fatalf("runner completion during cancel_pending: %v", err)
			}
			cancelCanonicalLifecycleJob(t, env, jobID)

			if _, err := env.svc.ReconcileBudgetActions(ctx, 10*time.Millisecond); err != nil {
				t.Fatalf("lost-cancellation reconciliation: %v", err)
			}
			if job := loadLifecycleEntity[domain.Job](t, env, domain.KindJob, jobID); job.State != domain.JobCancelled {
				t.Fatalf("canonical job state=%s, want cancelled", job.State)
			}
			att := loadLifecycleEntity[domain.Attempt](t, env, domain.KindAttempt, attemptID)
			if att.State != tc.wantState || att.MeasuredUsage == nil || *att.MeasuredUsage != 3 {
				t.Fatalf("canonical attempt=%+v, want state=%s measured_usage=3", att, tc.wantState)
			}
			eventID := domain.DeterministicEntityID(domain.KindEvent, "node-attempt-completed-v1", attemptID)
			ev := loadLifecycleEntity[domain.Event](t, env, domain.KindEvent, eventID)
			if ev.Type != "attempt.completed" || ev.Data["state"] != string(tc.wantState) {
				t.Fatalf("completion event=%+v, want attempt.completed with state=%s", ev, tc.wantState)
			}
			budgetKey := "{bud:" + budgetID + "}"
			env.fake.mu.Lock()
			spent, reserved := env.fake.db[budgetKey]["spent"], env.fake.db[budgetKey]["reserved"]
			env.fake.mu.Unlock()
			if spent != "3" || reserved != "0" {
				t.Fatalf("budget spent=%q reserved=%q, want spent=3 reserved=0", spent, reserved)
			}
			if active, err := env.store.HasPoolRuntimeState(ctx, poolID); err != nil || active {
				t.Fatalf("pool runtime state after lost-cancel convergence=%v err=%v, want false", active, err)
			}
		})
	}
}
