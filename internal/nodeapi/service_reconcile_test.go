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

func TestCompletionReconcilesCanonicalEntitiesAndEvent(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	attemptID, jobID := env.id(t, domain.KindAttempt), env.id(t, domain.KindJob)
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
		IdempotencyKey: "job-idem",
		State:          domain.JobRunning,
	}
	rawJob, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindJob, rawJob); err != nil {
		t.Fatal(err)
	}
	canonicalAttempt := domain.Attempt{
		Envelope:         domain.Envelope{ID: attemptID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		JobID:            jobID,
		SystemID:         sysID,
		FenceToken:       1,
		LeaseExpiresAtMs: now.Add(time.Minute).UnixMilli(),
		HandoffMode:      domain.HandoffJITEphemeral,
		IsolationClass:   "moby-rootless",
		EstimatedUnits:   1,
		State:            domain.AttemptRunning,
	}
	rawAttempt, err := json.Marshal(canonicalAttempt)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindAttempt, rawAttempt); err != nil {
		t.Fatal(err)
	}

	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)
	claimRaw := []byte(`{"attempt_id":"` + attemptID + `"}`)
	claimed, _, _, err := env.svc.ClaimLease(ctx, sysID, "claim-canonical", claimRaw, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	completeRaw := []byte(`{"exit_code":0,"outcome_class":"missing_evidence","measured_usage":3,"measured_duration_ms":3123,"log_complete":true}`)
	measured := int64(3)
	duration := int64(3123)
	logComplete := true
	completed, _, _, err := env.svc.CompleteAttemptWithOutcomeClass(ctx, sysID, attemptID, claimed.FenceToken, 0, "missing_evidence", "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef", &measured, &duration, &logComplete, "complete-canonical", completeRaw)
	if err != nil {
		t.Fatal(err)
	}
	if completed.State != domain.AttemptFailed {
		t.Fatalf("runtime completion state=%s, want failed", completed.State)
	}
	if _, err := env.svc.ReconcileBudgetActions(ctx, env.svc.cfg.SettlementRetryInterval); err != nil {
		t.Fatalf("settle/reconcile completed attempt: %v", err)
	}
	if err := env.svc.reconcileTerminalAttempt(ctx, completed); err != nil {
		t.Fatalf("duplicate reconciliation is not idempotent: %v", err)
	}

	raw, _, err := env.entities.Load(ctx, domain.KindAttempt, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	var gotAttempt domain.Attempt
	if err := json.Unmarshal(raw, &gotAttempt); err != nil {
		t.Fatal(err)
	}
	if gotAttempt.State != domain.AttemptFailed || gotAttempt.OutcomeClass == nil || *gotAttempt.OutcomeClass != domain.OutcomeClassMissingEvidence {
		t.Fatalf("canonical attempt after reconciliation=%#v", gotAttempt)
	}
	if gotAttempt.MeasuredUsage == nil || *gotAttempt.MeasuredUsage != 3 {
		t.Fatalf("canonical measured usage=%v", gotAttempt.MeasuredUsage)
	}
	if gotAttempt.MeasuredDurationMS == nil || *gotAttempt.MeasuredDurationMS != 3123 {
		t.Fatalf("canonical measured duration=%v", gotAttempt.MeasuredDurationMS)
	}
	if gotAttempt.LogComplete == nil || !*gotAttempt.LogComplete {
		t.Fatalf("canonical log completeness=%v", gotAttempt.LogComplete)
	}

	raw, _, err = env.entities.Load(ctx, domain.KindJob, jobID)
	if err != nil {
		t.Fatal(err)
	}
	var gotJob domain.Job
	if err := json.Unmarshal(raw, &gotJob); err != nil {
		t.Fatal(err)
	}
	if gotJob.State != domain.JobFailed {
		t.Fatalf("canonical job state=%s, want failed", gotJob.State)
	}

	eventID := domain.DeterministicEntityID(domain.KindEvent, "node-attempt-completed-v1", attemptID)
	raw, eventRevision, err := env.entities.Load(ctx, domain.KindEvent, eventID)
	if err != nil {
		t.Fatal(err)
	}
	firstEventRaw := string(raw)
	var event domain.Event
	if err := json.Unmarshal(raw, &event); err != nil {
		t.Fatal(err)
	}
	if event.Type != "attempt.completed" || event.Data["outcome_class"] != string(domain.OutcomeClassMissingEvidence) || event.Data["state"] != string(domain.AttemptFailed) || event.Data["executor_digest"] != "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef" || event.Data["measured_duration_ms"] != float64(3123) || event.Data["log_complete"] != true {
		t.Fatalf("completion event=%#v", event)
	}
	if gotAttempt.ExecutorDigest == nil || *gotAttempt.ExecutorDigest != "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef" {
		t.Fatalf("canonical executor digest=%v", gotAttempt.ExecutorDigest)
	}
	pending, err := env.svc.deps.Outbox.Pending(ctx, event.Shard, "", 10)
	if err != nil {
		t.Fatal(err)
	}
	var pendingCompleted *domain.Event
	for i := range pending {
		if pending[i].ID == eventID {
			pendingCompleted = &pending[i]
		}
	}
	if pendingCompleted == nil {
		t.Fatalf("completion event %q missing from outbox shard %d", eventID, event.Shard)
	}
	if !pendingCompleted.CreatedAt.Equal(event.CreatedAt) {
		t.Fatalf("outbox completion event created_at=%s, want canonical %s", pendingCompleted.CreatedAt, event.CreatedAt)
	}

	env.clock.Advance(time.Second)
	if err := env.svc.reconcileTerminalAttempt(ctx, completed); err != nil {
		t.Fatalf("later duplicate reconciliation is not idempotent: %v", err)
	}
	raw, _, err = env.entities.Load(ctx, domain.KindEvent, eventID)
	if err != nil {
		t.Fatal(err)
	}
	if string(raw) != firstEventRaw {
		t.Fatal("duplicate reconciliation rewrote the canonical completion event")
	}
	pending, err = env.svc.deps.Outbox.Pending(ctx, event.Shard, "", 10)
	if err != nil {
		t.Fatal(err)
	}
	pendingCompleted = nil
	for i := range pending {
		if pending[i].ID == eventID {
			pendingCompleted = &pending[i]
		}
	}
	if pendingCompleted == nil || !pendingCompleted.CreatedAt.Equal(event.CreatedAt) {
		t.Fatalf("duplicate reconciliation rewrote outbox event=%#v, want canonical created_at %s", pendingCompleted, event.CreatedAt)
	}

	conflictingEvent := event
	conflictingEvent.Data["outcome_class"] = string(domain.OutcomeClassPassed)
	conflictingRaw, err := json.Marshal(conflictingEvent)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := env.entities.Save(ctx, domain.KindEvent, conflictingRaw, eventRevision); err != nil {
		t.Fatal(err)
	}
	if err := env.svc.reconcileTerminalAttempt(ctx, completed); err == nil || !strings.Contains(err.Error(), "conflicting evidence") {
		t.Fatalf("conflicting event err=%v, want completion-event conflict", err)
	}

	passed := domain.OutcomeClassPassed
	conflicting := completed
	conflicting.State = domain.AttemptSucceeded
	conflicting.OutcomeClass = &passed
	if err := env.svc.reconcileTerminalAttempt(ctx, conflicting); err == nil || !strings.Contains(err.Error(), "conflicting terminal evidence") {
		t.Fatalf("conflicting retry err=%v, want terminal-evidence conflict", err)
	}
	failedClass := domain.OutcomeClassFailed
	conflictingClass := completed
	conflictingClass.OutcomeClass = &failedClass
	if err := env.svc.reconcileTerminalAttempt(ctx, conflictingClass); err == nil || !strings.Contains(err.Error(), "conflicting terminal evidence") {
		t.Fatalf("conflicting class err=%v, want terminal-evidence conflict", err)
	}
	otherUsage := int64(4)
	conflictingUsage := completed
	conflictingUsage.MeasuredUsage = &otherUsage
	if err := env.svc.reconcileTerminalAttempt(ctx, conflictingUsage); err == nil || !strings.Contains(err.Error(), "conflicting terminal evidence") {
		t.Fatalf("conflicting usage err=%v, want terminal-evidence conflict", err)
	}
	raw, _, err = env.entities.Load(ctx, domain.KindAttempt, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &gotAttempt); err != nil {
		t.Fatal(err)
	}
	if gotAttempt.State != domain.AttemptFailed || gotAttempt.OutcomeClass == nil || *gotAttempt.OutcomeClass != domain.OutcomeClassMissingEvidence {
		t.Fatalf("conflicting retry overwrote canonical evidence: %#v", gotAttempt)
	}
}

func TestReadAttemptRejectsInconsistentOutcomeEvidence(t *testing.T) {
	env := newNodeTestEnv(t)
	poolID := env.id(t, domain.KindPool)
	attemptID := env.id(t, domain.KindAttempt)
	key, err := redisstore.PoolAttemptKey(poolID, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	env.fake.mu.Lock()
	env.fake.db[key] = map[string]string{
		"job": env.id(t, domain.KindJob), "sys": env.id(t, domain.KindSystem), "state": "failed",
		"outcome_class": "passed", "measured_usage": "1",
	}
	env.fake.mu.Unlock()
	if _, err := env.svc.readAttempt(context.Background(), poolID, attemptID); err == nil || !strings.Contains(err.Error(), "inconsistent") {
		t.Fatalf("read inconsistent outcome err=%v", err)
	}
}

func TestExpiredOfferedAttemptReconcilesTerminalOutcome(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	now := env.clock.Now().UTC()
	pool := domain.Pool{Envelope: domain.Envelope{ID: poolID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now}, Name: "offer-reaper", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}}}
	rawPool, err := json.Marshal(pool)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindPool, rawPool); err != nil {
		t.Fatal(err)
	}
	attemptID, jobID := env.id(t, domain.KindAttempt), env.id(t, domain.KindJob)
	job := domain.Job{
		Envelope: domain.Envelope{ID: jobID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now}, TenantID: "tenant-a", PoolID: poolID,
		SourceID: env.id(t, domain.KindSource), ProfileID: env.id(t, domain.KindExecutionProfile), Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral,
		EstimatedUnits: 1, IdempotencyKey: "expired-offer-job", State: domain.JobRunning,
	}
	rawJob, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindJob, rawJob); err != nil {
		t.Fatal(err)
	}
	canonicalAttempt := domain.Attempt{
		Envelope: domain.Envelope{ID: attemptID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now}, JobID: jobID, SystemID: sysID,
		FenceToken: 1, LeaseExpiresAtMs: now.Add(time.Second).UnixMilli(), HandoffMode: domain.HandoffJITEphemeral, IsolationClass: "moby-rootless", EstimatedUnits: 1, State: domain.AttemptOffered,
	}
	rawAttempt, err := json.Marshal(canonicalAttempt)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindAttempt, rawAttempt); err != nil {
		t.Fatal(err)
	}
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)
	env.clock.Advance(31 * time.Second)
	reaped, err := env.svc.ReapExpiredLeases(ctx)
	if err != nil || reaped != 1 {
		t.Fatalf("reaped=%d err=%v, want 1", reaped, err)
	}
	runtimeAttempt, err := env.svc.readAttempt(ctx, poolID, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	if runtimeAttempt.State != domain.AttemptCancelled || runtimeAttempt.OutcomeClass == nil || *runtimeAttempt.OutcomeClass != domain.OutcomeClassCancelled || runtimeAttempt.MeasuredUsage == nil || *runtimeAttempt.MeasuredUsage != 0 {
		t.Fatalf("reaped offered attempt=%#v", runtimeAttempt)
	}
	pending, err := env.store.PendingBudgetActions(ctx, poolID, 10)
	if err != nil || len(pending) != 1 || pending[0] != attemptID {
		t.Fatalf("pending recovery actions=%v err=%v, want [%s]", pending, err, attemptID)
	}
	processed, err := env.svc.ReconcileBudgetActions(ctx, env.svc.cfg.SettlementRetryInterval)
	if err != nil || processed != 1 {
		t.Fatalf("settle/reconcile expired offer processed=%d err=%v, want 1", processed, err)
	}
	raw, _, err := env.entities.Load(ctx, domain.KindAttempt, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	var gotAttempt domain.Attempt
	if err := json.Unmarshal(raw, &gotAttempt); err != nil {
		t.Fatal(err)
	}
	if gotAttempt.State != domain.AttemptCancelled || gotAttempt.OutcomeClass == nil || *gotAttempt.OutcomeClass != domain.OutcomeClassCancelled || gotAttempt.MeasuredUsage == nil || *gotAttempt.MeasuredUsage != 0 {
		t.Fatalf("canonical reaped attempt=%#v", gotAttempt)
	}
	raw, _, err = env.entities.Load(ctx, domain.KindJob, jobID)
	if err != nil {
		t.Fatal(err)
	}
	var gotJob domain.Job
	if err := json.Unmarshal(raw, &gotJob); err != nil {
		t.Fatal(err)
	}
	if gotJob.State != domain.JobCancelled {
		t.Fatalf("canonical job state=%s, want cancelled", gotJob.State)
	}
	eventID := domain.DeterministicEntityID(domain.KindEvent, "node-attempt-completed-v1", attemptID)
	if _, _, err := env.entities.Load(ctx, domain.KindEvent, eventID); err != nil {
		t.Fatalf("expired-offer completion event missing: %v", err)
	}
}
