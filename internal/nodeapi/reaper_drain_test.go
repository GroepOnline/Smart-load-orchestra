package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func seedDrainingSystemWithJobAndAttempt(t *testing.T, env *nodeTestEnv, poolID, sysID, budgetID string, deadline time.Time, jobState domain.JobState, cancelRequested bool) (string, string, int64) {
	t.Helper()
	ctx := t.Context()

	// Ensure system is online while offering/claiming the attempt.
	sysKey, err := redisstore.PoolSystemKey(poolID, sysID)
	if err != nil {
		t.Fatalf("PoolSystemKey: %v", err)
	}
	env.fake.Mu.Lock()
	env.fake.Hash(sysKey)["status"] = string(domain.SystemOnline)
	env.fake.Mu.Unlock()

	now := env.clock.Now().UTC()
	deadlineUTC := deadline.UTC()
	jobID := env.id(t, domain.KindJob)
	job := domain.Job{
		ID:             jobID,
		SchemaVersion:  domain.SchemaV1,
		Revision:       1,
		CreatedAt:      now,
		UpdatedAt:      now,
		TenantID:       "tenant-reap",
		PoolID:         poolID,
		SourceID:       env.id(t, domain.KindSource),
		ProfileID:      env.id(t, domain.KindExecutionProfile),
		Priority:       10,
		TrustTier:      "trusted",
		HandoffMode:    domain.HandoffJITEphemeral,
		EstimatedUnits: 1,
		IdempotencyKey: "idem-" + jobID,
		State:          jobState,
	}
	jobRaw, _ := json.Marshal(job)
	if err := env.entities.Create(ctx, domain.KindJob, jobRaw); err != nil {
		t.Fatalf("Create job: %v", err)
	}

	attemptID := env.id(t, domain.KindAttempt)
	if budgetID != "" {
		if _, _, err := env.entities.ReserveBudget(ctx, budgetID, attemptID, 1, env.clock.Now().Add(time.Minute).UnixMilli()); err != nil {
			t.Fatalf("ReserveBudget: %v", err)
		}
	}
	if _, err := env.store.OfferAttempt(ctx, redisstore.OfferAttemptInput{
		PoolID: poolID, SystemID: sysID, AttemptID: attemptID, JobID: jobID, BudgetID: budgetID,
		HandoffMode: domain.HandoffJITEphemeral, Isolation: "moby-rootless", EstimatedUnits: 1,
		Resources: domain.Resources{CPUMillis: 100, MemoryBytes: 100}, AcceptTTL: time.Minute,
	}, redisstore.Pin{}); err != nil {
		t.Fatalf("OfferAttempt: %v", err)
	}
	fence, _, err := env.store.ClaimAttemptWithRecoveryAt(ctx, poolID, sysID, attemptID, env.clock.Now().Add(5*time.Minute).UnixMilli(), "claim-"+attemptID, redisstore.Pin{})
	if err != nil {
		t.Fatalf("ClaimAttemptWithRecoveryAt: %v", err)
	}
	canonAtt := domain.Attempt{
		ID:               attemptID,
		SchemaVersion:    domain.SchemaV1,
		Revision:         1,
		CreatedAt:        now,
		UpdatedAt:        now,
		JobID:            jobID,
		SystemID:         sysID,
		FenceToken:       fence,
		LeaseExpiresAtMs: env.clock.Now().Add(5 * time.Minute).UnixMilli(),
		HandoffMode:      domain.HandoffJITEphemeral,
		IsolationClass:   "moby-rootless",
		EstimatedUnits:   1,
		State:            domain.AttemptClaimed,
	}
	attRaw, _ := json.Marshal(canonAtt)
	if err := env.entities.Create(ctx, domain.KindAttempt, attRaw); err != nil {
		t.Fatalf("Create canonical attempt: %v", err)
	}
	if cancelRequested {
		if _, err := env.store.RequestAttemptCancellation(ctx, poolID, attemptID, jobID, redisstore.Pin{}); err != nil {
			t.Fatalf("RequestAttemptCancellation: %v", err)
		}
	}

	// Now transition the system to draining with DrainDeadlineAt.
	rawSys, rev, err := env.entities.Load(ctx, domain.KindSystem, sysID)
	if err != nil {
		t.Fatalf("Load system: %v", err)
	}
	var sys domain.System
	if err := json.Unmarshal(rawSys, &sys); err != nil {
		t.Fatalf("unmarshal system: %v", err)
	}
	sys.Status = domain.SystemDraining
	sys.DrainDeadlineAt = &deadlineUTC
	sys.Revision = rev + 1
	sys.UpdatedAt = now
	updatedRaw, _ := json.Marshal(sys)
	if _, err := env.entities.Save(ctx, domain.KindSystem, updatedRaw, rev); err != nil {
		t.Fatalf("Save system: %v", err)
	}
	env.fake.Mu.Lock()
	env.fake.Hash(sysKey)["status"] = string(domain.SystemDraining)
	env.fake.Mu.Unlock()
	return jobID, attemptID, fence
}

func TestReapExpiredLeasesEnforcesDrainingSystemDeadline(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := t.Context()
	broker := &stubCredentialBroker{}
	env.svc.deps.Credentials = broker

	var wokenPools []string
	env.svc.deps.OnPoolCapacityWake = func(_ context.Context, poolID string) {
		wokenPools = append(wokenPools, poolID)
	}

	poolID, sysExpired := env.createSystem(t, domain.SystemOnline)
	budgetID := env.id(t, domain.KindBudget)
	if err := env.entities.SyncBudgetLimit(ctx, budgetID, 10, 1); err != nil {
		t.Fatalf("SyncBudgetLimit: %v", err)
	}

	// System past its drain deadline with one eligible running job and one user-cancelled job.
	pastDeadline := env.clock.Now().Add(-time.Second)
	requeueJobID, requeueAttID, oldFence := seedDrainingSystemWithJobAndAttempt(t, env, poolID, sysExpired, budgetID, pastDeadline, domain.JobRunning, false)
	cancelJobID, cancelAttID, _ := seedDrainingSystemWithJobAndAttempt(t, env, poolID, sysExpired, budgetID, pastDeadline, domain.JobCancelled, true)

	// Another draining system whose deadline is still in the future must NOT be reaped.
	poolFuture, sysFuture := env.createSystem(t, domain.SystemOnline)
	futureDeadline := env.clock.Now().Add(5 * time.Minute)
	futureJobID, futureAttID, futureFence := seedDrainingSystemWithJobAndAttempt(t, env, poolFuture, sysFuture, budgetID, futureDeadline, domain.JobRunning, false)

	total, err := env.svc.ReapExpiredLeases(ctx)
	if err != nil {
		t.Fatalf("ReapExpiredLeases: %v", err)
	}
	if total < 2 {
		t.Fatalf("ReapExpiredLeases total=%d; want >= 2", total)
	}

	// Credentials must be revoked for expired-deadline attempts only.
	if !slices.Contains(broker.revoked, requeueAttID) || !slices.Contains(broker.revoked, cancelAttID) {
		t.Fatalf("revoked=%v; want both %s and %s", broker.revoked, requeueAttID, cancelAttID)
	}
	if slices.Contains(broker.revoked, futureAttID) {
		t.Fatalf("future draining system attempt %s must not be revoked", futureAttID)
	}

	// Budgets for the two reaped attempts must be released (only futureAttID remains reserved = 1).
	budgetKey := "{bud:" + budgetID + "}"
	env.fake.Mu.Lock()
	reserved := env.fake.DB[budgetKey]["reserved"]
	env.fake.Mu.Unlock()
	if reserved != "1" {
		t.Fatalf("budget reserved=%q; want 1", reserved)
	}

	// Expired system's attempt must have been fenced (fence > oldFence, state=reconciling);
	// future system's attempt must remain claimed with its original fence token.
	expAttKey, _ := redisstore.PoolAttemptKey(poolID, requeueAttID)
	futAttKey, _ := redisstore.PoolAttemptKey(poolFuture, futureAttID)
	env.fake.Mu.Lock()
	expState := env.fake.DB[expAttKey]["state"]
	expFence := env.fake.DB[expAttKey]["fence"]
	futState := env.fake.DB[futAttKey]["state"]
	futFence := env.fake.DB[futAttKey]["fence"]
	env.fake.Mu.Unlock()
	if expState != string(domain.AttemptReconciling) || expFence == "" || expFence == "1" {
		t.Fatalf("expired attempt state=%q fence=%q (old=%d); want reconciling with incremented fence", expState, expFence, oldFence)
	}
	if futState != string(domain.AttemptClaimed) || futFence == "" {
		t.Fatalf("future attempt state=%q fence=%q (want claimed/%d)", futState, futFence, futureFence)
	}

	// Eligible job must be requeued; user-cancelled job must remain cancelled; future job remains running.
	loadJob := func(id string) domain.Job {
		raw, _, err := env.entities.Load(ctx, domain.KindJob, id)
		if err != nil {
			t.Fatalf("Load job %s: %v", id, err)
		}
		var j domain.Job
		if err := json.Unmarshal(raw, &j); err != nil {
			t.Fatalf("unmarshal job %s: %v", id, err)
		}
		return j
	}
	if got := loadJob(requeueJobID).State; got != domain.JobQueued {
		t.Fatalf("requeueJob state=%q; want queued", got)
	}
	if got := loadJob(cancelJobID).State; got != domain.JobCancelled {
		t.Fatalf("cancelJob state=%q; want cancelled", got)
	}
	if got := loadJob(futureJobID).State; got != domain.JobRunning {
		t.Fatalf("futureJob state=%q; want running", got)
	}
	if !slices.Contains(wokenPools, poolID) {
		t.Fatalf("wokenPools=%v; want %s", wokenPools, poolID)
	}
}

func TestCompleteAttemptEvictedRequiresDrainingSystem(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := t.Context()

	poolID, sysOnline := env.createSystem(t, domain.SystemOnline)
	sysKey, err := redisstore.PoolSystemKey(poolID, sysOnline)
	if err != nil {
		t.Fatalf("PoolSystemKey: %v", err)
	}
	env.fake.Mu.Lock()
	env.fake.Hash(sysKey)["status"] = string(domain.SystemOnline)
	env.fake.Mu.Unlock()

	jobID := env.id(t, domain.KindJob)
	attID := env.id(t, domain.KindAttempt)
	if _, err := env.store.OfferAttempt(ctx, redisstore.OfferAttemptInput{
		PoolID: poolID, SystemID: sysOnline, AttemptID: attID, JobID: jobID,
		HandoffMode: domain.HandoffJITEphemeral, Isolation: "moby-rootless", EstimatedUnits: 1,
		Resources: domain.Resources{CPUMillis: 100, MemoryBytes: 100}, AcceptTTL: time.Minute,
	}, redisstore.Pin{}); err != nil {
		t.Fatalf("OfferAttempt: %v", err)
	}
	fence, _, err := env.store.ClaimAttemptWithRecoveryAt(ctx, poolID, sysOnline, attID, env.clock.Now().Add(5*time.Minute).UnixMilli(), "claim-"+attID, redisstore.Pin{})
	if err != nil {
		t.Fatalf("ClaimAttemptWithRecoveryAt: %v", err)
	}
	zero := int64(0)
	_, _, _, err = env.svc.CompleteAttemptWithOutcomeClass(ctx, sysOnline, attID, fence, 143, string(domain.OutcomeClassEvicted), "", &zero, nil, nil, "idem-online-evict", []byte(`{"outcome_class":"evicted"}`))
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("online system evicted completion err=%v; want ErrConflict", err)
	}

	// Transition the system to draining; evicted completion must now succeed.
	rawSys, rev, err := env.entities.Load(ctx, domain.KindSystem, sysOnline)
	if err != nil {
		t.Fatalf("Load system: %v", err)
	}
	var sys domain.System
	if err := json.Unmarshal(rawSys, &sys); err != nil {
		t.Fatalf("unmarshal system: %v", err)
	}
	sys.Status = domain.SystemDraining
	sys.Revision = rev + 1
	sys.UpdatedAt = env.clock.Now().UTC()
	updatedRaw, _ := json.Marshal(sys)
	if _, err := env.entities.Save(ctx, domain.KindSystem, updatedRaw, rev); err != nil {
		t.Fatalf("Save system: %v", err)
	}

	att, status, _, err := env.svc.CompleteAttemptWithOutcomeClass(ctx, sysOnline, attID, fence, 143, string(domain.OutcomeClassEvicted), "", &zero, nil, nil, "idem-draining-evict", []byte(`{"outcome_class":"evicted"}`))
	if err != nil {
		t.Fatalf("draining system evicted completion err=%v; want nil", err)
	}
	if status != 200 || att.OutcomeClass == nil || *att.OutcomeClass != domain.OutcomeClassEvicted {
		t.Fatalf("status=%d outcome_class=%v; want 200/evicted", status, att.OutcomeClass)
	}
}

type fixedZoneClock struct {
	base *testClock
	loc  *time.Location
}

func (c fixedZoneClock) Now() time.Time {
	return c.base.Now().In(c.loc)
}

func TestReapExpiredLeasesNormalizesNonUTCClock(t *testing.T) {
	cet := time.FixedZone("CET", 3600)

	// Verify testClock always normalizes to UTC even when initialized with a non-UTC location.
	nonUTCClock := &testClock{now: time.UnixMilli(1_700_000_000_000).In(cet)}
	if got := nonUTCClock.Now(); got.Location() != time.UTC {
		t.Fatalf("testClock.Now() location = %v; want UTC", got.Location())
	}
	nonUTCClock.Advance(time.Minute)
	if got := nonUTCClock.Now(); got.Location() != time.UTC {
		t.Fatalf("testClock.Now() after Advance location = %v; want UTC", got.Location())
	}

	env := newNodeTestEnv(t)
	if got := env.clock.Now(); got.Location() != time.UTC {
		t.Fatalf("newNodeTestEnv clock.Now() location = %v; want UTC", got.Location())
	}
	// Inject a non-UTC CET clock into the production service to verify ReapExpiredLeases
	// and canonical lifecycle reconciliation normalize timestamps to UTC.
	env.svc.deps.Clock = fixedZoneClock{base: env.clock, loc: cet}

	ctx := t.Context()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	pastDeadline := env.clock.Now().In(cet).Add(-time.Second)
	jobID, attID, _ := seedDrainingSystemWithJobAndAttempt(t, env, poolID, sysID, "", pastDeadline, domain.JobRunning, false)

	total, err := env.svc.ReapExpiredLeases(ctx)
	if err != nil {
		t.Fatalf("ReapExpiredLeases with non-UTC clock: %v", err)
	}
	if total != 1 {
		t.Fatalf("ReapExpiredLeases total=%d; want 1", total)
	}

	rawAtt, _, err := env.entities.Load(ctx, domain.KindAttempt, attID)
	if err != nil {
		t.Fatalf("Load attempt: %v", err)
	}
	var canonAtt domain.Attempt
	if err := json.Unmarshal(rawAtt, &canonAtt); err != nil {
		t.Fatalf("unmarshal attempt: %v", err)
	}
	if err := canonAtt.Validate(); err != nil {
		t.Fatalf("reconciled canonical attempt invalid: %v", err)
	}
	if canonAtt.CreatedAt.Location() != time.UTC || canonAtt.UpdatedAt.Location() != time.UTC {
		t.Fatalf("canonical attempt timestamps not UTC: created=%v updated=%v", canonAtt.CreatedAt, canonAtt.UpdatedAt)
	}

	rawJob, _, err := env.entities.Load(ctx, domain.KindJob, jobID)
	if err != nil {
		t.Fatalf("Load job: %v", err)
	}
	var canonJob domain.Job
	if err := json.Unmarshal(rawJob, &canonJob); err != nil {
		t.Fatalf("unmarshal job: %v", err)
	}
	if err := canonJob.Validate(); err != nil {
		t.Fatalf("reconciled canonical job invalid: %v", err)
	}
	if canonJob.UpdatedAt.Location() != time.UTC {
		t.Fatalf("canonical job updated_at not UTC: %v", canonJob.UpdatedAt)
	}
}
