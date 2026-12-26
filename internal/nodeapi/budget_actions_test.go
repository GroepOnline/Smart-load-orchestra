package nodeapi

import (
	"context"
	"encoding/json"
	"slices"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type budgetActionPoolPages struct {
	domain.EntityStore
	cursors []string
}

func (p *budgetActionPoolPages) Scan(_ context.Context, _ domain.EntityKind, cursor string, _ int) ([]json.RawMessage, string, error) {
	p.cursors = append(p.cursors, cursor)
	if cursor == "" {
		return []json.RawMessage{json.RawMessage(`{"id":42}`)}, "next-pool", nil
	}
	return nil, "", nil
}

func TestValidateOfferedCancellationStateBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name      string
		state     string
		wantDone  bool
		wantError bool
	}{
		{name: "exact offered cancellation is fulfilled", state: string(domain.AttemptCancelled), wantDone: true},
		{name: "terminal success race converges", state: string(domain.AttemptSucceeded), wantDone: true},
		{name: "terminal failure race converges", state: string(domain.AttemptFailed), wantDone: true},
		{name: "claim race continues activation", state: string(domain.AttemptClaimed)},
		{name: "running race continues activation", state: string(domain.AttemptRunning)},
		{name: "reconciling race continues activation", state: string(domain.AttemptReconciling)},
		{name: "unsupported state fails closed", state: string(domain.AttemptOffered), wantDone: true, wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			done, err := validateOfferedCancellationState("a1", tc.state)
			if done != tc.wantDone || (err != nil) != tc.wantError {
				t.Fatalf("state=%q done=%v err=%v, want done=%v error=%v", tc.state, done, err, tc.wantDone, tc.wantError)
			}
		})
	}
}

func TestReconcileBudgetActionsAdvancesPastMalformedPool(t *testing.T) {
	env := newNodeTestEnv(t)
	pages := &budgetActionPoolPages{EntityStore: env.entities}
	env.svc.deps.Entities = pages
	if _, err := env.svc.ReconcileBudgetActions(t.Context(), time.Second); err == nil {
		t.Fatal("malformed pool was not reported")
	}
	if _, err := env.svc.ReconcileBudgetActions(t.Context(), time.Second); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(pages.cursors, []string{"", "next-pool"}) {
		t.Fatalf("scan cursors = %v", pages.cursors)
	}
}

func TestDurableBudgetActionsSurviveCrashAndGenericExpiry(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := t.Context()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	now := env.clock.Now().UTC()
	pool := domain.Pool{
		Envelope: domain.Envelope{ID: poolID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Name:     "durable accounting", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
	}
	raw, err := json.Marshal(pool)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindPool, raw); err != nil {
		t.Fatal(err)
	}
	budgetID := env.id(t, domain.KindBudget)
	if err := env.entities.SyncBudgetLimit(ctx, budgetID, 10, 1); err != nil {
		t.Fatal(err)
	}
	createClaim := func() Attempt {
		t.Helper()
		id, job := env.id(t, domain.KindAttempt), env.id(t, domain.KindJob)
		if _, _, err := env.entities.ReserveBudget(ctx, budgetID, id, 1, env.clock.Now().Add(time.Second).UnixMilli()); err != nil {
			t.Fatal(err)
		}
		if _, err := env.store.OfferAttempt(ctx, redisstore.OfferAttemptInput{
			PoolID: poolID, SystemID: sysID, AttemptID: id, JobID: job, BudgetID: budgetID,
			HandoffMode: domain.HandoffJITEphemeral, Isolation: "moby-rootless", EstimatedUnits: 1,
			Resources: domain.Resources{CPUMillis: 100, MemoryBytes: 100},
			AcceptTTL: time.Second,
		}, redisstore.Pin{}); err != nil {
			t.Fatal(err)
		}
		att, _, _, err := env.svc.ClaimLease(ctx, sysID, "claim:"+id, []byte("{}"), id)
		if err != nil {
			t.Fatal(err)
		}
		return att
	}
	completed, interrupted := createClaim(), createClaim()
	if _, _, err := env.entities.ReserveBudget(ctx, budgetID, "unclaimed", 1, env.clock.Now().Add(time.Second).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	// Commit only the terminal pool transition, as if the node process crashed
	// before making any budget-slot write or sending the HTTP response.
	if err := env.store.CompleteAttemptWithLegacyBudgetEvidence(ctx, poolID, sysID, completed.ID, completed.FenceToken, redisstore.OutcomeSucceeded, domain.OutcomeClassPassed, "0", "", 1, nil, nil, "", redisstore.Pin{}); err != nil {
		t.Fatal(err)
	}
	// A crash after the pool claim but before promotion leaves an ordinary
	// pending reservation. No runner received success, so generic expiry
	// may reclaim it while the pool still fences the attempt independently.
	poolOnly, poolOnlyJob := env.id(t, domain.KindAttempt), env.id(t, domain.KindJob)
	if _, _, err := env.entities.ReserveBudget(ctx, budgetID, poolOnly, 1, env.clock.Now().Add(time.Second).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	if _, err := env.store.OfferAttempt(ctx, redisstore.OfferAttemptInput{
		PoolID: poolID, SystemID: sysID, AttemptID: poolOnly, JobID: poolOnlyJob, BudgetID: budgetID,
		HandoffMode: domain.HandoffJITEphemeral, Isolation: "moby-rootless", EstimatedUnits: 1,
		Resources: domain.Resources{CPUMillis: 100, MemoryBytes: 100}, AcceptTTL: time.Second,
	}, redisstore.Pin{}); err != nil {
		t.Fatal(err)
	}
	poolOnlyExp, err := env.store.LeaseExpiryMs(time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := env.store.ClaimAttemptWithRecoveryAt(ctx, poolID, sysID, poolOnly, poolOnlyExp, "", redisstore.Pin{}); err != nil {
		t.Fatal(err)
	}
	env.clock.Advance(time.Minute)
	// The generic reaper can run first, including on a different process, but
	// can release only the pending, never-claimed reservation.
	reaped, err := env.store.ReapExpiredReservations(ctx, budgetID, 10, redisstore.Pin{})
	if err != nil || reaped != 2 {
		t.Fatalf("generic reap=%d, err=%v; want only the two unpromoted reservations", reaped, err)
	}
	// The pool reaper may crash after fencing, before releasing in the budget slot.
	leases, err := env.store.ReapExpiredLeases(ctx, poolID, 10, redisstore.Pin{})
	if err != nil || len(leases) != 2 || !slices.Contains(leases, interrupted.ID) || !slices.Contains(leases, poolOnly) {
		t.Fatalf("fenced leases=%v, err=%v; want both interrupted claims", leases, err)
	}
	budgetKey := "{bud:" + budgetID + "}"
	if reserved := env.fake.db[budgetKey]["reserved"]; reserved != "2" {
		t.Fatalf("before recovery reserved=%q, want 2", reserved)
	}
	if _, err := env.svc.ReconcileBudgetActions(ctx, time.Second); err != nil {
		t.Fatal(err)
	}
	if _, err := env.svc.ReconcileBudgetActions(ctx, time.Second); err != nil {
		t.Fatal(err)
	}
	if budget := env.fake.db[budgetKey]; budget["reserved"] != "0" || budget["spent"] != "1" {
		t.Fatalf("budget=%v, want one spent and none reserved", budget)
	}
	if pending, err := env.store.PendingBudgetActions(ctx, poolID, 10); err != nil || len(pending) != 0 {
		t.Fatalf("pending budget actions=%v, err=%v", pending, err)
	}
	if applied, spent, err := env.entities.SettleBudget(ctx, budgetID, completed.ID, 1); err != nil || applied || spent != 1 {
		t.Fatalf("settle replay applied=%v, spent=%d, err=%v", applied, spent, err)
	}
}

func TestReconcileBudgetActionsRejectsNonPositiveRetryInterval(t *testing.T) {
	env := newNodeTestEnv(t)
	if _, err := env.svc.ReconcileBudgetActions(t.Context(), 0); err == nil {
		t.Fatal("zero budget action retry interval accepted")
	}
}

func TestApplyBudgetActionRejectsMalformedQueueEntries(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := t.Context()
	if err := env.svc.applyBudgetAction(ctx, "p1", "missing"); err == nil {
		t.Fatal("missing budget-action attempt accepted")
	}
	key := "{pool:p1}:att:a1"
	env.fake.hash(key)["state"] = "failed"
	env.fake.hash(key)["budget_id"] = "b1"
	if err := env.svc.applyBudgetAction(ctx, "p1", "a1"); err == nil {
		t.Fatal("budget action without action kind accepted")
	}
	delete(env.fake.hash(key), "budget_id")
	env.fake.hash(key)["budget_action"] = "release"
	if err := env.svc.applyBudgetAction(ctx, "p1", "a1"); err == nil {
		t.Fatal("budget action without ownership accepted")
	}
}

func TestLostCancellationRaceConvergesTelemetryBudgetAndQueues(t *testing.T) {
	for _, tc := range []struct {
		name         string
		outcome      redisstore.Outcome
		outcomeClass domain.OutcomeClass
		wantAttState domain.AttemptState
		usage        int64
	}{
		{
			name:         "attempt succeeded before cancellation activated",
			outcome:      redisstore.OutcomeSucceeded,
			outcomeClass: domain.OutcomeClassPassed,
			wantAttState: domain.AttemptSucceeded,
			usage:        3,
		},
		{
			name:         "attempt failed before cancellation activated",
			outcome:      redisstore.OutcomeFailed,
			outcomeClass: domain.OutcomeClassFailed,
			wantAttState: domain.AttemptFailed,
			usage:        2,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newNodeTestEnv(t)
			ctx := t.Context()
			poolID := createLifecyclePool(t, env)
			sysID := env.createSystemInPool(t, domain.SystemOnline, poolID)
			budgetID := env.id(t, domain.KindBudget)
			if err := env.entities.SyncBudgetLimit(ctx, budgetID, 10, 1); err != nil {
				t.Fatal(err)
			}
			jobID, attemptID, _ := createLifecycleCanonicalPair(t, env, poolID, sysID)
			if _, _, err := env.entities.ReserveBudget(ctx, budgetID, attemptID, 4, env.clock.Now().Add(time.Minute).UnixMilli()); err != nil {
				t.Fatal(err)
			}
			attKey, err := redisstore.PoolAttemptKey(poolID, attemptID)
			if err != nil {
				t.Fatal(err)
			}
			env.fake.mu.Lock()
			env.fake.hash(attKey)["budget_id"] = budgetID
			env.fake.mu.Unlock()

			claimed := claimLifecycleAttempt(t, env, sysID, attemptID)
			// Runner finishes naturally before cancellation activates in the pool slot.
			if err := env.store.CompleteAttemptWithLegacyBudgetEvidence(ctx, poolID, sysID, attemptID, claimed.FenceToken, tc.outcome, tc.outcomeClass, "finished before cancel", "", tc.usage, nil, nil, "", redisstore.Pin{}); err != nil {
				t.Fatalf("complete attempt: %v", err)
			}
			// Canonical job was cancelled concurrently, and cancel_actions has an entry.
			cancelCanonicalLifecycleJob(t, env, jobID)
			cancelActionsKey, err := redisstore.PoolCancelActionsKey(poolID)
			if err != nil {
				t.Fatal(err)
			}
			env.fake.mu.Lock()
			env.fake.zset(cancelActionsKey)[attemptID] = env.clock.Now().UnixMilli()
			env.fake.mu.Unlock()

			if _, err := env.svc.ReconcileBudgetActions(ctx, 10*time.Millisecond); err != nil {
				t.Fatalf("ReconcileBudgetActions lost cancellation race: %v", err)
			}
			// Canonical Job must stay JobCancelled.
			job := loadLifecycleEntity[domain.Job](t, env, domain.KindJob, jobID)
			if job.State != domain.JobCancelled {
				t.Fatalf("canonical job state=%s, want cancelled", job.State)
			}
			// Canonical Attempt must record actual terminal outcome and measured usage.
			canonicalAtt := loadLifecycleEntity[domain.Attempt](t, env, domain.KindAttempt, attemptID)
			if canonicalAtt.State != tc.wantAttState || canonicalAtt.MeasuredUsage == nil || *canonicalAtt.MeasuredUsage != tc.usage {
				t.Fatalf("canonical attempt=%+v, want state=%s usage=%d", canonicalAtt, tc.wantAttState, tc.usage)
			}
			// attempt.completed event must be emitted.
			eventID := domain.DeterministicEntityID(domain.KindEvent, "node-attempt-completed-v1", attemptID)
			ev := loadLifecycleEntity[domain.Event](t, env, domain.KindEvent, eventID)
			if ev.Type != "attempt.completed" {
				t.Fatalf("emitted event type=%q, want attempt.completed", ev.Type)
			}
			// Budget settlement must have settled actual usage and cleared reservation.
			budgetKey := "{bud:" + budgetID + "}"
			if budget := env.fake.db[budgetKey]; budget["reserved"] != "0" || budget["spent"] != string(rune('0'+tc.usage)) {
				t.Fatalf("budget=%v, want reserved=0 spent=%d", budget, tc.usage)
			}
			// Both cancel_actions and budget_actions must drain to zero and pool runtime state must be clean.
			if pending, err := env.store.PendingCancellationActions(ctx, poolID, 10); err != nil || len(pending) != 0 {
				t.Fatalf("pending cancel_actions=%v err=%v, want empty", pending, err)
			}
			if pending, err := env.store.PendingBudgetActions(ctx, poolID, 10); err != nil || len(pending) != 0 {
				t.Fatalf("pending budget_actions=%v err=%v, want empty", pending, err)
			}
			if active, err := env.store.HasPoolRuntimeState(ctx, poolID); err != nil || active {
				t.Fatalf("HasPoolRuntimeState=%v err=%v, want false", active, err)
			}
		})
	}
}

func TestReconcileCanonicalJobStillRejectsNonCancellationTerminalConflicts(t *testing.T) {
	for _, tc := range []struct {
		name     string
		jobState domain.JobState
		attState domain.AttemptState
	}{
		{name: "succeeded job vs failed attempt", jobState: domain.JobSucceeded, attState: domain.AttemptFailed},
		{name: "failed job vs succeeded attempt", jobState: domain.JobFailed, attState: domain.AttemptSucceeded},
		{name: "succeeded job vs cancelled attempt", jobState: domain.JobSucceeded, attState: domain.AttemptCancelled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newNodeTestEnv(t)
			ctx := t.Context()
			poolID := createLifecyclePool(t, env)
			sysID := env.createSystemInPool(t, domain.SystemOnline, poolID)
			jobID, attemptID, _ := createLifecycleCanonicalPair(t, env, poolID, sysID)

			raw, rev, err := env.entities.Load(ctx, domain.KindJob, jobID)
			if err != nil {
				t.Fatal(err)
			}
			var job domain.Job
			if err := json.Unmarshal(raw, &job); err != nil {
				t.Fatal(err)
			}
			job.State = tc.jobState
			job.Revision = rev + 1
			updated, err := json.Marshal(job)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := env.entities.Save(ctx, domain.KindJob, updated, rev); err != nil {
				t.Fatal(err)
			}

			err = env.svc.reconcileCanonicalJob(ctx, Attempt{ID: attemptID, JobID: jobID, State: tc.attState})
			if err == nil {
				t.Fatalf("reconcileCanonicalJob(%s vs %s) unexpectedly succeeded", tc.jobState, tc.attState)
			}
		})
	}
}
