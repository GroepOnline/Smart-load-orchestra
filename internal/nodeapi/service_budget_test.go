package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func TestCompletionSettlesBudgetAndReaperExpiresReservation(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	attemptID, jobID, budgetID := env.id(t, domain.KindAttempt), env.id(t, domain.KindJob), env.id(t, domain.KindBudget)
	now := env.clock.Now().UTC()
	envdoc := func(id string) domain.Envelope {
		return domain.Envelope{ID: id, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now}
	}
	job := domain.Job{Envelope: envdoc(jobID), TenantID: "node-test", PoolID: poolID, SourceID: env.id(t, domain.KindSource), ProfileID: env.id(t, domain.KindExecutionProfile), Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1, IdempotencyKey: "job-settle", BudgetID: &budgetID, State: domain.JobQueued}
	raw, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindJob, raw); err != nil {
		t.Fatal(err)
	}
	budget := domain.Budget{Envelope: envdoc(budgetID), Unit: domain.UnitCredits, Window: domain.WindowTotal, Limit: 10}
	raw, err = json.Marshal(budget)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindBudget, raw); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.SyncBudgetLimit(ctx, budgetID, 10, 1); err != nil {
		t.Fatal(err)
	}
	if _, _, err := env.entities.ReserveBudget(ctx, budgetID, attemptID, 1, now.Add(10*time.Second).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)
	env.fake.hash("{pool:" + poolID + "}:att:" + attemptID)["budget_id"] = budgetID
	// Updating the Job after dispatch must not retarget the reservation.
	updatedJob := job
	replacementBudgetID := env.id(t, domain.KindBudget)
	updatedJob.BudgetID = &replacementBudgetID
	updatedJob.Revision++
	updatedRaw, err := json.Marshal(updatedJob)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := env.entities.Save(ctx, domain.KindJob, updatedRaw, job.Revision); err != nil {
		t.Fatal(err)
	}
	att, status, _, err := env.svc.ClaimLease(ctx, sysID, "settle-claim", []byte(`{"attempt_id":"`+attemptID+`"}`), attemptID)
	if err != nil || status != 200 {
		t.Fatalf("claim: %d %v", status, err)
	}
	reservationExpiry := env.fake.zsets["{bud:"+budgetID+"}:resv_active_exp"][attemptID]
	if want := now.Add(env.svc.cfg.RunningLeaseTTL).UnixMilli(); reservationExpiry < want {
		t.Fatalf("claim did not extend reservation expiry to running lease: got %d, want at least %d", reservationExpiry, want)
	}
	done, status, _, err := env.svc.CompleteAttempt(ctx, sysID, attemptID, att.FenceToken, 0, nil, "settle-complete", []byte(`{"exit_code":0}`))
	if err != nil || status != 200 || done.State != domain.AttemptSucceeded {
		t.Fatalf("complete: %d %#v %v", status, done, err)
	}
	if applied, spent, err := env.entities.SettleBudget(ctx, budgetID, attemptID, 1); err != nil || applied || spent != 1 {
		t.Fatalf("settlement replay applied=%v spent=%d err=%v, want idempotent spent 1", applied, spent, err)
	}
	if err := env.svc.releaseAttemptBudget(ctx, done); err != nil {
		t.Fatalf("settled budget release stays idempotent: %v", err)
	}
	if err := env.svc.releaseAttemptBudget(ctx, Attempt{JobID: "missing-job"}); err != nil {
		t.Fatalf("missing job budget release bypass: %v", err)
	}
	if err := env.svc.settleAttemptBudget(ctx, Attempt{EstimatedUnits: 1}); err == nil {
		t.Fatal("settlement without budget ownership unexpectedly succeeded")
	}
	missingReservation := done
	missingReservation.ID = "missing-reservation"
	if err := env.svc.settleAttemptBudget(ctx, missingReservation); err == nil {
		t.Fatal("missing reservation settlement = nil error")
	}
	jobWithoutBudget := job
	jobWithoutBudget.ID = env.id(t, domain.KindJob)
	jobWithoutBudget.BudgetID = nil
	raw, err = json.Marshal(jobWithoutBudget)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindJob, raw); err != nil {
		t.Fatal(err)
	}
	emptyBudget := ""
	if err := env.svc.settleAttemptBudget(ctx, Attempt{ID: "no-budget-attempt", JobID: jobWithoutBudget.ID, budgetID: &emptyBudget, EstimatedUnits: 1}); err != nil {
		t.Fatalf("job without budget settlement bypass: %v", err)
	}
	if err := env.svc.releaseAttemptBudget(ctx, Attempt{ID: "no-budget-attempt", JobID: jobWithoutBudget.ID}); err != nil {
		t.Fatalf("job without budget release bypass: %v", err)
	}
	if err := env.svc.extendAttemptBudget(ctx, Attempt{}, now.UnixMilli()); err != nil {
		t.Fatalf("empty job extension bypass: %v", err)
	}
	if err := env.svc.extendAttemptBudget(ctx, Attempt{JobID: "missing-job"}, now.UnixMilli()); err != nil {
		t.Fatalf("missing job extension bypass: %v", err)
	}
	if err := env.svc.extendAttemptBudget(ctx, Attempt{ID: "no-budget-attempt", JobID: jobWithoutBudget.ID}, now.UnixMilli()); err != nil {
		t.Fatalf("job without budget extension bypass: %v", err)
	}
	cancelled, cancelNow := context.WithCancel(ctx)
	cancelNow()
	if err := env.svc.settleAttemptBudget(cancelled, missingReservation); err == nil {
		t.Fatal("cancelled settlement load = nil error")
	}
	if err := env.svc.extendAttemptBudget(cancelled, Attempt{JobID: jobID}, now.UnixMilli()); err == nil {
		t.Fatal("cancelled extension load = nil error")
	}
	if err := env.svc.releaseAttemptBudget(cancelled, Attempt{JobID: jobID}); err == nil {
		t.Fatal("cancelled release load = nil error")
	}

	pool := domain.Pool{Envelope: envdoc(poolID), Name: "reaper", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}}}
	rawPool, err := json.Marshal(pool)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindPool, rawPool); err != nil {
		t.Fatal(err)
	}

	expiredBudgetID := env.id(t, domain.KindBudget)
	budget.ID = expiredBudgetID
	raw, err = json.Marshal(budget)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindBudget, raw); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.SyncBudgetLimit(ctx, expiredBudgetID, 10, 1); err != nil {
		t.Fatal(err)
	}
	if _, _, err := env.entities.ReserveBudget(ctx, expiredBudgetID, "expired-attempt", 2, now.Add(time.Minute).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	interruptedID := env.id(t, domain.KindAttempt)
	if _, _, err := env.entities.ReserveBudget(ctx, budgetID, interruptedID, 1, now.Add(10*time.Second).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	offerTestAttempt(t, env.store, poolID, sysID, interruptedID, jobID)
	env.fake.hash("{pool:" + poolID + "}:att:" + interruptedID)["budget_id"] = budgetID
	claimed, status, _, err := env.svc.ClaimLease(ctx, sysID, "interrupted-claim", []byte(`{"attempt_id":"`+interruptedID+`"}`), interruptedID)
	if err != nil || status != 200 || claimed.FenceToken < 1 {
		t.Fatalf("interrupted claim: %d %#v %v", status, claimed, err)
	}
	env.clock.Advance(2 * time.Minute)
	reaped, err := env.svc.ReapExpiredLeases(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if reaped != 2 {
		t.Fatalf("reaped=%d, want one interrupted lease and one expired budget reservation", reaped)
	}
	after, err := env.svc.readAttempt(ctx, poolID, interruptedID)
	if err != nil || after.State != domain.AttemptReconciling || after.FenceToken == claimed.FenceToken {
		t.Fatalf("interrupted attempt did not reconcile with a fresh fence: %+v err=%v", after, err)
	}
	if exists := env.fake.db["{bud:"+budgetID+"}:resv"][interruptedID]; exists != "" {
		t.Fatalf("interrupted reservation %q was not released", interruptedID)
	}
}

type failingSettlementPin struct {
	redisstore.DurabilityPin
	errSettlement error
}

func (p failingSettlementPin) Run(ctx context.Context, script *redisstore.Script, keys []string, args []any, pin redisstore.Pin) (any, error) {
	if script == redisstore.BudgetSettle {
		return nil, p.errSettlement
	}
	return p.DurabilityPin.Run(ctx, script, keys, args, pin)
}

func TestLegacyBudgetedAttemptExtendsAndSettlesFallbackReservation(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := t.Context()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	attemptID, jobID, budgetID := env.id(t, domain.KindAttempt), env.id(t, domain.KindJob), env.id(t, domain.KindBudget)
	now := env.clock.Now().UTC()
	pool := domain.Pool{
		Envelope: domain.Envelope{ID: poolID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Name:     "legacy settlement",
		Tiers:    []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
	}
	poolRaw, err := json.Marshal(pool)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindPool, poolRaw); err != nil {
		t.Fatal(err)
	}
	job := domain.Job{
		Envelope: domain.Envelope{ID: jobID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		TenantID: "node-test", PoolID: poolID, SourceID: env.id(t, domain.KindSource), ProfileID: env.id(t, domain.KindExecutionProfile),
		Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral, EstimatedUnits: 1,
		IdempotencyKey: "legacy-budget-job", BudgetID: &budgetID, State: domain.JobQueued,
	}
	raw, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindJob, raw); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.SyncBudgetLimit(ctx, budgetID, 10, 1); err != nil {
		t.Fatal(err)
	}
	if _, _, err := env.entities.ReserveBudget(ctx, budgetID, attemptID, 1, now.Add(10*time.Second).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)
	delete(env.fake.hash("{pool:"+poolID+"}:att:"+attemptID), "budget_id")

	claimed, status, _, err := env.svc.ClaimLease(ctx, sysID, "legacy-claim", []byte("{}"), attemptID)
	if err != nil || status != 200 {
		t.Fatalf("legacy claim status=%d err=%v", status, err)
	}
	if got := env.fake.zsets["{bud:"+budgetID+"}:resv_active_exp"][attemptID]; got != claimed.LeaseExpiresAtMs {
		t.Fatalf("legacy reservation expiry=%d, want lease deadline %d", got, claimed.LeaseExpiresAtMs)
	}

	errSettlementUnavailable := errors.New("injected settlement failure")
	deps := env.svc.deps
	deps.Store, err = redisstore.NewStore(failingSettlementPin{
		DurabilityPin: env.svc.deps.Slots,
		errSettlement: errSettlementUnavailable,
	}, env.clock)
	if err != nil {
		t.Fatal(err)
	}
	failingService, err := NewService(env.svc.cfg, deps)
	if err != nil {
		t.Fatal(err)
	}
	if _, status, _, err := failingService.CompleteAttempt(ctx, sysID, attemptID, claimed.FenceToken, 0, nil, "legacy-complete", []byte("{}")); err != nil || status != 200 {
		t.Fatalf("legacy completion status=%d err=%v, want deferred settlement success", status, err)
	}
	if pending, err := env.store.PendingBudgetActions(ctx, poolID, 10); err != nil || len(pending) != 1 || pending[0] != attemptID {
		t.Fatalf("pending legacy settlements = %v, err = %v, want %s", pending, err, attemptID)
	}

	// A fresh service recovers from Valkey before any completion retry. A
	// later Job change must not redirect the queued settlement.
	job.BudgetID = nil
	job.Revision++
	raw, err = json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := env.entities.Save(ctx, domain.KindJob, raw, 1); err != nil {
		t.Fatal(err)
	}
	restarted, err := NewService(env.svc.cfg, env.svc.deps)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := restarted.ReconcileBudgetActions(ctx, time.Second); err != nil {
		t.Fatal(err)
	}
	if pending, err := env.store.PendingBudgetActions(ctx, poolID, 10); err != nil || len(pending) != 0 {
		t.Fatalf("pending settlements after recovery = %v, err = %v, want none", pending, err)
	}
	if budget := env.fake.db["{bud:"+budgetID+"}"]; budget["reserved"] != "0" || budget["spent"] != "1" {
		t.Fatalf("budget after reconciliation = %v, want one spent and none reserved before HTTP replay", budget)
	}
	if _, status, _, err := restarted.CompleteAttempt(ctx, sysID, attemptID, claimed.FenceToken, 0, nil, "legacy-complete", []byte("{}")); err != nil || status != 200 {
		t.Fatalf("legacy completion status=%d err=%v", status, err)
	}
	if applied, spent, err := env.entities.SettleBudget(ctx, budgetID, attemptID, 1); err != nil || applied || spent != 1 {
		t.Fatalf("legacy settlement replay applied=%v spent=%d err=%v, want idempotent spent 1", applied, spent, err)
	}
}

func TestReapedOfferReservationClaimDoesNotMutatePool(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := t.Context()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	budgetID, jobID, attemptID := env.id(t, domain.KindBudget), env.id(t, domain.KindJob), env.id(t, domain.KindAttempt)
	if err := env.entities.SyncBudgetLimit(ctx, budgetID, 10, 1); err != nil {
		t.Fatal(err)
	}
	if _, _, err := env.entities.ReserveBudget(ctx, budgetID, attemptID, 1, env.clock.Now().Add(time.Second).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	offer, err := env.store.OfferAttempt(ctx, redisstore.OfferAttemptInput{
		PoolID: poolID, SystemID: sysID, AttemptID: attemptID, JobID: jobID, BudgetID: budgetID,
		HandoffMode: domain.HandoffJITEphemeral, Isolation: "moby-rootless", EstimatedUnits: 1,
		Resources: domain.Resources{CPUMillis: 100, MemoryBytes: 100}, AcceptTTL: 30 * time.Second,
	}, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	env.clock.Advance(2 * time.Second)
	reaped, err := env.store.ReapExpiredReservations(ctx, budgetID, 10, redisstore.Pin{})
	if err != nil || reaped != 1 {
		t.Fatalf("reaped=%d err=%v, want the expired offer reservation", reaped, err)
	}
	if _, _, _, err := env.svc.ClaimLease(ctx, sysID, "reaped-reservation-claim", []byte("{}"), attemptID); !errors.Is(err, ErrConflict) {
		t.Fatalf("claim without owned reservation error=%v, want conflict", err)
	}
	att, err := env.svc.readAttempt(ctx, poolID, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	if att.State != domain.AttemptOffered || att.FenceToken != offer.FenceToken || att.LeaseExpiresAtMs != offer.LeaseExpiresAtMs {
		t.Fatalf("claim mutated pool attempt without budget ownership: %+v, offer %+v", att, offer)
	}
	ctr, err := redisstore.PoolCtrKey(poolID)
	if err != nil {
		t.Fatal(err)
	}
	if inflight := env.fake.hash(ctr)["inflight"]; inflight != "" && inflight != "0" {
		t.Fatalf("inflight=%q after rejected claim", inflight)
	}
}

func TestLeaseBudgetFailuresPreserveFencingAndOwnedReservations(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := t.Context()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	budgetID, jobID := env.id(t, domain.KindBudget), env.id(t, domain.KindJob)
	if err := env.entities.SyncBudgetLimit(ctx, budgetID, 10, 1); err != nil {
		t.Fatal(err)
	}
	offer := func() string {
		t.Helper()
		id := env.id(t, domain.KindAttempt)
		_, err := env.store.OfferAttempt(ctx, redisstore.OfferAttemptInput{
			PoolID: poolID, SystemID: sysID, AttemptID: id, JobID: jobID, BudgetID: budgetID,
			HandoffMode: domain.HandoffJITEphemeral, Isolation: "moby-rootless", EstimatedUnits: 1,
			Resources: domain.Resources{CPUMillis: 100, MemoryBytes: 100}, AcceptTTL: 30 * time.Second,
		}, redisstore.Pin{})
		if err != nil {
			t.Fatal(err)
		}
		return id
	}

	expired := offer()
	expiresAt := env.clock.Now().Add(time.Second)
	if _, _, err := env.entities.ReserveBudget(ctx, budgetID, expired, 1, expiresAt.UnixMilli()); err != nil {
		t.Fatal(err)
	}
	env.clock.Advance(time.Second)
	expiryKey := "{bud:" + budgetID + "}:resv_exp"
	activeExpiryKey := "{bud:" + budgetID + "}:resv_active_exp"
	if _, status, _, err := env.svc.ClaimLease(ctx, sysID, "expired-budget-claim", []byte("{}"), expired); !errors.Is(err, ErrConflict) {
		t.Fatalf("expired pending reservation claim status=%d err=%v, want conflict", status, err)
	}
	expiredAttempt, err := env.svc.readAttempt(ctx, poolID, expired)
	if err != nil {
		t.Fatal(err)
	}
	if expiredAttempt.State != domain.AttemptOffered {
		t.Fatalf("expired pending claim mutated attempt to %+v", expiredAttempt)
	}
	if got := env.fake.zsets[expiryKey][expired]; got != expiresAt.UnixMilli() {
		t.Fatalf("expired pending reservation expiry=%d, want unchanged %d", got, expiresAt.UnixMilli())
	}

	recoverable := offer()
	// Budget ownership is installed before the pool mutation. A missing
	// reservation therefore fails closed without creating a half-claimed attempt.
	if _, _, _, err := env.svc.ClaimLease(ctx, sysID, "retryable-claim", []byte("{}"), recoverable); !errors.Is(err, ErrConflict) {
		t.Fatalf("initial claim without reservation error=%v", err)
	}
	beforeRecovery, err := env.svc.readAttempt(ctx, poolID, recoverable)
	if err != nil {
		t.Fatal(err)
	}
	if beforeRecovery.State != domain.AttemptOffered {
		t.Fatalf("missing budget mutated attempt to %+v", beforeRecovery)
	}
	if _, _, err := env.entities.ReserveBudget(ctx, budgetID, recoverable, 1, env.clock.Now().Add(time.Second).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	afterRecovery, _, _, err := env.svc.ClaimLease(ctx, sysID, "retryable-claim", []byte("{}"), recoverable)
	if err != nil || afterRecovery.FenceToken != beforeRecovery.FenceToken || afterRecovery.Revision != beforeRecovery.Revision+1 {
		t.Fatalf("claim after budget recovery=%+v before=%+v error=%v", afterRecovery, beforeRecovery, err)
	}
	if got := env.fake.zsets[activeExpiryKey][recoverable]; got != afterRecovery.LeaseExpiresAtMs {
		t.Fatalf("recovered reservation expires at %d, want %d", got, afterRecovery.LeaseExpiresAtMs)
	}
	if _, _, _, err := env.svc.CompleteAttempt(ctx, sysID, recoverable, afterRecovery.FenceToken, 0, nil, "settle-recovered", []byte("{}")); err != nil {
		t.Fatal(err)
	}
	live := offer()
	if _, _, err := env.entities.ReserveBudget(ctx, budgetID, live, 1, env.clock.Now().Add(time.Second).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	claimed, _, _, err := env.svc.ClaimLease(ctx, sysID, "live-budget-claim", []byte("{}"), live)
	if err != nil {
		t.Fatal(err)
	}
	reservedUntil := env.fake.zsets[activeExpiryKey][live]
	env.clock.Advance(time.Second)
	if _, _, _, err := env.svc.RenewLease(ctx, sysID, live, claimed.FenceToken+1, "bad-fence-renew", []byte("{}")); !errors.Is(err, ErrConflict) || !strings.Contains(err.Error(), "ERR_FENCE_MISMATCH") {
		t.Fatalf("wrong-fence renew error=%v", err)
	}
	if got := env.fake.zsets[activeExpiryKey][live]; got != reservedUntil {
		t.Fatalf("rejected renewal changed reservation to %d, want %d", got, reservedUntil)
	}
	env.fake.zsets[activeExpiryKey][live] = env.clock.Now().Add(-time.Millisecond).UnixMilli()
	renewed, _, _, err := env.svc.RenewLease(ctx, sysID, live, claimed.FenceToken, "expired-active-renew", []byte("{}"))
	if err != nil {
		t.Fatalf("renew with expired active reservation deadline: %v", err)
	}
	if got := env.fake.zsets[activeExpiryKey][live]; got != renewed.LeaseExpiresAtMs {
		t.Fatalf("active reservation expiry=%d, want renewed lease deadline %d", got, renewed.LeaseExpiresAtMs)
	}
	if _, err := env.store.BudgetRelease(ctx, budgetID, live, redisstore.Pin{}); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := env.svc.RenewLease(ctx, sysID, live, claimed.FenceToken, "missing-budget-renew", []byte("{}")); !errors.Is(err, ErrConflict) {
		t.Fatalf("missing budget renew error=%v, want conflict", err)
	}
	if _, status, _, err := env.svc.CompleteAttempt(ctx, sysID, live, claimed.FenceToken, 0, nil, "missing-budget-complete", []byte("{}")); err != nil || status != 200 {
		t.Fatalf("missing budget completion status=%d err=%v, want terminal fact accepted", status, err)
	}
}

func TestValidateLogBatchBoundaries(t *testing.T) {
	env := newNodeTestEnv(t)
	if err := env.svc.validateLogBatch(-1, []string{"x"}); err == nil {
		t.Fatal("negative log offset accepted")
	}
	if err := env.svc.validateLogBatch(0, nil); err == nil {
		t.Fatal("empty log batch accepted")
	}
	if err := env.svc.validateLogBatch(0, make([]string, env.svc.cfg.MaxLogMessages+1)); err == nil {
		t.Fatal("oversized log message count accepted")
	}
	if err := env.svc.validateLogBatch(0, []string{strings.Repeat("x", int(env.svc.cfg.MaxLogMessageBytes)+1)}); err == nil {
		t.Fatal("oversized log message accepted")
	}
	if err := env.svc.validateLogBatch(9223372036854775807, []string{"x"}); err == nil {
		t.Fatal("overflowing log offset accepted")
	}
	if err := env.svc.validateLogBatch(0, []string{"x"}); err != nil {
		t.Fatalf("valid log batch rejected: %v", err)
	}
}

func TestLeaseMutationPreflightFailuresDoNotProtectBudget(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := t.Context()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	budgetID, jobID := env.id(t, domain.KindBudget), env.id(t, domain.KindJob)
	if err := env.entities.SyncBudgetLimit(ctx, budgetID, 10, 1); err != nil {
		t.Fatal(err)
	}
	offer := func() string {
		t.Helper()
		id := env.id(t, domain.KindAttempt)
		if _, _, err := env.entities.ReserveBudget(ctx, budgetID, id, 1, env.clock.Now().Add(time.Minute).UnixMilli()); err != nil {
			t.Fatal(err)
		}
		if _, err := env.store.OfferAttempt(ctx, redisstore.OfferAttemptInput{
			PoolID: poolID, SystemID: sysID, AttemptID: id, JobID: jobID, BudgetID: budgetID,
			HandoffMode: domain.HandoffJITEphemeral, Isolation: "moby-rootless", EstimatedUnits: 1,
			Resources: domain.Resources{CPUMillis: 100, MemoryBytes: 100}, AcceptTTL: time.Second,
		}, redisstore.Pin{}); err != nil {
			t.Fatal(err)
		}
		return id
	}
	pendingKey := "{bud:" + budgetID + "}:resv_exp"

	expiredOffer := offer()
	expiredPending := env.fake.zsets[pendingKey][expiredOffer]
	env.clock.Advance(2 * time.Second)
	if _, _, _, err := env.svc.ClaimLease(ctx, sysID, "expired-offer-claim", []byte("{}"), expiredOffer); !errors.Is(err, ErrConflict) {
		t.Fatalf("expired offer claim err=%v", err)
	}
	if got := env.fake.zsets[pendingKey][expiredOffer]; got != expiredPending {
		t.Fatalf("expired offer protection changed pending expiry to %d, want %d", got, expiredPending)
	}

	offered := offer()
	offeredPending := env.fake.zsets[pendingKey][offered]
	offeredAtt, err := env.svc.readAttempt(ctx, poolID, offered)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := env.svc.RenewLease(ctx, sysID, offered, offeredAtt.FenceToken, "offered-renew", []byte("{}")); !errors.Is(err, ErrConflict) {
		t.Fatalf("offered renew err=%v", err)
	}
	if got := env.fake.zsets[pendingKey][offered]; got != offeredPending {
		t.Fatalf("rejected renew protection changed pending expiry to %d, want %d", got, offeredPending)
	}
}

func TestRenewPreflightAndProtectionFailures(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := t.Context()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	budgetID, jobID, attemptID := env.id(t, domain.KindBudget), env.id(t, domain.KindJob), env.id(t, domain.KindAttempt)
	if err := env.entities.SyncBudgetLimit(ctx, budgetID, 10, 1); err != nil {
		t.Fatal(err)
	}
	if _, _, err := env.entities.ReserveBudget(ctx, budgetID, attemptID, 1, env.clock.Now().Add(time.Minute).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	if _, err := env.store.OfferAttempt(ctx, redisstore.OfferAttemptInput{
		PoolID: poolID, SystemID: sysID, AttemptID: attemptID, JobID: jobID, BudgetID: budgetID,
		HandoffMode: domain.HandoffJITEphemeral, Isolation: "moby-rootless", EstimatedUnits: 1,
		Resources: domain.Resources{CPUMillis: 100, MemoryBytes: 100}, AcceptTTL: time.Second,
	}, redisstore.Pin{}); err != nil {
		t.Fatal(err)
	}
	claimed, _, _, err := env.svc.ClaimLease(ctx, sysID, "preflight-claim", []byte("{}"), attemptID)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := env.svc.RenewLease(ctx, sysID, attemptID, claimed.FenceToken+1, "wrong-fence", []byte("{}")); !errors.Is(err, ErrConflict) {
		t.Fatalf("wrong fence err=%v", err)
	}
	if _, err := env.store.BudgetRelease(ctx, budgetID, attemptID, redisstore.Pin{}); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := env.svc.RenewLease(ctx, sysID, attemptID, claimed.FenceToken, "missing-budget-renew", []byte("{}")); !errors.Is(err, ErrConflict) {
		t.Fatalf("missing budget renew err=%v", err)
	}
	env.clock.Advance(time.Minute)
	if _, _, _, err := env.svc.RenewLease(ctx, sysID, attemptID, claimed.FenceToken, "expired-renew", []byte("{}")); !errors.Is(err, ErrConflict) {
		t.Fatalf("expired renew err=%v", err)
	}
	att, err := env.svc.readAttempt(ctx, poolID, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	if att.LeaseExpiresAtMs != claimed.LeaseExpiresAtMs {
		t.Fatalf("renew without budget mutated lease: got %+v want expiry %d", att, claimed.LeaseExpiresAtMs)
	}
}

func TestConsumeTicketRejectsWrongSubject(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := t.Context()
	ticket, err := env.svc.deps.Tickets.Issue(ctx, "sys-owner", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.svc.ConsumeTicket(ctx, "sys-other", ticket.Token); !errors.Is(err, ErrForbidden) {
		t.Fatalf("wrong subject err=%v", err)
	}
	valid, err := env.svc.deps.Tickets.Issue(ctx, "sys-owner", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.svc.ConsumeTicket(ctx, "sys-owner", valid.Token); err != nil {
		t.Fatalf("valid ticket err=%v", err)
	}
}

func TestLeaseRenewalReplayValidatesCurrentFence(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	now := env.clock.Now().UTC()
	pool := domain.Pool{Envelope: domain.Envelope{ID: poolID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now}, Name: "renew-replay-reaper", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}}}
	rawPool, err := json.Marshal(pool)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindPool, rawPool); err != nil {
		t.Fatal(err)
	}
	attemptID := env.id(t, domain.KindAttempt)
	jobID := env.id(t, domain.KindJob)
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)
	claimRaw := []byte(`{"attempt_id":"` + attemptID + `"}`)
	claimed, status, _, err := env.svc.ClaimLease(ctx, sysID, "claim-renew-replay", claimRaw, attemptID)
	if err != nil || status != 200 {
		t.Fatalf("claim status=%d err=%v", status, err)
	}
	renewRaw := []byte(`{}`)
	if _, status, _, err := env.svc.RenewLease(ctx, sysID, attemptID, claimed.FenceToken, "renew-before-reap", renewRaw); err != nil || status != 200 {
		t.Fatalf("initial renew status=%d err=%v", status, err)
	}
	if _, _, _, err := env.svc.RenewLease(ctx, sysID, attemptID, claimed.FenceToken+1, "renew-before-reap", renewRaw); !errors.Is(err, ErrConflict) {
		t.Fatalf("wrong-fence renewal replay err=%v, want conflict", err)
	}
	if _, status, _, err := env.svc.RenewLease(ctx, sysID, attemptID, claimed.FenceToken, "renew-before-reap", renewRaw); err != nil || status != 200 {
		t.Fatalf("exact live renewal replay status=%d err=%v", status, err)
	}
	env.clock.Advance(env.svc.cfg.RunningLeaseTTL + time.Millisecond)
	if reaped, err := env.svc.ReapExpiredLeases(ctx); err != nil || reaped != 1 {
		t.Fatalf("reaped=%d err=%v, want one expired lease", reaped, err)
	}
	if _, _, _, err := env.svc.RenewLease(ctx, sysID, attemptID, claimed.FenceToken, "renew-before-reap", renewRaw); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale renewal replay err=%v, want conflict after reaper fenced the attempt", err)
	}
}
