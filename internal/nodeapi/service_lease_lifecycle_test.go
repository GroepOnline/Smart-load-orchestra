package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func TestLeaseLifecycleLogsCompletionAndReplay(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	resources := domain.Resources{CPUMillis: 4000, MemoryBytes: 4096}
	hbRaw := []byte(`{"available_slots":1,"resources":{"cpu_millis":4000,"memory_bytes":4096}}`)
	status, body, err := env.svc.Heartbeat(ctx, sysID, "hb-1", hbRaw, 1, resources)
	if err != nil || status != 202 || len(body) == 0 {
		t.Fatalf("heartbeat: %d %v", status, err)
	}
	if st, replay, err := env.svc.Heartbeat(ctx, sysID, "hb-1", hbRaw, 1, resources); err != nil || st != 202 || string(replay) != string(body) {
		t.Fatalf("heartbeat replay")
	}

	attemptID := env.id(t, domain.KindAttempt)
	jobID := env.id(t, domain.KindJob)
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)

	claimRaw := []byte(`{"attempt_id":"` + attemptID + `"}`)
	att, status, claimBody, err := env.svc.ClaimLease(ctx, sysID, "claim-1", claimRaw, attemptID)
	if err != nil || status != 200 {
		t.Fatalf("claim: %d %v", status, err)
	}
	if att.State != domain.AttemptClaimed || att.FenceToken != 1 || att.SystemID != sysID {
		t.Fatalf("bad claim %#v", att)
	}
	if want := env.clock.Now().Add(env.svc.cfg.RunningLeaseTTL).UnixMilli(); att.LeaseExpiresAtMs != want {
		t.Fatalf("claim lease expires at %d, want running lease expiry %d", att.LeaseExpiresAtMs, want)
	}
	if _, st, replay, err := env.svc.ClaimLease(ctx, sysID, "claim-1", claimRaw, attemptID); err != nil || st != 200 || string(replay) != string(claimBody) {
		t.Fatalf("claim replay")
	}

	logRaw := []byte(`{"offset":0,"messages":["one","two"]}`)
	if err := env.svc.AppendAttemptLogs(ctx, sysID, attemptID, att.FenceToken, 0, []string{"one", "two"}, "log-1", logRaw); err != nil {
		t.Fatal(err)
	}
	if err := env.svc.AppendAttemptLogs(ctx, sysID, attemptID, att.FenceToken, 0, []string{"one", "two"}, "log-1", logRaw); err != nil {
		t.Fatalf("exact log replay: %v", err)
	}
	if err := env.svc.AppendAttemptLogs(ctx, sysID, attemptID, att.FenceToken+1, 0, []string{"one", "two"}, "log-1", logRaw); !errors.Is(err, ErrConflict) {
		t.Fatalf("wrong-fence log replay err=%v, want conflict", err)
	}
	if err := env.svc.AppendAttemptLogs(ctx, sysID, attemptID, att.FenceToken+1, 2, []string{"bad"}, "log-bad", []byte(`{}`)); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale log fence=%v", err)
	}

	renewRaw := []byte(`{}`)
	renewed, status, renewBody, err := env.svc.RenewLease(ctx, sysID, attemptID, att.FenceToken, "renew-1", renewRaw)
	if err != nil || status != 200 {
		t.Fatalf("renew: %d %v", status, err)
	}
	if renewed.State != domain.AttemptRunning || renewed.Revision <= att.Revision {
		t.Fatalf("bad renew %#v", renewed)
	}
	if _, st, replay, err := env.svc.RenewLease(ctx, sysID, attemptID, att.FenceToken, "renew-1", renewRaw); err != nil || st != 200 || string(replay) != string(renewBody) {
		t.Fatalf("renew replay")
	}
	if _, _, _, err := env.svc.RenewLease(ctx, sysID, attemptID, att.FenceToken+9, "renew-stale", renewRaw); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale renew=%v", err)
	}

	completeRaw := []byte(`{"exit_code":0,"measured_usage":-1}`)
	badMeasured := int64(-1)
	if _, _, _, err := env.svc.CompleteAttempt(ctx, sysID, attemptID, att.FenceToken, 0, &badMeasured, "complete-negative", completeRaw); !errors.Is(err, ErrUnprocessable) {
		t.Fatalf("negative measured usage err=%v", err)
	}
	tooLargeMeasured := int64(1 << 53)
	if _, _, _, err := env.svc.CompleteAttempt(ctx, sysID, attemptID, att.FenceToken, 0, &tooLargeMeasured, "complete-large", completeRaw); !errors.Is(err, ErrUnprocessable) {
		t.Fatalf("too-large measured usage err=%v", err)
	}
	badDuration := int64(-1)
	if _, _, _, err := env.svc.CompleteAttemptWithOutcomeClass(ctx, sysID, attemptID, att.FenceToken, 0, "", "", nil, &badDuration, nil, "complete-negative-duration", completeRaw); !errors.Is(err, ErrUnprocessable) {
		t.Fatalf("negative measured duration err=%v", err)
	}
	tooLargeDuration := int64(1 << 53)
	if _, _, _, err := env.svc.CompleteAttemptWithOutcomeClass(ctx, sysID, attemptID, att.FenceToken, 0, "", "", nil, &tooLargeDuration, nil, "complete-large-duration", completeRaw); !errors.Is(err, ErrUnprocessable) {
		t.Fatalf("too-large measured duration err=%v", err)
	}
	completeRaw = []byte(`{"exit_code":0,"measured_usage":2}`)
	measured := int64(2)
	done, status, completeBody, err := env.svc.CompleteAttempt(ctx, sysID, attemptID, att.FenceToken, 0, &measured, "complete-1", completeRaw)
	if err != nil || status != 200 {
		t.Fatalf("complete: %d %v", status, err)
	}
	if done.State != domain.AttemptSucceeded || done.MeasuredUsage == nil || *done.MeasuredUsage != 2 {
		t.Fatalf("bad completion %#v", done)
	}
	if _, st, replay, err := env.svc.CompleteAttempt(ctx, sysID, attemptID, att.FenceToken, 0, nil, "complete-1", completeRaw); err != nil || st != 200 || string(replay) != string(completeBody) {
		t.Fatalf("complete replay")
	}
	if _, _, _, err := env.svc.CompleteAttempt(ctx, sysID, attemptID, att.FenceToken+1, 0, nil, "complete-1", completeRaw); !errors.Is(err, ErrConflict) {
		t.Fatalf("wrong-fence complete replay err=%v, want conflict", err)
	}
}

func TestOutcomeClassTerminalMapping(t *testing.T) {
	cases := []struct {
		name        string
		exitCode    int64
		class       string
		wantState   domain.AttemptState
		wantClass   domain.OutcomeClass
		wantFailure bool
	}{
		{name: "default zero exit passes", exitCode: 0, wantState: domain.AttemptSucceeded, wantClass: domain.OutcomeClassPassed},
		{name: "default nonzero exit fails", exitCode: 1, wantState: domain.AttemptFailed, wantClass: domain.OutcomeClassFailed},
		{name: "skipped is not green", exitCode: 0, class: "skipped", wantState: domain.AttemptCancelled, wantClass: domain.OutcomeClassSkipped},
		{name: "cancelled is not green", exitCode: 0, class: "cancelled", wantState: domain.AttemptCancelled, wantClass: domain.OutcomeClassCancelled},
		{name: "superseded is not green", exitCode: 0, class: "superseded", wantState: domain.AttemptCancelled, wantClass: domain.OutcomeClassSuperseded},
		{name: "timed out is failed but distinct", exitCode: 124, class: "timed_out", wantState: domain.AttemptFailed, wantClass: domain.OutcomeClassTimedOut},
		{name: "infra error is failed but distinct", exitCode: 0, class: "infra_error", wantState: domain.AttemptFailed, wantClass: domain.OutcomeClassInfraError},
		{name: "missing evidence is failed but distinct", exitCode: 0, class: "missing_evidence", wantState: domain.AttemptFailed, wantClass: domain.OutcomeClassMissingEvidence},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newNodeTestEnv(t)
			ctx := context.Background()
			poolID, sysID := env.createSystem(t, domain.SystemOnline)
			attemptID, jobID := env.id(t, domain.KindAttempt), env.id(t, domain.KindJob)
			offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)
			claimRaw := []byte(`{"attempt_id":"` + attemptID + `"}`)
			att, _, _, err := env.svc.ClaimLease(ctx, sysID, "claim-"+attemptID, claimRaw, attemptID)
			if err != nil {
				t.Fatal(err)
			}
			completion := map[string]any{"exit_code": tc.exitCode, "completion_id": attemptID + ":completion"}
			if tc.class != "" {
				completion["outcome_class"] = tc.class
			}
			raw, err := json.Marshal(completion)
			if err != nil {
				t.Fatal(err)
			}
			done, status, _, err := env.svc.CompleteAttemptWithOutcomeClass(ctx, sysID, attemptID, att.FenceToken, tc.exitCode, tc.class, "", nil, nil, nil, "complete-"+attemptID, raw)
			if err != nil || status != 200 {
				t.Fatalf("complete status=%d err=%v", status, err)
			}
			if done.State != tc.wantState {
				t.Fatalf("state=%s, want %s", done.State, tc.wantState)
			}
			if done.OutcomeClass == nil || *done.OutcomeClass != tc.wantClass {
				t.Fatalf("outcome class=%v, want %s", done.OutcomeClass, tc.wantClass)
			}
			if done.LogComplete != nil {
				t.Fatalf("legacy completion without runner log evidence has log_complete=%v", *done.LogComplete)
			}
		})
	}
}

func TestLegacyCompletionEventOmitsLogCompleteness(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	measured := int64(1)
	class := domain.OutcomeClassPassed
	att := Attempt{
		ID:               env.id(t, domain.KindAttempt),
		JobID:            env.id(t, domain.KindJob),
		SystemID:         env.id(t, domain.KindSystem),
		State:            domain.AttemptSucceeded,
		OutcomeClass:     &class,
		MeasuredUsage:    &measured,
		HandoffMode:      domain.HandoffJITEphemeral,
		IsolationClass:   "moby-rootless",
		EstimatedUnits:   1,
		FenceToken:       1,
		LeaseExpiresAtMs: env.clock.Now().Add(time.Minute).UnixMilli(),
	}
	if err := env.svc.emitAttemptCompleted(ctx, att); err != nil {
		t.Fatal(err)
	}
	eventID := domain.DeterministicEntityID(domain.KindEvent, "node-attempt-completed-v1", att.ID)
	raw, _, err := env.entities.Load(ctx, domain.KindEvent, eventID)
	if err != nil {
		t.Fatal(err)
	}
	var event domain.Event
	if err := json.Unmarshal(raw, &event); err != nil {
		t.Fatal(err)
	}
	if _, ok := event.Data["log_complete"]; ok {
		t.Fatalf("legacy completion event invents log completeness: %#v", event.Data)
	}
}

func TestOutcomeClassRejectsFalseGreenInput(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	attemptID, jobID := env.id(t, domain.KindAttempt), env.id(t, domain.KindJob)
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)
	claimRaw := []byte(`{"attempt_id":"` + attemptID + `"}`)
	att, _, _, err := env.svc.ClaimLease(ctx, sysID, "claim-false-green", claimRaw, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	raw := []byte(`{"exit_code":1,"completion_id":"false-green","outcome_class":"passed"}`)
	if _, _, _, err := env.svc.CompleteAttemptWithOutcomeClass(ctx, sysID, attemptID, att.FenceToken, 1, "passed", "", nil, nil, nil, "complete-false-green", raw); !errors.Is(err, ErrUnprocessable) {
		t.Fatalf("passed/nonzero err=%v", err)
	}
	after, err := env.svc.readAttempt(ctx, poolID, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	if after.State != domain.AttemptClaimed || after.OutcomeClass != nil {
		t.Fatalf("false green mutated attempt: %#v", after)
	}

	raw = []byte(`{"exit_code":0,"completion_id":"bad-class","outcome_class":"green"}`)
	if _, _, _, err := env.svc.CompleteAttemptWithOutcomeClass(ctx, sysID, attemptID, att.FenceToken, 0, "green", "", nil, nil, nil, "complete-bad-class", raw); !errors.Is(err, ErrUnprocessable) {
		t.Fatalf("invalid class err=%v", err)
	}

	raw = []byte(`{"exit_code":0,"completion_id":"bad-digest","executor_digest":"sha256:not-hex"}`)
	if _, _, _, err := env.svc.CompleteAttemptWithOutcomeClass(ctx, sysID, attemptID, att.FenceToken, 0, "", "sha256:not-hex", nil, nil, nil, "complete-bad-digest", raw); !errors.Is(err, ErrUnprocessable) {
		t.Fatalf("invalid executor digest err=%v", err)
	}
}

func TestCompletionSettlementRecoversFromDurableIntent(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	now := env.clock.Now().UTC()
	pool := domain.Pool{Envelope: domain.Envelope{ID: poolID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now}, Name: "settlement", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}}}
	poolRaw, err := json.Marshal(pool)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindPool, poolRaw); err != nil {
		t.Fatal(err)
	}
	attemptID, jobID, budgetID := env.id(t, domain.KindAttempt), env.id(t, domain.KindJob), env.id(t, domain.KindBudget)
	if err := env.entities.SyncBudgetLimit(ctx, budgetID, 10, 1); err != nil {
		t.Fatal(err)
	}
	if _, _, err := env.entities.ReserveBudget(ctx, budgetID, attemptID, 1, env.clock.Now().Add(time.Minute).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	offerBudgetedTestAttempt(t, env.store, poolID, sysID, attemptID, jobID, budgetID)
	claimRaw := []byte(`{"attempt_id":"` + attemptID + `"}`)
	att, _, _, err := env.svc.ClaimLease(ctx, sysID, "claim-settlement", claimRaw, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	// Commit the pool-slot completion without performing the inline settlement,
	// modeling a process crash immediately after the atomic write. No Job exists.
	if err := env.store.CompleteAttemptWithLegacyBudgetEvidence(ctx, poolID, sysID, attemptID, att.FenceToken, redisstore.OutcomeSucceeded, domain.OutcomeClassPassed, "0", "", 1, nil, nil, "", redisstore.Pin{}); err != nil {
		t.Fatal(err)
	}
	processed, err := env.svc.ReconcileBudgetActions(ctx, env.svc.cfg.SettlementRetryInterval)
	if err != nil || processed != 1 {
		t.Fatalf("settlement recovery processed=%d err=%v", processed, err)
	}
	applied, spent, err := env.entities.SettleBudget(ctx, budgetID, attemptID, 1)
	if err != nil || applied || spent != 1 {
		t.Fatalf("settlement replay applied=%v spent=%d err=%v", applied, spent, err)
	}
	pending, err := env.store.PendingBudgetActions(ctx, poolID, 10)
	if err != nil || len(pending) != 0 {
		t.Fatalf("pending=%v err=%v", pending, err)
	}
}

func TestSettlementFailureDoesNotBlockLaterIntents(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	now := env.clock.Now().UTC()
	pool := domain.Pool{Envelope: domain.Envelope{ID: poolID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now}, Name: "settlement-order", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}}}
	poolRaw, err := json.Marshal(pool)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(ctx, domain.KindPool, poolRaw); err != nil {
		t.Fatal(err)
	}

	completeAttempt := func(attemptID, jobID, budgetID string, withReservation bool) {
		t.Helper()
		if err := env.entities.SyncBudgetLimit(ctx, budgetID, 10, 1); err != nil {
			t.Fatal(err)
		}
		if _, _, err := env.entities.ReserveBudget(ctx, budgetID, attemptID, 1, env.clock.Now().Add(time.Minute).UnixMilli()); err != nil {
			t.Fatal(err)
		}
		offerBudgetedTestAttempt(t, env.store, poolID, sysID, attemptID, jobID, budgetID)
		claimRaw := []byte(`{"attempt_id":"` + attemptID + `"}`)
		att, _, _, err := env.svc.ClaimLease(ctx, sysID, "claim-"+attemptID, claimRaw, attemptID)
		if err != nil {
			t.Fatal(err)
		}
		if withReservation {
			if _, _, _, err := env.svc.CompleteAttempt(ctx, sysID, attemptID, att.FenceToken, 0, nil, "complete-"+attemptID, []byte(`{"exit_code":0}`)); err != nil {
				t.Fatal(err)
			}
			return
		}
		if err := env.store.CompleteAttemptWithLegacyBudgetEvidence(ctx, poolID, sysID, attemptID, att.FenceToken, redisstore.OutcomeSucceeded, domain.OutcomeClassPassed, "0", "", 1, nil, nil, "", redisstore.Pin{}); err != nil {
			t.Fatal(err)
		}
		if _, err := env.store.BudgetRelease(ctx, budgetID, attemptID, redisstore.Pin{}); err != nil {
			t.Fatal(err)
		}
	}

	blockedAttempt, missingJob, blockedBudget := env.id(t, domain.KindAttempt), env.id(t, domain.KindJob), env.id(t, domain.KindBudget)
	completeAttempt(blockedAttempt, missingJob, blockedBudget, false)
	env.clock.Advance(time.Millisecond)
	laterAttempt, laterJob, laterBudget := env.id(t, domain.KindAttempt), env.id(t, domain.KindJob), env.id(t, domain.KindBudget)
	completeAttempt(laterAttempt, laterJob, laterBudget, true)

	processed, err := env.svc.ReconcileBudgetActions(ctx, env.svc.cfg.SettlementRetryInterval)
	if err == nil {
		t.Fatal("settlement without its reservation unexpectedly succeeded")
	}
	if processed != 1 {
		t.Fatalf("processed=%d, want only later intent settled", processed)
	}
	env.clock.Advance(20 * time.Millisecond)
	pending, err := env.store.PendingBudgetActions(ctx, poolID, 10)
	if err != nil || len(pending) != 1 || pending[0] != blockedAttempt {
		t.Fatalf("pending=%v err=%v, want only blocked attempt", pending, err)
	}
	applied, spent, err := env.entities.SettleBudget(ctx, laterBudget, laterAttempt, 1)
	if err != nil || applied || spent != 1 {
		t.Fatalf("later settlement replay applied=%v spent=%d err=%v", applied, spent, err)
	}
}

func TestValidateLogBatchPolicyBounds(t *testing.T) {
	env := newNodeTestEnv(t)
	for name, tc := range map[string]struct {
		offset   int64
		messages []string
	}{
		"empty batch":   {0, nil},
		"too many":      {0, make([]string, env.svc.cfg.MaxLogMessages+1)},
		"message bytes": {0, []string{strings.Repeat("x", int(env.svc.cfg.MaxLogMessageBytes)+1)}},
		"offset end":    {math.MaxInt64, []string{"x", "y"}},
	} {
		if err := env.svc.validateLogBatch(tc.offset, tc.messages); !errors.Is(err, ErrUnprocessable) {
			t.Errorf("%s err=%v, want ErrUnprocessable", name, err)
		}
	}
}

func TestReapExpiredLeasesFencesAcrossPoolEntities(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	now := env.clock.Now().UTC()
	pool := domain.Pool{Envelope: domain.Envelope{ID: poolID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now}, Name: "reaper", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}}}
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
	att, _, _, err := env.svc.ClaimLease(ctx, sysID, "claim-reaper", claimRaw, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	env.clock.Advance(env.svc.cfg.RunningLeaseTTL + time.Millisecond)
	env.clock.Advance(2 * time.Minute)
	reaped, err := env.svc.ReapExpiredLeases(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if reaped != 1 {
		t.Fatalf("reaped=%d", reaped)
	}
	after, err := env.svc.readAttempt(ctx, poolID, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	if after.State != domain.AttemptReconciling || after.FenceToken == att.FenceToken {
		t.Fatalf("bad reaped attempt %#v", after)
	}
	if _, _, _, err := env.svc.CompleteAttempt(ctx, sysID, attemptID, att.FenceToken, 0, nil, "complete-stale", []byte(`{"exit_code":0}`)); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale completion=%v", err)
	}
}

func TestNaturalCompletionAfterCancellationMarkerFailsClosed(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	attemptID := env.id(t, domain.KindAttempt)
	jobID := env.id(t, domain.KindJob)
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)
	claimed, _, _, err := env.svc.ClaimLease(ctx, sysID, "claim-cancel-race", []byte(`{"attempt_id":"`+attemptID+`"}`), attemptID)
	if err != nil {
		t.Fatal(err)
	}
	if state, err := env.store.ActivateAttemptCancellation(ctx, poolID, attemptID, jobID, redisstore.Pin{}); err != nil || state != string(domain.AttemptClaimed) {
		t.Fatalf("request cancellation state=%q err=%v", state, err)
	}
	_, _, _, err = env.svc.CompleteAttemptWithOutcomeClass(ctx, sysID, attemptID, claimed.FenceToken, 0, "passed", "", nil, nil, nil, "complete-natural-race", []byte(`{"exit_code":0}`))
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("natural completion after cancellation marker err=%v, want conflict fail-closed", err)
	}
	att, err := env.svc.readAttempt(ctx, poolID, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	if att.State != domain.AttemptClaimed || att.OutcomeClass != nil || att.MeasuredUsage != nil {
		t.Fatalf("rejected natural completion mutated attempt=%+v", att)
	}
	_, _, _, err = env.svc.CompleteAttemptWithOutcomeClass(ctx, sysID, attemptID, claimed.FenceToken, 125, "cancelled", "", nil, nil, nil, "complete-cancelled-race", []byte(`{"exit_code":125,"outcome_class":"cancelled"}`))
	if err != nil {
		t.Fatalf("cancelled completion after marker: %v", err)
	}
}

func TestOfflineAndWrongSystemCannotClaim(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	_, otherID := env.createSystem(t, domain.SystemPaused)
	attemptID := env.id(t, domain.KindAttempt)
	jobID := env.id(t, domain.KindJob)
	key, _ := redisstore.PoolSystemKey(poolID, sysID)
	env.fake.mu.Lock()
	env.fake.hash(key)["status"] = "online"
	env.fake.mu.Unlock()
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)
	if _, _, _, err := env.svc.ClaimLease(ctx, otherID, "claim-off", []byte(`{"attempt_id":"`+attemptID+`"}`), attemptID); !errors.Is(err, ErrConflict) {
		t.Fatalf("offline claim=%v", err)
	}
	if _, _, _, err := env.svc.ClaimLease(ctx, otherID, "claim-other", []byte(`{"attempt_id":"`+attemptID+`"}`), attemptID); err == nil {
		t.Fatal("wrong system claim accepted")
	}
}

func TestValidationAndErrorBranches(t *testing.T) {
	env := newNodeTestEnv(t)
	validCfg := Config{AcceptLeaseTTL: time.Second, RunningLeaseTTL: time.Second, IdempotencyTTL: time.Second, IdempotencyTenant: "t", MaxBodyBytes: 1, MaxLogMessages: 1, MaxLogMessageBytes: 1, MaxStoredLogLines: 1, LogRetentionTTL: time.Second, EventShardCount: 1, WritePin: redisstore.Pin{}}
	validDeps := Dependencies{Entities: env.entities, Outbox: env.svc.deps.Outbox, Store: env.store, Slots: redisstore.NewStandalonePin(newClient(t, env.fake.addr)), Idempotency: newControlTestEnv(t, 16).idem, Clock: env.clock, IDs: env.ids}
	if _, err := NewService(Config{}, validDeps); err == nil {
		t.Fatal("empty config accepted")
	}
	badTTL := validCfg
	badTTL.AcceptLeaseTTL = 0
	if _, err := NewService(badTTL, validDeps); err == nil {
		t.Fatal("bad accept ttl accepted")
	}
	badDeps := validDeps
	badDeps.Entities = nil
	if _, err := NewService(validCfg, badDeps); err == nil {
		t.Fatal("nil entities accepted")
	}
	badDeps = validDeps
	badDeps.Store = nil
	if _, err := NewService(validCfg, badDeps); err == nil {
		t.Fatal("nil store accepted")
	}
	badDeps = validDeps
	badDeps.Slots = nil
	if _, err := NewService(validCfg, badDeps); err == nil {
		t.Fatal("nil slots accepted")
	}
	badDeps = validDeps
	badDeps.Idempotency = nil
	if _, err := NewService(validCfg, badDeps); err == nil {
		t.Fatal("nil idem accepted")
	}
	badDeps = validDeps
	badDeps.Clock = nil
	if _, err := NewService(validCfg, badDeps); err == nil {
		t.Fatal("nil clock accepted")
	}
	badDeps = validDeps
	badDeps.IDs = nil
	if _, err := NewService(validCfg, badDeps); err == nil {
		t.Fatal("nil ids accepted")
	}

	ctx := context.Background()
	if _, _, err := env.svc.Heartbeat(ctx, "missing", "h", []byte(`{}`), -1, domain.Resources{}); !errors.Is(err, ErrUnprocessable) {
		t.Fatalf("heartbeat validation=%v", err)
	}
	if _, _, _, err := env.svc.ClaimLease(ctx, "missing", "c", []byte(`{}`), ""); !errors.Is(err, ErrUnprocessable) {
		t.Fatalf("claim validation=%v", err)
	}
	if _, _, _, err := env.svc.ClaimLease(ctx, "missing", "c", []byte(`{}`), "att_x"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing system=%v", err)
	}
	if _, _, _, err := env.svc.RenewLease(ctx, "missing", "att_x", 1, "r", []byte(`{}`)); !errors.Is(err, ErrNotFound) {
		t.Fatalf("renew missing=%v", err)
	}
	if _, _, _, err := env.svc.CompleteAttempt(ctx, "missing", "att_x", 1, 1, nil, "c", []byte(`{}`)); !errors.Is(err, ErrNotFound) {
		t.Fatalf("complete missing=%v", err)
	}
	if got, err := normalizeOutcomeClass(2, ""); err != nil || got != domain.OutcomeClassFailed {
		t.Fatalf("outcome=%v err=%v", got, err)
	}
	for in, want := range map[error]error{
		redisstore.ErrNoAttempt:           ErrNotFound,
		redisstore.ErrFenceMismatch:       ErrConflict,
		redisstore.ErrNotHolder:           ErrForbidden,
		redisstore.ErrSystemNotOnline:     ErrConflict,
		redisstore.ErrAttemptNotClaimable: ErrConflict,
		redisstore.ErrAttemptState:        ErrConflict,
		redisstore.ErrNoLease:             ErrConflict,
	} {
		if got := translateLeaseErr(in); !errors.Is(got, want) {
			t.Errorf("translate %v = %v, want %v", in, got, want)
		}
	}
	if _, err := ParsePositiveFence("0"); err == nil {
		t.Fatal("zero fence accepted")
	}
	if got, err := ParsePositiveFence("2"); err != nil || got != 2 {
		t.Fatalf("fence=%d %v", got, err)
	}
}

func TestAttemptReadAndLogStateBranches(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	attemptID := env.id(t, domain.KindAttempt)
	key, err := redisstore.PoolAttemptKey(poolID, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	env.fake.mu.Lock()
	h := env.fake.hash(key)
	h["state"] = string(domain.AttemptClaimed)
	h["kind"] = string(domain.HandoffJITEphemeral)
	h["sys"] = sysID
	h["job"] = env.id(t, domain.KindJob)
	h["isolation"] = "moby-rootless"
	h["estimated_units"] = "2"
	h["fence"] = "7"
	h["lease_exp"] = "1"
	h["revision"] = "3"
	h["measured_usage"] = "5"
	env.fake.mu.Unlock()

	otherID := env.id(t, domain.KindSystem)
	now := env.clock.Now().UTC()
	other := domain.System{Envelope: domain.Envelope{ID: otherID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now}, AdapterTypeID: env.id(t, domain.KindAdapterType), PoolID: poolID, Tier: 1, Resources: domain.Resources{CPUMillis: 1, MemoryBytes: 1}, SupportedIsolation: []string{"moby-rootless"}, HandoffModes: []domain.HandoffMode{domain.HandoffJITEphemeral}, Capabilities: []string{"linux"}, Labels: []string{"amd64"}, TrustPolicy: "trusted", MaxConcurrency: 1, Status: domain.SystemOnline}
	oraw, _ := json.Marshal(other)
	if err := env.entities.Create(ctx, domain.KindSystem, oraw); err != nil {
		t.Fatal(err)
	}
	att, err := env.svc.readAttempt(ctx, poolID, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	if att.MeasuredUsage == nil || *att.MeasuredUsage != 5 || !att.CreatedAt.IsZero() {
		t.Fatalf("bad read %#v", att)
	}
	if err := env.svc.AppendAttemptLogs(ctx, otherID, attemptID, 7, 0, []string{"x"}, "l-holder", []byte(`{}`)); !errors.Is(err, ErrForbidden) {
		t.Fatalf("holder=%v", err)
	}
	if err := env.svc.AppendAttemptLogs(ctx, sysID, attemptID, 7, 0, []string{"x"}, "l-expired", []byte(`{}`)); !errors.Is(err, ErrConflict) {
		t.Fatalf("expired=%v", err)
	}
	h["lease_exp"] = "9999999999999"
	h["state"] = string(domain.AttemptSucceeded)
	if err := env.svc.AppendAttemptLogs(ctx, sysID, attemptID, 7, 0, []string{"x"}, "l-state", []byte(`{}`)); !errors.Is(err, ErrConflict) {
		t.Fatalf("state=%v", err)
	}
	if _, err := env.svc.readAttempt(ctx, poolID, env.id(t, domain.KindAttempt)); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing attempt=%v", err)
	}
}

func TestConfigValidationBranches(t *testing.T) {
	env := newNodeTestEnv(t)
	deps := Dependencies{Entities: env.entities, Outbox: env.svc.deps.Outbox, Store: env.store, Slots: redisstore.NewStandalonePin(newClient(t, env.fake.addr)), Idempotency: newControlTestEnv(t, 16).idem, Clock: env.clock, IDs: env.ids}
	base := Config{AcceptLeaseTTL: time.Second, RunningLeaseTTL: time.Second, IdempotencyTTL: time.Second, IdempotencyTenant: "t", MaxBodyBytes: 1, MaxLogMessages: 1, MaxLogMessageBytes: 1, MaxStoredLogLines: 1, LogRetentionTTL: time.Second, EventShardCount: 1}
	for name, mutate := range map[string]func(*Config){
		"running":  func(c *Config) { c.RunningLeaseTTL = 0 },
		"idem ttl": func(c *Config) { c.IdempotencyTTL = 0 },
		"tenant":   func(c *Config) { c.IdempotencyTenant = "" },
	} {
		cfg := base
		mutate(&cfg)
		if _, err := NewService(cfg, deps); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
}

func ctxBG() context.Context { return context.Background() }

func TestNodeTicketServiceValidation(t *testing.T) {
	env := newNodeTestEnv(t)
	_, sysID := env.createSystem(t, domain.SystemOnline)
	if _, _, _, err := env.svc.IssueTicket(context.Background(), sysID, ""); err == nil {
		t.Fatal("missing idempotency accepted")
	}
	if err := env.svc.ConsumeTicket(context.Background(), sysID, ""); err == nil {
		t.Fatal("empty consume accepted")
	}
	if err := env.svc.ConsumeTicket(context.Background(), sysID, "missing"); !errors.Is(err, ErrForbidden) {
		t.Fatalf("missing ticket %v", err)
	}
	if _, _, _, err := env.svc.IssueTicket(context.Background(), env.id(t, domain.KindSystem), "ticket-missing-system"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing system ticket err=%v", err)
	}
	_, offlineID := env.createSystem(t, domain.SystemStatus("offline"))
	if _, _, _, err := env.svc.IssueTicket(context.Background(), offlineID, "ticket-offline-system"); !errors.Is(err, ErrConflict) {
		t.Fatalf("offline system ticket err=%v", err)
	}
	if _, status, _, err := env.svc.IssueTicket(context.Background(), sysID, "ticket-offline-replay"); err != nil || status != 200 {
		t.Fatalf("initial ticket status=%d err=%v", status, err)
	}
	if _, status, _, err := env.svc.IssueTicket(context.Background(), sysID, "ticket-offline-replay"); err != nil || status != 200 {
		t.Fatalf("online ticket replay status=%d err=%v", status, err)
	}
	rawSystem, revision, err := env.entities.Load(context.Background(), domain.KindSystem, sysID)
	if err != nil {
		t.Fatal(err)
	}
	var system domain.System
	if err := json.Unmarshal(rawSystem, &system); err != nil {
		t.Fatal(err)
	}
	system.Status = domain.SystemStatus("offline")
	updatedSystem, err := json.Marshal(system)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := env.entities.SaveWithJournal(context.Background(), domain.KindSystem, updatedSystem, revision, "mut_ticket_offline", json.RawMessage(`{"test":"offline"}`), time.Minute, ""); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := env.svc.IssueTicket(context.Background(), sysID, "ticket-offline-replay"); !errors.Is(err, ErrConflict) {
		t.Fatalf("offline ticket replay err=%v, want conflict", err)
	}
	expired, err := env.svc.deps.Tickets.Issue(ctxBG(), sysID, time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	env.clock.Advance(time.Minute)
	if err := env.svc.ConsumeTicket(context.Background(), sysID, expired.Token); !errors.Is(err, ErrForbidden) {
		t.Fatalf("expired ticket err=%v", err)
	}
	cfg := Config{}
	if err := cfg.validate(); err == nil {
		t.Fatal("empty config accepted")
	}
	valid := Config{AcceptLeaseTTL: time.Millisecond, RunningLeaseTTL: time.Millisecond, IdempotencyTTL: time.Millisecond, IdempotencyTenant: "x", TicketTTL: time.Millisecond, TicketTenant: "x", ChannelPollInterval: time.Millisecond, SettlementRetryInterval: time.Millisecond, SettlementScanPageSize: 1, ChannelPageLimit: 1, ReaperBatchSize: 1, MaxBodyBytes: 1, MaxLogMessages: 1, MaxLogMessageBytes: 1, MaxStoredLogLines: 1, LogRetentionTTL: time.Millisecond, EventShardCount: 1, WritePin: redisstore.Pin{}}
	if err := valid.validate(); err != nil {
		t.Fatalf("valid config %v", err)
	}
	for _, check := range []struct {
		mutate func(*Config)
		want   string
	}{
		{func(c *Config) { c.AcceptLeaseTTL = 0 }, "accept lease TTL"},
		{func(c *Config) { c.RunningLeaseTTL = 0 }, "running lease TTL"},
		{func(c *Config) { c.IdempotencyTTL = 0 }, "idempotency TTL"},
		{func(c *Config) { c.IdempotencyTenant = "" }, "idempotency tenant"},
		{func(c *Config) { c.TicketTTL = 0 }, "ticket TTL"},
		{func(c *Config) { c.TicketTenant = "" }, "ticket tenant"},
		{func(c *Config) { c.ChannelPollInterval = 0 }, "channel poll interval"},
		{func(c *Config) { c.SettlementRetryInterval = 0 }, "settlement retry interval"},
		{func(c *Config) { c.SettlementScanPageSize = 0 }, "settlement scan page size"},
		{func(c *Config) { c.ChannelPageLimit = 0 }, "channel page limit"},
		{func(c *Config) { c.ReaperBatchSize = 0 }, "reaper batch size"},
		{func(c *Config) { c.MaxBodyBytes = 0 }, "max body bytes"},
		{func(c *Config) { c.MaxLogMessages = 0 }, "max log messages"},
		{func(c *Config) { c.MaxLogMessageBytes = 0 }, "max log message bytes"},
		{func(c *Config) { c.MaxStoredLogLines = 0 }, "max stored log lines"},
		{func(c *Config) { c.LogRetentionTTL = 0 }, "log retention TTL"},
	} {
		bad := valid
		check.mutate(&bad)
		if err := bad.validate(); err == nil || !strings.Contains(err.Error(), check.want) {
			t.Fatalf("%s: got %v", check.want, err)
		}
	}
	ordered := valid
	ordered.RunningLeaseTTL = 0
	ordered.IdempotencyTenant = ""
	if err := ordered.validate(); err == nil || !strings.Contains(err.Error(), "running lease TTL") {
		t.Fatalf("ordering: got %v", err)
	}
}

func TestDependencyValidationBranches(t *testing.T) {
	env := newNodeTestEnv(t)
	valid := env.svc.deps
	for _, mutate := range []func(*Dependencies){
		func(d *Dependencies) { d.Entities = nil }, func(d *Dependencies) { d.Store = nil }, func(d *Dependencies) { d.Slots = nil }, func(d *Dependencies) { d.Idempotency = nil }, func(d *Dependencies) { d.Tickets = nil }, func(d *Dependencies) { d.Clock = nil }, func(d *Dependencies) { d.IDs = nil },
	} {
		bad := valid
		mutate(&bad)
		if err := bad.validate(); err == nil {
			t.Fatal("invalid dependencies accepted")
		}
	}
	if _, err := NewService(env.svc.cfg, Dependencies{}); err == nil {
		t.Fatal("empty dependencies accepted")
	}
	if _, err := NewService(env.svc.cfg, valid); err != nil {
		t.Fatal(err)
	}
}
