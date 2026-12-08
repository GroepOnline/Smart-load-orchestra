package nodeapi

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/wsticket"
)

type memNodeTickets struct {
	items map[string]wsticket.Record
	next  int
}

func (m *memNodeTickets) Issue(ctx context.Context, subject string, ttl time.Duration) (wsticket.Record, error) {
	if m.items == nil {
		m.items = map[string]wsticket.Record{}
	}
	m.next++
	rec := wsticket.Record{Token: "node-ticket-" + string(rune('a'+m.next)), Subject: subject, ExpiresAt: time.UnixMilli(1700000000000).Add(ttl)}
	m.items[rec.Token] = rec
	return rec, nil
}
func (m *memNodeTickets) Consume(ctx context.Context, token string) (wsticket.Record, error) {
	rec, ok := m.items[token]
	if !ok {
		return wsticket.Record{}, wsticket.ErrNotFound
	}
	delete(m.items, token)
	return rec, nil
}

type nodeTestEnv struct {
	fake     *fakeServer
	clock    *testClock
	svc      *Service
	store    *redisstore.Store
	ids      *domain.ULIDGenerator
	entities *redisstore.EntityStore
}

func TestBudgetSettlementRejectsMissingUsage(t *testing.T) {
	svc := new(Service)
	budgetID := "budget"
	if err := svc.settleAttemptBudget(t.Context(), Attempt{ID: "attempt", budgetID: &budgetID}); err == nil || !strings.Contains(err.Error(), "missing terminal usage") {
		t.Fatalf("missing terminal usage error = %v", err)
	}
	noBudget := ""
	if err := svc.settleAttemptBudget(t.Context(), Attempt{ID: "unbudgeted", budgetID: &noBudget}); err != nil {
		t.Fatalf("settle unbudgeted attempt: %v", err)
	}
	if settled, failed := svc.BudgetSettlementCounts(); settled != 0 || failed != 1 {
		t.Fatalf("settlement counts = (%d, %d), want (0, 1)", settled, failed)
	}
}

func newNodeTestEnv(t *testing.T) *nodeTestEnv {
	t.Helper()
	base := newControlTestEnv(t, 16)
	pin := redisstore.NewStandalonePin(newClient(t, base.fake.addr))
	store, err := redisstore.NewStore(pin, base.clock)
	if err != nil {
		t.Fatal(err)
	}
	ids, err := domain.NewULIDGenerator(base.clock, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{
		AcceptLeaseTTL:          20 * time.Second,
		RunningLeaseTTL:         45 * time.Second,
		IdempotencyTTL:          time.Minute,
		IdempotencyTenant:       "node-test",
		TicketTTL:               time.Minute,
		TicketTenant:            "node-ws-test",
		ChannelPollInterval:     10 * time.Millisecond,
		SettlementRetryInterval: 10 * time.Millisecond,
		SettlementScanPageSize:  10,
		ChannelPageLimit:        10,
		ReaperBatchSize:         10,
		MaxBodyBytes:            1 << 20,
		MaxLogMessages:          8,
		MaxLogMessageBytes:      128,
		MaxStoredLogLines:       64,
		LogRetentionTTL:         time.Minute,
		EventShardCount:         16,
		WritePin:                redisstore.Pin{},
	}
	svc, err := NewService(cfg, Dependencies{
		Entities:    base.entities,
		Outbox:      base.outbox,
		Store:       store,
		Slots:       pin,
		Idempotency: base.idem,
		Tickets:     &memNodeTickets{},
		Clock:       base.clock,
		IDs:         ids,
	})
	if err != nil {
		t.Fatal(err)
	}
	return &nodeTestEnv{fake: base.fake, clock: base.clock, svc: svc, store: store, ids: ids, entities: base.entities}
}

func (e *nodeTestEnv) id(t *testing.T, kind domain.EntityKind) string {
	t.Helper()
	id, err := e.ids.NewEntityID(kind)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func (e *nodeTestEnv) createSystem(t *testing.T, status domain.SystemStatus) (string, string) {
	t.Helper()
	poolID := e.id(t, domain.KindPool)
	sysID := e.id(t, domain.KindSystem)
	now := e.clock.Now().UTC()
	sys := domain.System{
		Envelope:      domain.Envelope{ID: sysID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		AdapterTypeID: e.id(t, domain.KindAdapterType), PoolID: poolID, Tier: 1,
		Resources:          domain.Resources{CPUMillis: 4000, MemoryBytes: 4096},
		SupportedIsolation: []string{"moby-rootless"},
		HandoffModes:       []domain.HandoffMode{domain.HandoffJITEphemeral},
		Capabilities:       []string{"linux"}, Labels: []string{"amd64"}, TrustPolicy: "trusted",
		MaxConcurrency: 2, Status: status,
	}
	raw, err := json.Marshal(sys)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.entities.Create(context.Background(), domain.KindSystem, raw); err != nil {
		t.Fatal(err)
	}
	if err := e.entities.SyncPoolSystem(context.Background(), sys, 1); err != nil {
		t.Fatalf("sync system projection: %v", err)
	}
	return poolID, sysID
}

func offerTestAttempt(t *testing.T, store *redisstore.Store, poolID, sysID, attemptID, jobID string) {
	t.Helper()
	offerBudgetedTestAttempt(t, store, poolID, sysID, attemptID, jobID, "")
}

func offerBudgetedTestAttempt(t *testing.T, store *redisstore.Store, poolID, sysID, attemptID, jobID, budgetID string) {
	t.Helper()
	_, err := store.OfferAttempt(context.Background(), redisstore.OfferAttemptInput{
		BudgetID: budgetID,
		PoolID:   poolID, SystemID: sysID, AttemptID: attemptID, JobID: jobID,
		HandoffMode: domain.HandoffJITEphemeral, Isolation: "moby-rootless", EstimatedUnits: 1,
		Resources: domain.Resources{CPUMillis: 100, MemoryBytes: 100}, AcceptTTL: 30 * time.Second,
	}, redisstore.Pin{})
	if err != nil {
		t.Fatalf("offer attempt: %v", err)
	}
}

func TestEnrollmentLifecycleAndReplay(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	resources := domain.Resources{CPUMillis: 2000, MemoryBytes: 2048}
	raw := []byte(`{"capabilities":["linux"],"resources":{"cpu_millis":2000,"memory_bytes":2048}}`)
	enr, status, body, err := env.svc.EnrollNode(ctx, "enroll-1", raw, []string{"linux"}, resources)
	if err != nil {
		t.Fatal(err)
	}
	if status != 201 || enr.Status != domain.RegistrationPending || len(body) == 0 {
		t.Fatalf("bad enrollment: %d %#v", status, enr)
	}
	_, replayStatus, replayBody, err := env.svc.EnrollNode(ctx, "enroll-1", raw, []string{"linux"}, resources)
	if err != nil {
		t.Fatal(err)
	}
	if replayStatus != 201 || string(replayBody) != string(body) {
		t.Fatalf("replay mismatch")
	}
	got, err := env.svc.GetEnrollment(ctx, enr.ID)
	if err != nil || got.ID != enr.ID {
		t.Fatalf("get enrollment: %#v %v", got, err)
	}
	if _, err := env.svc.GetEnrollment(ctx, "reg_missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing err=%v", err)
	}
	if _, _, _, err := env.svc.EnrollNode(ctx, "bad", []byte(`{}`), nil, resources); err == nil {
		t.Fatal("invalid enrollment accepted")
	}
}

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

	if err := env.svc.AppendAttemptLogs(ctx, sysID, attemptID, att.FenceToken, 0, []string{"one", "two"}, "log-1", []byte(`{"offset":0,"messages":["one","two"]}`)); err != nil {
		t.Fatal(err)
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
			done, status, _, err := env.svc.CompleteAttemptWithOutcomeClass(ctx, sysID, attemptID, att.FenceToken, tc.exitCode, tc.class, nil, "complete-"+attemptID, raw)
			if err != nil || status != 200 {
				t.Fatalf("complete status=%d err=%v", status, err)
			}
			if done.State != tc.wantState {
				t.Fatalf("state=%s, want %s", done.State, tc.wantState)
			}
			if done.OutcomeClass == nil || *done.OutcomeClass != tc.wantClass {
				t.Fatalf("outcome class=%v, want %s", done.OutcomeClass, tc.wantClass)
			}
		})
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
	if _, _, _, err := env.svc.CompleteAttemptWithOutcomeClass(ctx, sysID, attemptID, att.FenceToken, 1, "passed", nil, "complete-false-green", raw); !errors.Is(err, ErrUnprocessable) {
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
	if _, _, _, err := env.svc.CompleteAttemptWithOutcomeClass(ctx, sysID, attemptID, att.FenceToken, 0, "green", nil, "complete-bad-class", raw); !errors.Is(err, ErrUnprocessable) {
		t.Fatalf("invalid class err=%v", err)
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
	if err := env.store.CompleteAttempt(ctx, poolID, sysID, attemptID, att.FenceToken, redisstore.OutcomeSucceeded, domain.OutcomeClassPassed, "0", 1, redisstore.Pin{}); err != nil {
		t.Fatal(err)
	}
	processed, err := env.svc.SettleCompletedAttemptBudgets(ctx)
	if err != nil || processed != 1 {
		t.Fatalf("settlement recovery processed=%d err=%v", processed, err)
	}
	applied, spent, err := env.entities.SettleBudget(ctx, budgetID, attemptID, 1)
	if err != nil || applied || spent != 1 {
		t.Fatalf("settlement replay applied=%v spent=%d err=%v", applied, spent, err)
	}
	pending, err := env.store.PendingAttemptSettlements(ctx, poolID, 10)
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
		if withReservation {
			if _, _, err := env.entities.ReserveBudget(ctx, budgetID, attemptID, 1, env.clock.Now().Add(time.Minute).UnixMilli()); err != nil {
				t.Fatal(err)
			}
		}
		offerBudgetedTestAttempt(t, env.store, poolID, sysID, attemptID, jobID, budgetID)
		claimRaw := []byte(`{"attempt_id":"` + attemptID + `"}`)
		att, _, _, err := env.svc.ClaimLease(ctx, sysID, "claim-"+attemptID, claimRaw, attemptID)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, _, err := env.svc.CompleteAttempt(ctx, sysID, attemptID, att.FenceToken, 0, nil, "complete-"+attemptID, []byte(`{"exit_code":0}`)); err != nil {
			t.Fatal(err)
		}
	}

	blockedAttempt, missingJob, blockedBudget := env.id(t, domain.KindAttempt), env.id(t, domain.KindJob), env.id(t, domain.KindBudget)
	completeAttempt(blockedAttempt, missingJob, blockedBudget, false)
	env.clock.Advance(time.Millisecond)
	laterAttempt, laterJob, laterBudget := env.id(t, domain.KindAttempt), env.id(t, domain.KindJob), env.id(t, domain.KindBudget)
	completeAttempt(laterAttempt, laterJob, laterBudget, true)

	processed, err := env.svc.SettleCompletedAttemptBudgets(ctx)
	if err == nil {
		t.Fatal("settlement without its reservation unexpectedly succeeded")
	}
	if processed != 1 {
		t.Fatalf("processed=%d, want only later intent settled", processed)
	}
	env.clock.Advance(20 * time.Millisecond)
	pending, err := env.store.PendingAttemptSettlements(ctx, poolID, 10)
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
	if got := outcomeForExit(2); got != redisstore.OutcomeFailed {
		t.Fatalf("outcome=%v", got)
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
	completeRaw := []byte(`{"exit_code":0,"outcome_class":"missing_evidence","measured_usage":3}`)
	measured := int64(3)
	completed, _, _, err := env.svc.CompleteAttemptWithOutcomeClass(ctx, sysID, attemptID, claimed.FenceToken, 0, "missing_evidence", &measured, "complete-canonical", completeRaw)
	if err != nil {
		t.Fatal(err)
	}
	if completed.State != domain.AttemptFailed {
		t.Fatalf("runtime completion state=%s, want failed", completed.State)
	}
	if _, err := env.svc.SettleCompletedAttemptBudgets(ctx); err != nil {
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
	if event.Type != "attempt.completed" || event.Data["outcome_class"] != string(domain.OutcomeClassMissingEvidence) || event.Data["state"] != string(domain.AttemptFailed) {
		t.Fatalf("completion event=%#v", event)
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
	if _, err := env.svc.SettleCompletedAttemptBudgets(ctx); err != nil {
		t.Fatalf("settle/reconcile expired offer: %v", err)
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
