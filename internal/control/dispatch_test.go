package control

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type recordingAttemptOfferStore struct {
	calls      int
	failUntil  int
	failErr    error
	lastAttID  string
	lastSysID  string
	lastJobID  string
	offeredIDs map[string]bool
}

func (r *recordingAttemptOfferStore) OfferAttempt(_ context.Context, _, sysID, attemptID, jobID string, _ domain.HandoffMode, _ string, _ int64, _ redisstore.Pin) error {
	r.calls++
	r.lastAttID = attemptID
	r.lastSysID = sysID
	r.lastJobID = jobID
	if r.calls <= r.failUntil {
		return r.failErr
	}
	if r.offeredIDs == nil {
		r.offeredIDs = make(map[string]bool)
	}
	if r.offeredIDs[attemptID] {
		return redisstore.ErrAttemptExists
	}
	r.offeredIDs[attemptID] = true
	return nil
}

func TestDispatchDeterministicIDsAndUniqueSagaEventIDs(t *testing.T) {
	optsA := MutateOptions{TenantID: "tenant-1", IdempotencyKey: "idem-a"}
	optsB := MutateOptions{TenantID: "tenant-1", IdempotencyKey: "idem-b"}
	traceA1, attA1 := deterministicDispatchIDs(optsA, "job_01J00000000000000000000001")
	traceA2, attA2 := deterministicDispatchIDs(optsA, "job_01J00000000000000000000001")
	if traceA1 != traceA2 || attA1 != attA2 {
		t.Fatalf("expected deterministic IDs across retries: (%s,%s) vs (%s,%s)", traceA1, attA1, traceA2, attA2)
	}
	traceB, attB := deterministicDispatchIDs(optsB, "job_01J00000000000000000000001")
	if traceA1 == traceB || attA1 == attB {
		t.Fatalf("expected distinct IDs for different idempotency keys")
	}

	h := newTestControlHarness(t, func(cfg *Config, _ *Dependencies) {
		cfg.DefaultDispatchMode = domain.DispatchLive
	})
	ctx := context.Background()
	pool, _, prf, src, _ := seedBasicInfra(t, h)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)

	job1, _, err := h.svc.CreateJob(ctx, MutateOptions{TenantID: "t1", IdempotencyKey: "disp-job-1"}, domain.Job{
		TenantID: "t1", PoolID: pool.ID, SourceID: src.ID, ProfileID: prf.ID,
		Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral,
		EstimatedUnits: 1, IdempotencyKey: "j1",
	})
	if err != nil {
		t.Fatal(err)
	}
	job2, _, err := h.svc.CreateJob(ctx, MutateOptions{TenantID: "t1", IdempotencyKey: "disp-job-2"}, domain.Job{
		TenantID: "t1", PoolID: pool.ID, SourceID: src.ID, ProfileID: prf.ID,
		Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral,
		EstimatedUnits: 1, IdempotencyKey: "j2",
	})
	if err != nil {
		t.Fatal(err)
	}

	decidedIDs := make(map[string]bool)
	offeredIDs := make(map[string]bool)
	for _, ev := range h.store.outbox {
		if ev.Type == "rule.evaluated" {
			t.Fatalf("live dispatch must not emit rule.evaluated event: %+v", ev)
		}
		if ev.Type == "dispatch.decided" {
			decidedIDs[ev.ID] = true
		}
		if ev.Type == "attempt.offered" {
			offeredIDs[ev.ID] = true
		}
	}
	if len(decidedIDs) != 2 {
		t.Fatalf("expected 2 unique dispatch.decided event IDs for jobs %s/%s, got %d", job1.ID, job2.ID, len(decidedIDs))
	}
	if len(offeredIDs) != 2 {
		t.Fatalf("expected 2 unique attempt.offered event IDs, got %d", len(offeredIDs))
	}
}

func TestDispatchBudgetReservedBeforeOffer(t *testing.T) {
	rec := &recordingAttemptOfferStore{}
	h := newTestControlHarness(t, func(cfg *Config, deps *Dependencies) {
		cfg.DefaultDispatchMode = domain.DispatchLive
		deps.Attempts = rec
	})
	ctx := context.Background()
	pool, _, prf, src, _ := seedBasicInfra(t, h)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	bud, _, err := h.svc.CreateBudget(ctx, MutateOptions{IdempotencyKey: "bud-small"}, domain.Budget{
		Unit: domain.UnitCredits, Window: domain.WindowTotal, Limit: 2,
	})
	if err != nil {
		t.Fatal(err)
	}

	_, _, err = h.svc.CreateJob(ctx, MutateOptions{TenantID: "t1", IdempotencyKey: "job-over-budget"}, domain.Job{
		TenantID: "t1", PoolID: pool.ID, SourceID: src.ID, ProfileID: prf.ID,
		Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral,
		EstimatedUnits: 5, IdempotencyKey: "j-over", BudgetID: &bud.ID,
	})
	if err == nil {
		t.Fatalf("expected budget exceeded error, got nil")
	}
	if ce, ok := AsControlError(err); !ok || ce.Code != ErrCodeBudgetExceeded {
		t.Fatalf("expected ErrCodeBudgetExceeded, got %v", err)
	}
	if rec.calls != 0 {
		t.Fatalf("OfferAttempt was called %d times despite budget failure, want 0", rec.calls)
	}
	atts, _, err := h.store.Scan(ctx, domain.KindAttempt, "", 10)
	if err != nil || len(atts) != 0 {
		t.Fatalf("expected 0 Attempt entities after budget failure, got %d err=%v", len(atts), err)
	}
}

func TestDispatchRollsBackBudgetOnOfferFailure(t *testing.T) {
	rec := &recordingAttemptOfferStore{
		failUntil: 1,
		failErr:   redisstore.ErrSystemNotOnline,
	}
	h := newTestControlHarness(t, func(cfg *Config, deps *Dependencies) {
		cfg.DefaultDispatchMode = domain.DispatchLive
		deps.Attempts = rec
	})
	ctx := context.Background()
	pool, _, prf, src, _ := seedBasicInfra(t, h)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	bud, _, err := h.svc.CreateBudget(ctx, MutateOptions{IdempotencyKey: "bud-rollback"}, domain.Budget{
		Unit: domain.UnitCredits, Window: domain.WindowTotal, Limit: 10,
	})
	if err != nil {
		t.Fatal(err)
	}

	_, _, err = h.svc.CreateJob(ctx, MutateOptions{TenantID: "t1", IdempotencyKey: "job-offer-fail"}, domain.Job{
		TenantID: "t1", PoolID: pool.ID, SourceID: src.ID, ProfileID: prf.ID,
		Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral,
		EstimatedUnits: 4, IdempotencyKey: "j-fail", BudgetID: &bud.ID,
	})
	if err == nil {
		t.Fatalf("expected offer failure error, got nil")
	}
	if rec.calls != 1 {
		t.Fatalf("expected 1 OfferAttempt call, got %d", rec.calls)
	}
	account := h.store.budAccounts[bud.ID]
	if account == nil || account.reserved != 0 || len(account.reservations) != 0 {
		t.Fatalf("budget reservation was not rolled back after OfferAttempt failure: %+v", account)
	}
	atts, _, err := h.store.Scan(ctx, domain.KindAttempt, "", 10)
	if err != nil || len(atts) != 0 {
		t.Fatalf("expected 0 Attempt entities after OfferAttempt failure, got %d err=%v", len(atts), err)
	}
}

func TestCreateJobRecoveryDispatchesMissingAttempt(t *testing.T) {
	rec := &recordingAttemptOfferStore{
		failUntil: 1,
		failErr:   errors.New("transient valkey error"),
	}
	h := newTestControlHarness(t, func(cfg *Config, deps *Dependencies) {
		cfg.DefaultDispatchMode = domain.DispatchLive
		deps.Attempts = rec
	})
	ctx := context.Background()
	pool, sys, prf, src, _ := seedBasicInfra(t, h)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	bud, _, err := h.svc.CreateBudget(ctx, MutateOptions{IdempotencyKey: "bud-recover"}, domain.Budget{
		Unit: domain.UnitCredits, Window: domain.WindowTotal, Limit: 10,
	})
	if err != nil {
		t.Fatal(err)
	}

	opts := MutateOptions{TenantID: "t1", IdempotencyKey: "job-recover-key"}
	req := domain.Job{
		TenantID: "t1", PoolID: pool.ID, SourceID: src.ID, ProfileID: prf.ID,
		Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral,
		EstimatedUnits: 3, IdempotencyKey: "j-rec", BudgetID: &bud.ID,
	}

	// First call persists the job, reserves+rolls back budget, and fails on OfferAttempt.
	if _, _, err := h.svc.CreateJob(ctx, opts, req); err == nil {
		t.Fatalf("expected first CreateJob call to fail on OfferAttempt")
	}
	// Advance past IdemInflightTTL so the retry enters Phase 2 recovery.
	h.clock.Advance(31 * time.Second)
	// Retry with the same Idempotency-Key must recover the job and complete live dispatch.
	job, _, err := h.svc.CreateJob(ctx, opts, req)
	if err != nil {
		t.Fatalf("retry CreateJob failed: %v", err)
	}
	if rec.calls != 2 {
		t.Fatalf("expected 2 OfferAttempt calls (fail + retry), got %d", rec.calls)
	}
	wantTraceID, wantAttID := deterministicDispatchIDs(opts, job.ID)
	atts, _, err := h.store.Scan(ctx, domain.KindAttempt, "", 10)
	if err != nil || len(atts) != 1 {
		t.Fatalf("expected 1 Attempt after recovery, got %d err=%v", len(atts), err)
	}
	var att domain.Attempt
	if err := json.Unmarshal(atts[0], &att); err != nil {
		t.Fatal(err)
	}
	if att.ID != wantAttID || att.JobID != job.ID || att.SystemID != sys.ID {
		t.Fatalf("unexpected recovered attempt: %+v wantID=%s", att, wantAttID)
	}
	traces, _, err := h.store.Scan(ctx, domain.KindDecisionTrace, "", 10)
	if err != nil || len(traces) != 1 {
		t.Fatalf("expected 1 DecisionTrace after recovery, got %d err=%v", len(traces), err)
	}
	var trace domain.DecisionTrace
	if err := json.Unmarshal(traces[0], &trace); err != nil {
		t.Fatal(err)
	}
	if trace.ID != wantTraceID {
		t.Fatalf("unexpected trace ID %s, want %s", trace.ID, wantTraceID)
	}
	if account := h.store.budAccounts[bud.ID]; account == nil || account.reserved != 3 {
		t.Fatalf("expected 3 reserved budget units after recovery, got %+v", account)
	}

	// Third call replays the completed idempotent response without offering again.
	replayed, _, err := h.svc.CreateJob(ctx, opts, req)
	if err != nil || replayed.ID != job.ID {
		t.Fatalf("idempotent replay failed: job=%+v err=%v", replayed, err)
	}
	if rec.calls != 2 {
		t.Fatalf("idempotent replay must not re-offer attempt, got %d calls", rec.calls)
	}
}

type failEventOnceOutbox struct {
	domain.EventOutbox
	event  string
	failed bool
}

func (f *failEventOnceOutbox) Append(ctx context.Context, event domain.Event) error {
	if event.Type == f.event && !f.failed {
		f.failed = true
		return errors.New("transient outbox failure")
	}
	return f.EventOutbox.Append(ctx, event)
}

func dispatchJobForTest(t *testing.T, h *testControlHarness, poolID, profileID, sourceID string, budgetID *string) domain.Job {
	t.Helper()
	id, err := h.ids.NewEntityID(domain.KindJob)
	if err != nil {
		t.Fatal(err)
	}
	now := h.clock.Now().UTC()
	return domain.Job{
		Envelope:       domain.Envelope{ID: id, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		TenantID:       "t1",
		PoolID:         poolID,
		SourceID:       sourceID,
		ProfileID:      profileID,
		Priority:       1,
		TrustTier:      "trusted",
		HandoffMode:    domain.HandoffJITEphemeral,
		EstimatedUnits: 3,
		IdempotencyKey: "direct-dispatch",
		BudgetID:       budgetID,
		State:          domain.JobQueued,
	}
}

func TestCreateJobRecoveryReemitsMissingAttemptOfferedEvent(t *testing.T) {
	var outbox *failEventOnceOutbox
	h := newTestControlHarness(t, func(cfg *Config, deps *Dependencies) {
		cfg.DefaultDispatchMode = domain.DispatchLive
		outbox = &failEventOnceOutbox{EventOutbox: deps.Outbox, event: "attempt.offered"}
		deps.Outbox = outbox
	})
	ctx := context.Background()
	pool, sys, prf, src, _ := seedBasicInfra(t, h)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	opts := MutateOptions{TenantID: "t1", IdempotencyKey: "job-event-recovery"}
	req := domain.Job{
		TenantID: "t1", PoolID: pool.ID, SourceID: src.ID, ProfileID: prf.ID,
		Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral,
		EstimatedUnits: 1, IdempotencyKey: "j-event-recovery",
	}
	if _, _, err := h.svc.CreateJob(ctx, opts, req); err == nil {
		t.Fatal("expected first CreateJob to fail while emitting attempt.offered")
	}
	h.clock.Advance(31 * time.Second)
	job, _, err := h.svc.CreateJob(ctx, opts, req)
	if err != nil {
		t.Fatalf("recovery CreateJob failed: %v", err)
	}
	var offered int
	for _, ev := range h.store.outbox {
		if ev.Type == "attempt.offered" {
			offered++
			if ev.Data["job_id"] != job.ID || ev.Data["system_id"] != sys.ID {
				t.Fatalf("unexpected recovered attempt.offered event: %+v", ev)
			}
		}
	}
	if offered != 1 {
		t.Fatalf("attempt.offered events=%d, want exactly 1", offered)
	}
}

func TestPersistDispatchReusesPersistedTraceDecision(t *testing.T) {
	rec := &recordingAttemptOfferStore{}
	h := newTestControlHarness(t, func(cfg *Config, deps *Dependencies) {
		cfg.DefaultDispatchMode = domain.DispatchLive
		deps.Attempts = rec
	})
	ctx := context.Background()
	pool, _, prf, src, _ := seedBasicInfra(t, h)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	opts := MutateOptions{TenantID: "t1", IdempotencyKey: "trace-reuse"}
	job := dispatchJobForTest(t, h, pool.ID, prf.ID, src.ID, nil)
	plan, err := h.svc.prepareDispatch(ctx, opts, job)
	if err != nil {
		t.Fatal(err)
	}
	alternateID, err := h.ids.NewEntityID(domain.KindSystem)
	if err != nil {
		t.Fatal(err)
	}
	altered := plan.trace
	altered.ToSystemID = &alternateID
	raw, err := json.Marshal(altered)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.store.Create(ctx, domain.KindDecisionTrace, raw); err != nil {
		t.Fatal(err)
	}
	if err := h.svc.persistDispatch(ctx, opts, job, plan); err != nil {
		t.Fatal(err)
	}
	if rec.lastSysID != alternateID {
		t.Fatalf("offer system=%s, want persisted trace system %s", rec.lastSysID, alternateID)
	}
}

func TestPersistDispatchDoesNotReleasePreexistingReservation(t *testing.T) {
	rec := &recordingAttemptOfferStore{failUntil: 100, failErr: redisstore.ErrSystemNotOnline}
	h := newTestControlHarness(t, func(cfg *Config, deps *Dependencies) {
		cfg.DefaultDispatchMode = domain.DispatchLive
		deps.Attempts = rec
	})
	ctx := context.Background()
	pool, _, prf, src, _ := seedBasicInfra(t, h)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	bud, _, err := h.svc.CreateBudget(ctx, MutateOptions{IdempotencyKey: "bud-preexisting"}, domain.Budget{
		Unit: domain.UnitCredits, Window: domain.WindowTotal, Limit: 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	opts := MutateOptions{TenantID: "t1", IdempotencyKey: "budget-duplicate"}
	job := dispatchJobForTest(t, h, pool.ID, prf.ID, src.ID, &bud.ID)
	plan, err := h.svc.prepareDispatch(ctx, opts, job)
	if err != nil {
		t.Fatal(err)
	}
	created, err := h.svc.reserveDispatchBudget(ctx, job, plan)
	if err != nil || !created {
		t.Fatalf("initial reserve created=%v err=%v", created, err)
	}
	err = h.svc.persistDispatch(ctx, opts, job, plan)
	if err == nil {
		t.Fatal("expected offer failure")
	}
	if ce, ok := AsControlError(err); !ok || ce.StatusHint != 409 || ce.Code != ErrCodeStateConflict {
		t.Fatalf("offer failure translation=%v, want 409 state conflict", err)
	}
	account := h.store.budAccounts[bud.ID]
	if account == nil || account.reserved != 3 || len(account.reservations) != 1 {
		t.Fatalf("pre-existing reservation was released or duplicated: %+v", account)
	}
}
