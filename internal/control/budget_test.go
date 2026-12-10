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

func seedAttemptBudgetFixture(t *testing.T, h *testControlHarness) (domain.Budget, domain.Job, domain.Attempt) {
	t.Helper()
	ctx := context.Background()
	pool, sys, prf, src, _ := seedBasicInfra(t, h)
	bud, _, err := h.svc.CreateBudget(ctx, MutateOptions{IdempotencyKey: "seed-budget"}, domain.Budget{
		Unit: domain.UnitCredits, Window: domain.WindowTotal, Limit: 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	jobID, err := h.ids.NewEntityID(domain.KindJob)
	if err != nil {
		t.Fatal(err)
	}
	now := h.clock.Now().UTC()
	job := domain.Job{
		Envelope: domain.Envelope{ID: jobID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		TenantID: "tenant-budget", PoolID: pool.ID, SourceID: src.ID, ProfileID: prf.ID,
		Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral,
		EstimatedUnits: 4, IdempotencyKey: "job-budget", BudgetID: &bud.ID, State: domain.JobQueued,
	}
	jobRaw, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	// Budget recovery tests own the attempt fixture directly; admitting through
	// CreateJob would already dispatch and reserve the budget before the unit
	// under test starts.
	if err := h.store.Create(ctx, domain.KindJob, jobRaw); err != nil {
		t.Fatal(err)
	}
	attID, err := h.ids.NewEntityID(domain.KindAttempt)
	if err != nil {
		t.Fatal(err)
	}
	attempt := domain.Attempt{
		Envelope: domain.Envelope{ID: attID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		JobID:    job.ID, SystemID: sys.ID, FenceToken: 1, LeaseExpiresAtMs: now.Add(time.Minute).UnixMilli(),
		HandoffMode: job.HandoffMode, IsolationClass: "moby-rootless", EstimatedUnits: 4, State: domain.AttemptClaimed,
	}
	raw, err := json.Marshal(attempt)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.store.Create(ctx, domain.KindAttempt, raw); err != nil {
		t.Fatal(err)
	}
	return bud, job, attempt
}

func TestAttemptBudgetReserveSettleIsIdempotent(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	bud, _, attempt := seedAttemptBudgetFixture(t, h)

	if err := h.svc.ReserveAttemptBudget(ctx, attempt.ID, time.Minute); err != nil {
		t.Fatal(err)
	}
	account := h.store.budAccounts[bud.ID]
	if account.reserved != 4 || account.spent != 0 {
		t.Fatalf("after reserve account=%+v", account)
	}
	if err := h.svc.ReserveAttemptBudget(ctx, attempt.ID, time.Minute); !errors.Is(err, redisstore.ErrDupReservation) {
		t.Fatalf("duplicate reserve err=%v, want ErrDupReservation", err)
	}

	settled, err := h.svc.SettleAttemptBudget(ctx, attempt.ID, 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(settled) != 1 || !settled[0].Applied || settled[0].Spent != 3 {
		t.Fatalf("settled=%+v", settled)
	}
	if account.reserved != 0 || account.spent != 3 {
		t.Fatalf("after settle account=%+v", account)
	}
	replay, err := h.svc.SettleAttemptBudget(ctx, attempt.ID, 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(replay) != 1 || replay[0].Applied || replay[0].Spent != 3 || account.spent != 3 {
		t.Fatalf("replay settled=%+v account=%+v", replay, account)
	}
}

func TestAttemptBudgetSettleCannotExceedLimit(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	bud, _, attempt := seedAttemptBudgetFixture(t, h)

	if err := h.svc.ReserveAttemptBudget(ctx, attempt.ID, time.Minute); err != nil {
		t.Fatal(err)
	}
	if _, err := h.svc.SettleAttemptBudget(ctx, attempt.ID, 11); !errors.Is(err, redisstore.ErrBudgetExceeded) {
		t.Fatalf("over-limit settle err=%v, want ErrBudgetExceeded", err)
	}
	account := h.store.budAccounts[bud.ID]
	if account.reserved != 4 || account.spent != 0 {
		t.Fatalf("rejected settle mutated account=%+v", account)
	}
	settled, err := h.svc.SettleAttemptBudget(ctx, attempt.ID, 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(settled) != 1 || !settled[0].Applied || settled[0].Spent != 3 {
		t.Fatalf("settled=%+v", settled)
	}
}

func TestAttemptBudgetSettleAccountsForRemainingReservations(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	bud, _, attempt := seedAttemptBudgetFixture(t, h)

	if err := h.svc.ReserveAttemptBudget(ctx, attempt.ID, time.Minute); err != nil {
		t.Fatal(err)
	}
	if _, _, err := h.store.ReserveBudget(ctx, bud.ID, "att_other", 6, h.clock.Now().Add(time.Minute).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	if _, err := h.svc.SettleAttemptBudget(ctx, attempt.ID, 10); !errors.Is(err, redisstore.ErrBudgetExceeded) {
		t.Fatalf("settle ignoring remaining reservation err=%v, want ErrBudgetExceeded", err)
	}
	settled, err := h.svc.SettleAttemptBudget(ctx, attempt.ID, 4)
	if err != nil {
		t.Fatal(err)
	}
	if len(settled) != 1 || !settled[0].Applied || settled[0].Spent != 4 {
		t.Fatalf("settled=%+v", settled)
	}
}

func TestAttemptBudgetReleaseIsIdempotentAndSettleFailsClosed(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	bud, _, attempt := seedAttemptBudgetFixture(t, h)

	if err := h.svc.ReserveAttemptBudget(ctx, attempt.ID, time.Minute); err != nil {
		t.Fatal(err)
	}
	if err := h.svc.ReleaseAttemptBudget(ctx, attempt.ID); err != nil {
		t.Fatal(err)
	}
	if err := h.svc.ReleaseAttemptBudget(ctx, attempt.ID); err != nil {
		t.Fatalf("second release must be idempotent: %v", err)
	}
	account := h.store.budAccounts[bud.ID]
	if account.reserved != 0 || account.spent != 0 {
		t.Fatalf("after release account=%+v", account)
	}
	if _, err := h.svc.SettleAttemptBudget(ctx, attempt.ID, 1); !errors.Is(err, redisstore.ErrNoReservation) {
		t.Fatalf("settle after release err=%v, want ErrNoReservation", err)
	}
}
