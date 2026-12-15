package redisstore_test

import (
	"errors"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func budgetExpiry(env *controlTestEnv) int64 {
	return env.clock.Now().Add(time.Minute).UnixMilli()
}

func TestEntityStoreBudgetLifecycleAdapter(t *testing.T) {
	env := newControlTestEnv(t, 4)
	ctx := t.Context()
	if err := env.entities.SyncBudgetLimit(ctx, "b1", 10, 1); err != nil {
		t.Fatal(err)
	}
	reserved, remaining, err := env.entities.ReserveBudget(ctx, "b1", "att_1", 4, budgetExpiry(env))
	if err != nil {
		t.Fatal(err)
	}
	if reserved != 4 || remaining != 6 {
		t.Fatalf("reserved=%d remaining=%d", reserved, remaining)
	}
	if _, _, err := env.entities.ReserveBudget(ctx, "b1", "att_1", 1, budgetExpiry(env)); !errors.Is(err, redisstore.ErrDupReservation) {
		t.Fatalf("duplicate reserve err=%v", err)
	}
	applied, spent, err := env.entities.SettleBudget(ctx, "b1", "att_1", 3)
	if err != nil {
		t.Fatal(err)
	}
	if !applied || spent != 3 {
		t.Fatalf("applied=%v spent=%d", applied, spent)
	}
	applied, spent, err = env.entities.SettleBudget(ctx, "b1", "att_1", 3)
	if err != nil {
		t.Fatal(err)
	}
	if applied || spent != 3 {
		t.Fatalf("replay applied=%v spent=%d", applied, spent)
	}
}

func TestEntityStoreBudgetReleaseAdapter(t *testing.T) {
	env := newControlTestEnv(t, 4)
	ctx := t.Context()
	if err := env.entities.SyncBudgetLimit(ctx, "b1", 10, 1); err != nil {
		t.Fatal(err)
	}
	if _, _, err := env.entities.ReserveBudget(ctx, "b1", "att_1", 4, budgetExpiry(env)); err != nil {
		t.Fatal(err)
	}
	released, err := env.entities.ReleaseBudget(ctx, "b1", "att_1")
	if err != nil || !released {
		t.Fatalf("released=%v err=%v", released, err)
	}
	released, err = env.entities.ReleaseBudget(ctx, "b1", "att_1")
	if err != nil || released {
		t.Fatalf("second released=%v err=%v", released, err)
	}
	if _, _, err := env.entities.SettleBudget(ctx, "b1", "att_1", 1); !errors.Is(err, redisstore.ErrNoReservation) {
		t.Fatalf("settle after release err=%v", err)
	}
}

func TestEntityStoreBudgetSettleCannotExceedLimit(t *testing.T) {
	env := newControlTestEnv(t, 4)
	ctx := t.Context()
	if err := env.entities.SyncBudgetLimit(ctx, "b1", 10, 1); err != nil {
		t.Fatal(err)
	}
	if _, _, err := env.entities.ReserveBudget(ctx, "b1", "att_1", 4, budgetExpiry(env)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := env.entities.SettleBudget(ctx, "b1", "att_1", 11); !errors.Is(err, redisstore.ErrBudgetExceeded) {
		t.Fatalf("over-limit settle err=%v, want ErrBudgetExceeded", err)
	}
	// A rejected settle must leave the reservation and the ledger intact.
	applied, spent, err := env.entities.SettleBudget(ctx, "b1", "att_1", 4)
	if err != nil {
		t.Fatal(err)
	}
	if !applied || spent != 4 {
		t.Fatalf("applied=%v spent=%d, want true/4", applied, spent)
	}
}

func TestEntityStoreBudgetSettleAccountsForRemainingReservations(t *testing.T) {
	env := newControlTestEnv(t, 4)
	ctx := t.Context()
	if err := env.entities.SyncBudgetLimit(ctx, "b1", 10, 1); err != nil {
		t.Fatal(err)
	}
	if _, _, err := env.entities.ReserveBudget(ctx, "b1", "att_1", 5, budgetExpiry(env)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := env.entities.ReserveBudget(ctx, "b1", "att_2", 5, budgetExpiry(env)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := env.entities.SettleBudget(ctx, "b1", "att_1", 10); !errors.Is(err, redisstore.ErrBudgetExceeded) {
		t.Fatalf("settle ignoring remaining reservation err=%v, want ErrBudgetExceeded", err)
	}
	applied, spent, err := env.entities.SettleBudget(ctx, "b1", "att_1", 5)
	if err != nil {
		t.Fatal(err)
	}
	if !applied || spent != 5 {
		t.Fatalf("applied=%v spent=%d, want true/5", applied, spent)
	}
}

func TestEntityStoreBudgetAdapterValidation(t *testing.T) {
	env := newControlTestEnv(t, 4)
	ctx := t.Context()
	if _, _, err := env.entities.ReserveBudget(ctx, "b1", "att_1", 0, budgetExpiry(env)); !errors.Is(err, redisstore.ErrBadEstimate) {
		t.Fatalf("zero estimate err=%v", err)
	}
	if _, _, err := env.entities.ReserveBudget(ctx, "b1", "", 1, budgetExpiry(env)); !errors.Is(err, redisstore.ErrBadInput) {
		t.Fatalf("empty reservation err=%v", err)
	}
	if _, _, err := env.entities.ReserveBudget(ctx, "b1", "att_1", 1, 0); !errors.Is(err, redisstore.ErrBadInput) {
		t.Fatalf("zero expiry err=%v", err)
	}
	if _, _, err := env.entities.ReserveBudget(ctx, "bad{", "att_1", 1, budgetExpiry(env)); !errors.Is(err, redisstore.ErrKey) {
		t.Fatalf("bad reserve key err=%v", err)
	}
	if _, err := env.entities.ReleaseBudget(ctx, "b1", ""); !errors.Is(err, redisstore.ErrBadInput) {
		t.Fatalf("empty release err=%v", err)
	}
	if _, err := env.entities.ReleaseBudget(ctx, "bad{", "att_1"); !errors.Is(err, redisstore.ErrKey) {
		t.Fatalf("bad release key err=%v", err)
	}
	if _, _, err := env.entities.SettleBudget(ctx, "b1", "att_1", -1); !errors.Is(err, redisstore.ErrBadActual) {
		t.Fatalf("negative actual err=%v", err)
	}
	if _, _, err := env.entities.SettleBudget(ctx, "b1", "", 1); !errors.Is(err, redisstore.ErrBadInput) {
		t.Fatalf("empty settle err=%v", err)
	}
	if _, _, err := env.entities.SettleBudget(ctx, "bad{", "att_1", 1); !errors.Is(err, redisstore.ErrKey) {
		t.Fatalf("bad settle key err=%v", err)
	}
}
