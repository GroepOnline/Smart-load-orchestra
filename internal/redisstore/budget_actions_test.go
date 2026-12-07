package redisstore

import (
	"errors"
	"testing"
	"time"
)

func TestBudgetActionQueueAckDefer(t *testing.T) {
	env := newEnv(t, nil)
	ctx := t.Context()
	key, err := PoolBudgetActionsKey("p1")
	if err != nil {
		t.Fatal(err)
	}
	now := env.clock.Now().UnixMilli()
	env.fake.mu.Lock()
	env.fake.zset(key)["a1"] = now - 2
	env.fake.zset(key)["a2"] = now - 1
	env.fake.mu.Unlock()

	pending, err := env.store.PendingBudgetActions(ctx, "p1", 1)
	if err != nil || len(pending) != 1 || pending[0] != "a1" {
		t.Fatalf("pending=%v err=%v, want [a1]", pending, err)
	}

	retryAt := now + time.Minute.Milliseconds()
	if err := env.store.DeferBudgetAction(ctx, "p1", "a1", retryAt, Pin{}); err != nil {
		t.Fatal(err)
	}
	pending, err = env.store.PendingBudgetActions(ctx, "p1", 10)
	if err != nil || len(pending) != 1 || pending[0] != "a2" {
		t.Fatalf("pending after defer=%v err=%v, want [a2]", pending, err)
	}

	env.clock.Advance(2 * time.Minute)
	pending, err = env.store.PendingBudgetActions(ctx, "p1", 10)
	if err != nil || len(pending) != 2 {
		t.Fatalf("pending after retry=%v err=%v, want two actions", pending, err)
	}

	if err := env.store.AckBudgetAction(ctx, "p1", "a1", Pin{}); err != nil {
		t.Fatal(err)
	}
	pending, err = env.store.PendingBudgetActions(ctx, "p1", 10)
	if err != nil || len(pending) != 1 || pending[0] != "a2" {
		t.Fatalf("pending after ack=%v err=%v, want [a2]", pending, err)
	}

	// Ack and defer are idempotent no-ops for an action that is no longer queued.
	if err := env.store.AckBudgetAction(ctx, "p1", "a1", Pin{}); err != nil {
		t.Fatal(err)
	}
	if err := env.store.DeferBudgetAction(ctx, "p1", "ghost", retryAt, Pin{}); err != nil {
		t.Fatal(err)
	}
	pending, err = env.store.PendingBudgetActions(ctx, "p1", 10)
	if err != nil || len(pending) != 1 || pending[0] == "ghost" {
		t.Fatalf("ghost defer requeued action: pending=%v err=%v", pending, err)
	}

	if _, err := env.store.PendingBudgetActions(ctx, "p1", 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("zero batch err=%v, want ErrBadInput", err)
	}
	if _, err := env.store.PendingBudgetActions(ctx, "bad{", 1); !errors.Is(err, ErrKey) {
		t.Fatalf("bad pool err=%v, want ErrKey", err)
	}
	if err := env.store.AckBudgetAction(ctx, "p1", "bad{", Pin{}); !errors.Is(err, ErrKey) {
		t.Fatalf("bad ack attempt err=%v, want ErrKey", err)
	}
	if err := env.store.DeferBudgetAction(ctx, "p1", "", retryAt, Pin{}); !errors.Is(err, ErrKey) {
		t.Fatalf("empty defer attempt err=%v, want ErrKey", err)
	}
}

func TestExpiredOwnedReservationCanBePromotedBeforeReaper(t *testing.T) {
	env := newEnv(t, nil)
	ctx := t.Context()
	env.seedBudget(t, "b1", 10)
	if _, _, err := env.store.BudgetReserve(ctx, "b1", "a1", 1, time.Second, Pin{}); err != nil {
		t.Fatal(err)
	}
	env.clock.Advance(2 * time.Second)
	deadline := env.clock.Now().Add(time.Minute).UnixMilli()
	got, err := env.store.ExtendBudgetReservation(ctx, "b1", "a1", deadline, Pin{})
	if err != nil || got != deadline {
		t.Fatalf("expired owned reservation extension=%d err=%v, want %d", got, err, deadline)
	}
	if _, pending := env.fake.zsets["{bud:b1}:resv_exp"]["a1"]; pending {
		t.Fatal("promoted reservation remained pending")
	}
}
