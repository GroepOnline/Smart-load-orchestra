package redisstore_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore/redistest"
)

func TestBudgetActionQueueAckDefer(t *testing.T) {
	env := newEnv(t, nil)
	ctx := t.Context()
	key, err := redisstore.PoolBudgetActionsKey("p1")
	if err != nil {
		t.Fatal(err)
	}
	now := env.clock.Now().UnixMilli()
	env.fake.WithLock(func(st *redistest.State) {
		st.ZSet(key)["a1"] = now - 2
		st.ZSet(key)["a2"] = now - 1
	})

	pending, err := env.store.PendingBudgetActions(ctx, "p1", 1)
	if err != nil || len(pending) != 1 || pending[0] != "a1" {
		t.Fatalf("pending=%v err=%v, want [a1]", pending, err)
	}

	retryAt := now + time.Minute.Milliseconds()
	if err := env.store.DeferBudgetAction(ctx, "p1", "a1", retryAt, redisstore.Pin{}); err != nil {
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

	if err := env.store.AckBudgetAction(ctx, "p1", "a1", redisstore.Pin{}); err != nil {
		t.Fatal(err)
	}
	pending, err = env.store.PendingBudgetActions(ctx, "p1", 10)
	if err != nil || len(pending) != 1 || pending[0] != "a2" {
		t.Fatalf("pending after ack=%v err=%v, want [a2]", pending, err)
	}

	// Ack and defer are idempotent no-ops for an action that is no longer queued.
	if err := env.store.AckBudgetAction(ctx, "p1", "a1", redisstore.Pin{}); err != nil {
		t.Fatal(err)
	}
	if err := env.store.DeferBudgetAction(ctx, "p1", "ghost", retryAt, redisstore.Pin{}); err != nil {
		t.Fatal(err)
	}
	pending, err = env.store.PendingBudgetActions(ctx, "p1", 10)
	if err != nil || len(pending) != 1 || pending[0] == "ghost" {
		t.Fatalf("ghost defer requeued action: pending=%v err=%v", pending, err)
	}

	if _, err := env.store.PendingBudgetActions(ctx, "p1", 0); !errors.Is(err, redisstore.ErrBadInput) {
		t.Fatalf("zero batch err=%v, want ErrBadInput", err)
	}
	if _, err := env.store.PendingBudgetActions(ctx, "bad{", 1); !errors.Is(err, redisstore.ErrKey) {
		t.Fatalf("bad pool err=%v, want ErrKey", err)
	}
	if err := env.store.AckBudgetAction(ctx, "p1", "bad{", redisstore.Pin{}); !errors.Is(err, redisstore.ErrKey) {
		t.Fatalf("bad ack attempt err=%v, want ErrKey", err)
	}
	if err := env.store.DeferBudgetAction(ctx, "p1", "", retryAt, redisstore.Pin{}); !errors.Is(err, redisstore.ErrKey) {
		t.Fatalf("empty defer attempt err=%v, want ErrKey", err)
	}
}

func TestCancellationActionQueueAckDeferAndInputBoundaries(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	key, err := redisstore.PoolCancelActionsKey("p1")
	if err != nil {
		t.Fatal(err)
	}
	now := env.clock.Now().UnixMilli()
	env.fake.WithLock(func(st *redistest.State) {
		st.ZSet(key)["a1"] = now - 2
		st.ZSet(key)["a2"] = now - 1
	})

	pending, err := env.store.PendingCancellationActions(ctx, "p1", 1)
	if err != nil || len(pending) != 1 || pending[0] != "a1" {
		t.Fatalf("pending cancellations=%v err=%v, want [a1]", pending, err)
	}
	retryAt := now + time.Minute.Milliseconds()
	if err := env.store.DeferCancellationAction(ctx, "p1", "a1", retryAt, redisstore.Pin{}); err != nil {
		t.Fatal(err)
	}
	pending, err = env.store.PendingCancellationActions(ctx, "p1", 10)
	if err != nil || len(pending) != 1 || pending[0] != "a2" {
		t.Fatalf("pending cancellations after defer=%v err=%v, want [a2]", pending, err)
	}
	if err := env.store.AckCancellationAction(ctx, "p1", "a2", redisstore.Pin{}); err != nil {
		t.Fatal(err)
	}
	pending, err = env.store.PendingCancellationActions(ctx, "p1", 10)
	if err != nil || len(pending) != 0 {
		t.Fatalf("pending cancellations after ack=%v err=%v, want empty", pending, err)
	}
	if err := env.store.AckCancellationAction(ctx, "p1", "a2", redisstore.Pin{}); err != nil {
		t.Fatal(err)
	}
	if err := env.store.DeferCancellationAction(ctx, "p1", "ghost", retryAt, redisstore.Pin{}); err != nil {
		t.Fatal(err)
	}
	if _, ok := env.fake.ZSetScore(key, "ghost"); ok {
		t.Fatal("ghost cancellation defer requeued absent work")
	}
	if _, err := env.store.PendingCancellationActions(ctx, "p1", 0); !errors.Is(err, redisstore.ErrBadInput) {
		t.Fatalf("zero cancellation batch err=%v, want ErrBadInput", err)
	}
	if _, err := env.store.PendingCancellationActions(ctx, "bad{", 1); !errors.Is(err, redisstore.ErrKey) {
		t.Fatalf("bad cancellation pool err=%v, want ErrKey", err)
	}
	if err := env.store.AckCancellationAction(ctx, "p1", "bad{", redisstore.Pin{}); !errors.Is(err, redisstore.ErrKey) {
		t.Fatalf("bad cancellation ack attempt err=%v, want ErrKey", err)
	}
	if err := env.store.DeferCancellationAction(ctx, "p1", "", retryAt, redisstore.Pin{}); !errors.Is(err, redisstore.ErrKey) {
		t.Fatalf("empty cancellation defer attempt err=%v, want ErrKey", err)
	}
}

func TestEnqueueBudgetActionIsDurableAndOnlyMovesEarlier(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	now := env.clock.Now().UnixMilli()
	if err := env.store.EnqueueBudgetAction(ctx, "p1", "a1", now+1000, redisstore.Pin{}); err != nil {
		t.Fatal(err)
	}
	if err := env.store.EnqueueBudgetAction(ctx, "p1", "a1", now+2000, redisstore.Pin{}); err != nil {
		t.Fatal(err)
	}
	key, err := redisstore.PoolBudgetActionsKey("p1")
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := env.fake.ZSetScore(key, "a1"); got != now+1000 {
		t.Fatalf("later enqueue moved due time to %d, want %d", got, now+1000)
	}
	if err := env.store.EnqueueBudgetAction(ctx, "p1", "a1", now-1, redisstore.Pin{}); err != nil {
		t.Fatal(err)
	}
	if got, _ := env.fake.ZSetScore(key, "a1"); got != now-1 {
		t.Fatalf("earlier enqueue due=%d, want %d", got, now-1)
	}
	pending, err := env.store.PendingBudgetActions(ctx, "p1", 10)
	if err != nil || len(pending) != 1 || pending[0] != "a1" {
		t.Fatalf("pending=%v err=%v, want [a1]", pending, err)
	}
	if err := env.store.EnqueueBudgetAction(ctx, "p1", "", now, redisstore.Pin{}); !errors.Is(err, redisstore.ErrKey) {
		t.Fatalf("empty attempt err=%v, want ErrKey", err)
	}
	if err := env.store.EnqueueBudgetAction(ctx, "p1", "a1", -1, redisstore.Pin{}); !errors.Is(err, redisstore.ErrBadInput) {
		t.Fatalf("negative due err=%v, want ErrBadInput", err)
	}
}

func TestExpiredOwnedReservationCanBePromotedBeforeReaper(t *testing.T) {
	env := newEnv(t, nil)
	ctx := t.Context()
	env.seedBudget(t, "b1", 10)
	if _, _, err := env.store.BudgetReserve(ctx, "b1", "a1", 1, time.Second, redisstore.Pin{}); err != nil {
		t.Fatal(err)
	}
	env.clock.Advance(2 * time.Second)
	deadline := env.clock.Now().Add(time.Minute).UnixMilli()
	got, err := env.store.ExtendBudgetReservation(ctx, "b1", "a1", deadline, redisstore.Pin{})
	if err != nil || got != deadline {
		t.Fatalf("expired owned reservation extension=%d err=%v, want %d", got, err, deadline)
	}
	if _, pending := env.fake.ZSetScore("{bud:b1}:resv_exp", "a1"); pending {
		t.Fatal("promoted reservation remained pending")
	}
	if active, _ := env.fake.ZSetScore("{bud:b1}:resv_active_exp", "a1"); active != deadline {
		t.Fatalf("active deadline = %d, want %d", active, deadline)
	}
	if reserved, _ := env.fake.HashGet("{bud:b1}", "reserved"); reserved != "1" {
		t.Fatalf("reserved units = %q, want 1", reserved)
	}
}

func TestProtectBudgetReservationExtendsWithoutActivating(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	env.seedBudget(t, "b1", 10)
	if _, _, err := env.store.BudgetReserve(ctx, "b1", "r1", 2, time.Second, redisstore.Pin{}); err != nil {
		t.Fatal(err)
	}
	protectedUntil := env.clock.Now().Add(time.Minute).UnixMilli()
	effective, err := env.store.ProtectBudgetReservation(ctx, "b1", "r1", protectedUntil, redisstore.Pin{})
	if err != nil || effective != protectedUntil {
		t.Fatalf("protect effective=%d err=%v, want %d", effective, err, protectedUntil)
	}
	if got, _ := env.fake.ZSetScore("{bud:b1}:resv_exp", "r1"); got != protectedUntil {
		t.Fatalf("pending expiry=%d, want %d", got, protectedUntil)
	}
	if _, active := env.fake.ZSetScore("{bud:b1}:resv_active_exp", "r1"); active {
		t.Fatal("protect activated lease ownership")
	}
	if _, err := env.store.ProtectBudgetReservation(ctx, "b1", "missing", protectedUntil, redisstore.Pin{}); !errors.Is(err, redisstore.ErrNoReservation) {
		t.Fatalf("missing protect err=%v", err)
	}
}

func TestHasPoolRuntimeStateTracksLeaseAndBudgetActions(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	env.seedSystem(t, "p1", "s1", "online")
	env.seedAttempt(t, "p1", "a1", "offered", "jit_ephemeral")
	active, err := env.store.HasPoolRuntimeState(ctx, "p1")
	if err != nil || !active {
		t.Fatalf("active lease state=%v err=%v", active, err)
	}
	env.clock.Advance(2 * time.Minute)
	reaped, err := env.store.ReapExpiredLeases(ctx, "p1", 10, redisstore.Pin{})
	if err != nil || len(reaped) != 1 {
		t.Fatalf("reaped=%v err=%v", reaped, err)
	}
	active, err = env.store.HasPoolRuntimeState(ctx, "p1")
	if err != nil {
		t.Fatal(err)
	}
	if !active {
		t.Fatal("unbudgeted terminal recovery action missing from runtime state")
	}
	if err := env.store.AckBudgetAction(ctx, "p1", "a1", redisstore.Pin{}); err != nil {
		t.Fatal(err)
	}
	active, err = env.store.HasPoolRuntimeState(ctx, "p1")
	if err != nil || active {
		t.Fatalf("acked action state=%v err=%v", active, err)
	}
}

func TestProtectBudgetReservationRejectsExpiredPendingOwnership(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	env.seedBudget(t, "b1", 10)
	if _, _, err := env.store.BudgetReserve(ctx, "b1", "r1", 2, time.Second, redisstore.Pin{}); err != nil {
		t.Fatal(err)
	}
	env.clock.Advance(2 * time.Second)
	if _, err := env.store.ProtectBudgetReservation(ctx, "b1", "r1", env.clock.Now().Add(time.Minute).UnixMilli(), redisstore.Pin{}); !errors.Is(err, redisstore.ErrNoReservation) {
		t.Fatalf("expired pending protect err=%v, want ErrNoReservation", err)
	}
}
