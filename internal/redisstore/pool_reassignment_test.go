package redisstore

import (
	"context"
	"errors"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestPoolSystemReservedSlots(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()

	got, err := env.entities.PoolSystemReservedSlots(ctx, "pool-a", "sys-1")
	if err != nil || got != 0 {
		t.Fatalf("missing key reserved=%d err=%v, want 0 nil", got, err)
	}

	ctrKey, err := PoolCtrKey("pool-a")
	if err != nil {
		t.Fatal(err)
	}
	c, err := env.pin.Cmdable(ctx, ctrKey)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.HSet(ctx, ctrKey, "reserved:sys-1", "2").Err(); err != nil {
		t.Fatal(err)
	}
	got, err = env.entities.PoolSystemReservedSlots(ctx, "pool-a", "sys-1")
	if err != nil || got != 2 {
		t.Fatalf("reserved=%d err=%v, want 2 nil", got, err)
	}

	if err := c.HSet(ctx, ctrKey, "reserved:sys-1", "0").Err(); err != nil {
		t.Fatal(err)
	}
	got, err = env.entities.PoolSystemReservedSlots(ctx, "pool-a", "sys-1")
	if err != nil || got != 0 {
		t.Fatalf("zero reserved=%d err=%v, want 0 nil", got, err)
	}

	if _, err := env.entities.PoolSystemReservedSlots(ctx, "", "sys-1"); !errors.Is(err, ErrKey) {
		t.Fatalf("empty pool err=%v, want ErrKey", err)
	}
	if _, err := env.entities.PoolSystemReservedSlots(ctx, "pool-a", ""); !errors.Is(err, ErrKey) {
		t.Fatalf("empty system err=%v, want ErrKey", err)
	}

	if err := c.HSet(ctx, ctrKey, "reserved:sys-1", "not-a-number").Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := env.entities.PoolSystemReservedSlots(ctx, "pool-a", "sys-1"); err == nil {
		t.Fatal("expected parse error for non-integer reserved count")
	}
}

func TestPoolSystemDecommissionRejectsOldPoolOfferAttempt(t *testing.T) {
	env := newControlTestEnv(t, 16)
	store, err := NewStore(env.pin, env.clock)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	// Sync system online in pool-a at rev 1.
	if err := env.entities.SyncPoolSystem(ctx, testProjectionSystem("pool-a", "s1", domain.SystemOnline), 1); err != nil {
		t.Fatal(err)
	}
	// Decommission pool-a at rev 2 and sync pool-b online at rev 2.
	if err := env.entities.SyncPoolSystem(ctx, testProjectionSystem("pool-a", "s1", domain.SystemDecommissioned), 2); err != nil {
		t.Fatal(err)
	}
	if err := env.entities.SyncPoolSystem(ctx, testProjectionSystem("pool-b", "s1", domain.SystemOnline), 2); err != nil {
		t.Fatal(err)
	}

	// Offer in old pool must fail with ERR_SYSTEM_NOT_ONLINE.
	if _, err := store.OfferAttempt(ctx, dispatchOfferInput("pool-a", "s1", "a-old", "j-old"), Pin{}); !errors.Is(err, ErrSystemNotOnline) {
		t.Fatalf("old pool offer err=%v, want ErrSystemNotOnline", err)
	}
	// Offer in new pool succeeds.
	offer, err := store.OfferAttempt(ctx, dispatchOfferInput("pool-b", "s1", "a-new", "j-new"), Pin{})
	if err != nil {
		t.Fatalf("new pool offer err=%v", err)
	}
	if offer.SystemID != "s1" || offer.FenceToken < 1 {
		t.Fatalf("unexpected new pool offer: %+v", offer)
	}
	// Reserved slots reflect only the new pool.
	oldReserved, err := env.entities.PoolSystemReservedSlots(ctx, "pool-a", "s1")
	if err != nil || oldReserved != 0 {
		t.Fatalf("old pool reserved=%d err=%v, want 0", oldReserved, err)
	}
	newReserved, err := env.entities.PoolSystemReservedSlots(ctx, "pool-b", "s1")
	if err != nil || newReserved != 1 {
		t.Fatalf("new pool reserved=%d err=%v, want 1", newReserved, err)
	}
}
