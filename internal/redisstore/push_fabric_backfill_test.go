package redisstore

import (
	"errors"
	"testing"
)

func TestBackfillControlPlaneSecondaryIndexesAndSetPushPublisher(t *testing.T) {
	env := newControlTestEnv(t, 4)
	ctx := t.Context()

	memPush := NewMemoryPushFabric(8)
	env.entities.SetPushPublisher(memPush)
	if env.entities.push.Get() != memPush {
		t.Fatal("SetPushPublisher did not install custom push publisher")
	}

	if err := env.entities.BackfillControlPlaneSecondaryIndexes(ctx, 10); err != nil {
		t.Fatalf("BackfillControlPlaneSecondaryIndexes(10): %v", err)
	}
	if err := env.entities.BackfillControlPlaneSecondaryIndexes(ctx, 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("BackfillControlPlaneSecondaryIndexes(0) err = %v, want ErrBadInput", err)
	}
}

func TestMemoryPushFabricTotalSubscriptionsAndOverflow(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	fabric := NewMemoryPushFabric(1)
	if _, err := fabric.Subscribe(ctx); !errors.Is(err, ErrBadInput) {
		t.Fatalf("Subscribe() err = %v, want ErrBadInput", err)
	}
	if err := fabric.Publish(ctx, "", "x"); !errors.Is(err, ErrBadInput) {
		t.Fatalf("Publish(empty) err = %v, want ErrBadInput", err)
	}

	sub, err := fabric.Subscribe(ctx, "{pool:p1}:ch:notify")
	if err != nil {
		t.Fatal(err)
	}
	if got := fabric.TotalSubscriptions(); got != 1 {
		t.Fatalf("TotalSubscriptions = %d, want 1", got)
	}

	// Publish two messages into buffer size 1 so deliver exercises drop-oldest overflow.
	if err := fabric.Publish(ctx, "{pool:p1}:ch:notify", "first"); err != nil {
		t.Fatal(err)
	}
	if err := fabric.Publish(ctx, "{pool:p1}:ch:notify", "second"); err != nil {
		t.Fatal(err)
	}
	msg := <-sub.Channel()
	if msg.Payload != "second" {
		t.Fatalf("overflow payload = %q, want second", msg.Payload)
	}
	if err := sub.Close(); err != nil {
		t.Fatal(err)
	}
}
