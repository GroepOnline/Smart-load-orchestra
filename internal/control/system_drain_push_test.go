package control

import (
	"context"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func TestDrainSystemPublishesImmediateDrainPushSignal(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	push := redisstore.NewMemoryPushFabric(8)
	h := newTestControlHarness(t)
	h.svc.deps.Push = push

	poolA, _, sys := seedPoolReassignmentFixture(t, h, domain.SystemOnline)

	poolCh, err := redisstore.PoolNotifyChannel(poolA.ID)
	if err != nil {
		t.Fatal(err)
	}
	sub, err := push.Subscribe(ctx, poolCh)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sub.Close() }()

	if _, err := h.svc.DrainSystem(ctx, MutateOptions{IdempotencyKey: "drain-sys-push-1"}, sys.ID); err != nil {
		t.Fatalf("DrainSystem: %v", err)
	}

	select {
	case msg := <-sub.Channel():
		sig, err := redisstore.DecodeNodePushSignal(msg.Payload)
		if err != nil {
			t.Fatalf("DecodeNodePushSignal: %v", err)
		}
		if sig.Type != "drain" || sig.PoolID != poolA.ID || sig.SystemID != sys.ID {
			t.Fatalf("signal = %+v, want drain for pool=%s sys=%s", sig, poolA.ID, sys.ID)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for immediate drain push signal")
	}
}

func TestDrainSystemPublishesDrainDeadlineAndForceInPushSignal(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	push := redisstore.NewMemoryPushFabric(8)
	h := newTestControlHarness(t)
	h.svc.deps.Push = push

	poolA, _, sys := seedPoolReassignmentFixture(t, h, domain.SystemOnline)

	poolCh, err := redisstore.PoolNotifyChannel(poolA.ID)
	if err != nil {
		t.Fatal(err)
	}
	sub, err := push.Subscribe(ctx, poolCh)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sub.Close() }()

	deadlineSec := int64(120)
	force := true
	if _, err := h.svc.DrainSystem(ctx, MutateOptions{IdempotencyKey: "drain-sys-push-meta-1"}, sys.ID, SystemActionOptions{
		Reason:          "urgent kernel patch",
		DeadlineSeconds: &deadlineSec,
		Force:           &force,
	}); err != nil {
		t.Fatalf("DrainSystem: %v", err)
	}

	stored, _, err := h.svc.GetSystem(ctx, sys.ID)
	if err != nil {
		t.Fatalf("GetSystem: %v", err)
	}
	wantDeadline := stored.DrainDeadlineAt.UTC().Format(time.RFC3339Nano)

	select {
	case msg := <-sub.Channel():
		sig, err := redisstore.DecodeNodePushSignal(msg.Payload)
		if err != nil {
			t.Fatalf("DecodeNodePushSignal: %v", err)
		}
		if sig.Reason != "urgent kernel patch" || sig.DrainDeadlineAt != wantDeadline || sig.DrainForce == nil || !*sig.DrainForce {
			t.Fatalf("signal = %+v, want reason='urgent kernel patch' deadline=%s force=true", sig, wantDeadline)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for drain push signal with metadata")
	}
}
