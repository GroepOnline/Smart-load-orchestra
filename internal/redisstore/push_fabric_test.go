package redisstore

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestPushKeyAndChannelHashSlotParity(t *testing.T) {
	t.Parallel()

	poolBase, err := PoolBase("pool_alpha")
	if err != nil {
		t.Fatal(err)
	}
	attKey, err := PoolAttemptKey("pool_alpha", "att_123")
	if err != nil {
		t.Fatal(err)
	}
	streamKey, err := PoolAttemptLogStreamKey("pool_alpha", "att_123")
	if err != nil {
		t.Fatal(err)
	}
	poolCh, err := PoolNotifyChannel("pool_alpha")
	if err != nil {
		t.Fatal(err)
	}
	sysCh, err := PoolSystemNotifyChannel("pool_alpha", "sys_1")
	if err != nil {
		t.Fatal(err)
	}
	logCh, err := PoolAttemptLogChannel("pool_alpha", "att_123")
	if err != nil {
		t.Fatal(err)
	}

	for _, other := range []string{attKey, streamKey, poolCh, sysCh, logCh} {
		if !SameSlot(poolBase, other) {
			t.Fatalf("key/channel %q does not share hash slot with %q", other, poolBase)
		}
	}

	eventKey, err := TenantKey("ctl-event")
	if err != nil {
		t.Fatal(err)
	}
	eventCh := EventNotifyChannel()
	if !SameSlot(eventKey, eventCh) {
		t.Fatalf("event notify channel %q does not share hash slot with %q", eventCh, eventKey)
	}
}

func TestACLSetUserRuleChannelPatterns(t *testing.T) {
	t.Parallel()

	rule, err := ACLSetUserRule(ACLRole{
		Name:            "acl_exec",
		KeyPatterns:     `"%RW~{pool:*}:*"`,
		ChannelPatterns: `"&{pool:*}:ch:*"`,
		Commands:        `"+spublish" "+ssubscribe"`,
	}, "s3cr3t")
	if err != nil {
		t.Fatalf("ACLSetUserRule failed: %v", err)
	}
	for _, want := range []string{"reset on", "'&{pool:*}:ch:*'", "'+spublish'", "'+ssubscribe'"} {
		if !strings.Contains(rule, want) {
			t.Fatalf("rule %q missing %q", rule, want)
		}
	}

	for _, bad := range []string{`"&*"`, `"&{pool:*}"`, `"pool:ch"`, `"&{pool:*}:ch:*" "&*"`} {
		_, err := ACLSetUserRule(ACLRole{
			Name:            "acl_exec",
			KeyPatterns:     `"%RW~{pool:*}:*"`,
			ChannelPatterns: bad,
			Commands:        `"+spublish"`,
		}, "s3cr3t")
		if err == nil {
			t.Errorf("ACLSetUserRule accepted unsafe channel pattern %q", bad)
		}
	}
}

func TestMemoryPushFabricPubSubAndDisconnect(t *testing.T) {
	t.Parallel()

	fabric := NewMemoryPushFabric(8)
	ch, err := PoolNotifyChannel("pool_1")
	if err != nil {
		t.Fatal(err)
	}

	ctx := t.Context()

	sub, err := fabric.Subscribe(ctx, ch)
	if err != nil {
		t.Fatal(err)
	}
	if got := fabric.ActiveSubscriptions(); got != 1 {
		t.Fatalf("ActiveSubscriptions = %d, want 1", got)
	}

	if err := fabric.Publish(ctx, ch, `{"kind":"offer"}`); err != nil {
		t.Fatal(err)
	}

	select {
	case msg := <-sub.Channel():
		if msg.Channel != ch || msg.Payload != `{"kind":"offer"}` {
			t.Fatalf("unexpected message: %+v", msg)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for published message")
	}

	errDisconnect := errors.New("simulated valkey disconnect")
	fabric.DisconnectAll(ch, errDisconnect)

	select {
	case _, ok := <-sub.Channel():
		if ok {
			t.Fatal("expected subscription channel to close on disconnect")
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for subscription close")
	}
	select {
	case gotErr := <-sub.Err():
		if !errors.Is(gotErr, errDisconnect) {
			t.Fatalf("sub.Err() = %v, want %v", gotErr, errDisconnect)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for subscription disconnect error")
	}
	if got := fabric.ActiveSubscriptions(); got != 0 {
		t.Fatalf("ActiveSubscriptions after disconnect = %d, want 0", got)
	}
}

type fakeUnsupportedShardedBackend struct {
	spublishCalls atomic.Int64
	publishCalls  atomic.Int64
}

func (b *fakeUnsupportedShardedBackend) SPublish(ctx context.Context, _ string, _ any) *redis.IntCmd {
	b.spublishCalls.Add(1)
	cmd := redis.NewIntCmd(ctx)
	cmd.SetErr(errors.New("ERR unknown command 'SPUBLISH'"))
	return cmd
}

func (b *fakeUnsupportedShardedBackend) Publish(ctx context.Context, _ string, _ any) *redis.IntCmd {
	b.publishCalls.Add(1)
	return redis.NewIntResult(1, nil)
}

func (b *fakeUnsupportedShardedBackend) Subscribe(_ context.Context, _ ...string) *redis.PubSub {
	return nil
}

func (b *fakeUnsupportedShardedBackend) SSubscribe(_ context.Context, _ ...string) *redis.PubSub {
	return nil
}

func TestRedisPushFabricStickyFallbackToStandardPubSub(t *testing.T) {
	t.Parallel()

	backend := &fakeUnsupportedShardedBackend{}
	fabric := &RedisPushFabric{backend: backend, bufSize: 4}

	if err := fabric.Publish(t.Context(), "{pool:p1}:ch:notify", "first"); err != nil {
		t.Fatalf("first Publish failed: %v", err)
	}
	if err := fabric.Publish(t.Context(), "{pool:p1}:ch:notify", "second"); err != nil {
		t.Fatalf("second Publish failed: %v", err)
	}
	if got := backend.spublishCalls.Load(); got != 1 {
		t.Fatalf("SPublish calls = %d, want 1 (sticky fallback)", got)
	}
	if got := backend.publishCalls.Load(); got != 2 {
		t.Fatalf("Publish calls = %d, want 2", got)
	}
}
