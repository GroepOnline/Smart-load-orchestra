package redisstore

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

type fakeWakeCmdable struct {
	redis.Cmdable
	zaddKey    string
	zaddMember any
	pubChannel string
	pubPayload any
	zaddErr    error
	pubErr     error
}

func (f *fakeWakeCmdable) ZAdd(_ context.Context, key string, members ...redis.Z) *redis.IntCmd {
	cmd := redis.NewIntCmd(context.Background())
	if f.zaddErr != nil {
		cmd.SetErr(f.zaddErr)
		return cmd
	}
	f.zaddKey = key
	if len(members) > 0 {
		f.zaddMember = members[0].Member
	}
	cmd.SetVal(1)
	return cmd
}

func (f *fakeWakeCmdable) Publish(_ context.Context, channel string, message any) *redis.IntCmd {
	cmd := redis.NewIntCmd(context.Background())
	if f.pubErr != nil {
		cmd.SetErr(f.pubErr)
		return cmd
	}
	f.pubChannel = channel
	f.pubPayload = message
	cmd.SetVal(1)
	return cmd
}

type testWakeClock struct {
	t time.Time
}

func (c testWakeClock) Now() time.Time { return c.t }

type fakeWakeSlotProvider struct {
	SlotClientProvider
	cmd redis.Cmdable
}

func (p fakeWakeSlotProvider) Cmdable(_ context.Context, _ string) (redis.Cmdable, error) {
	return p.cmd, nil
}

func (p fakeWakeSlotProvider) Do(_ context.Context, _ string, _ Pin, _ func(context.Context, redis.Cmdable) error) error {
	return nil
}

func TestEmitPoolCapacityWakeWritesKeyAndPublishesChannel(t *testing.T) {
	fake := &fakeWakeCmdable{}
	clock := testWakeClock{t: time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)}

	if err := EmitPoolCapacityWake(context.Background(), fakeWakeSlotProvider{cmd: fake}, clock, "pool-alpha"); err != nil {
		t.Fatalf("EmitPoolCapacityWake: %v", err)
	}
	if fake.zaddKey != PoolBacklogWakePoolsKey() {
		t.Fatalf("zadd key = %q, want %q", fake.zaddKey, PoolBacklogWakePoolsKey())
	}
	if fake.zaddMember != "pool-alpha" {
		t.Fatalf("zadd member = %v, want pool-alpha", fake.zaddMember)
	}
	if fake.pubChannel != PoolBacklogWakeChannel() {
		t.Fatalf("publish channel = %q, want %q", fake.pubChannel, PoolBacklogWakeChannel())
	}
	if fake.pubPayload != "pool-alpha" {
		t.Fatalf("publish payload = %v, want pool-alpha", fake.pubPayload)
	}
}

func TestEmitPoolCapacityWakeValidationAndErrors(t *testing.T) {
	clock := testWakeClock{t: time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)}
	if err := EmitPoolCapacityWake(context.Background(), nil, clock, "pool-1"); !errors.Is(err, ErrBadInput) {
		t.Fatalf("nil slots err = %v, want ErrBadInput", err)
	}
	if err := EmitPoolCapacityWake(context.Background(), fakeWakeSlotProvider{cmd: &fakeWakeCmdable{}}, nil, "pool-1"); !errors.Is(err, ErrBadInput) {
		t.Fatalf("nil clock err = %v, want ErrBadInput", err)
	}
	if err := EmitPoolCapacityWake(context.Background(), fakeWakeSlotProvider{cmd: &fakeWakeCmdable{}}, clock, "bad{pool}"); !errors.Is(err, ErrBadInput) {
		t.Fatalf("bad pool id err = %v, want ErrBadInput", err)
	}
	errPub := errors.New("NOPERM")
	fake := &fakeWakeCmdable{pubErr: errPub}
	if err := EmitPoolCapacityWake(context.Background(), fakeWakeSlotProvider{cmd: fake}, clock, "pool-1"); !errors.Is(err, errPub) {
		t.Fatalf("publish error = %v, want %v", err, errPub)
	}
}

func TestACLSelectorChannelPatternsValidationAndRender(t *testing.T) {
	role := ACLRole{
		Name:        "acl_exec",
		KeyPatterns: `"%RW~{pool:*"`,
		Commands:    `"+ping"`,
		Selectors: []ACLSelector{
			{
				KeyPatterns:     `"%RW~{tenant:ctl-pool}:idx:backlog:wake"`,
				ChannelPatterns: `"&{tenant:ctl-pool}:ch:backlog:wake"`,
				Commands:        `"+zadd" "+publish"`,
			},
		},
	}
	rule, err := ACLSetUserRule(role, "secret-pass")
	if err != nil {
		t.Fatalf("ACLSetUserRule: %v", err)
	}
	wantSelector := `'(%RW~{tenant:ctl-pool}:idx:backlog:wake &{tenant:ctl-pool}:ch:backlog:wake +zadd +publish)'`
	if !strings.Contains(rule, wantSelector) {
		t.Fatalf("rendered rule %q missing selector %s", rule, wantSelector)
	}

	badRole := role
	badRole.Selectors = []ACLSelector{
		{
			KeyPatterns:     `"%RW~{tenant:ctl-pool}:idx:backlog:wake"`,
			ChannelPatterns: `"&*"`,
			Commands:        `"+publish"`,
		},
	}
	if err := ValidateACLRole(badRole); err == nil {
		t.Fatal("expected wildcard channel pattern in selector to fail validation")
	}
}

func TestForwardPoolCapacityWakesClosesSubscriptionOnContextCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	in := make(chan *redis.Message)
	var closes atomic.Int32
	closedCh := make(chan struct{})
	out, closeSub := forwardPoolCapacityWakes(ctx, in, func() error {
		if closes.Add(1) == 1 {
			close(closedCh)
		}
		return nil
	})

	cancel()

	select {
	case <-closedCh:
	case <-time.After(time.Second):
		t.Fatal("expected Pub/Sub subscription to close on context cancellation")
	}
	select {
	case _, ok := <-out:
		if ok {
			t.Fatal("expected output channel to close after context cancellation")
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for output channel close")
	}
	if err := closeSub(); err != nil {
		t.Fatalf("closeSub: %v", err)
	}
	if got := closes.Load(); got != 1 {
		t.Fatalf("close count = %d, want 1", got)
	}
}

func TestForwardPoolCapacityWakesDoesNotDropWhenBufferFull(t *testing.T) {
	ctx := t.Context()

	const total = poolBacklogWakePubSubBufferSize + 8
	in := make(chan *redis.Message, total)
	for i := range total {
		in <- &redis.Message{Payload: fmt.Sprintf("pool-%02d", i)}
	}
	close(in)

	out, closeSub := forwardPoolCapacityWakes(ctx, in, nil)
	defer func() { _ = closeSub() }()

	received := make([]string, 0, total)
	for poolID := range out {
		received = append(received, poolID)
	}
	if len(received) != total {
		t.Fatalf("received %d wake notifications, want %d", len(received), total)
	}
	if received[0] != "pool-00" || received[total-1] != fmt.Sprintf("pool-%02d", total-1) {
		t.Fatalf("unexpected wake order: first=%q last=%q", received[0], received[total-1])
	}
}

func TestForwardPoolCapacityWakesUnblocksOnCloseSubWhenBufferFull(t *testing.T) {
	const total = poolBacklogWakePubSubBufferSize + 2
	in := make(chan *redis.Message, total)
	for i := range total {
		in <- &redis.Message{Payload: fmt.Sprintf("pool-%02d", i)}
	}

	var closes atomic.Int32
	out, closeSub := forwardPoolCapacityWakes(t.Context(), in, func() error {
		closes.Add(1)
		return nil
	})
	// Wait until the output buffer fills so the forwarder is blocked on send.
	deadline := time.Now().Add(time.Second)
	for len(out) < poolBacklogWakePubSubBufferSize && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if err := closeSub(); err != nil {
		t.Fatalf("closeSub: %v", err)
	}
	// Drain buffered items and confirm out closes promptly without cancelling ctx.
	closed := false
	timeout := time.After(time.Second)
	for !closed {
		select {
		case _, ok := <-out:
			if !ok {
				closed = true
			}
		case <-timeout:
			t.Fatal("timed out waiting for output channel to close after closeSub")
		}
	}
	if got := closes.Load(); got != 1 {
		t.Fatalf("close count = %d, want 1", got)
	}
}
