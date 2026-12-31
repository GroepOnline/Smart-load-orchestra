package redisstore

import (
	"context"
	"errors"
	"strings"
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
	pubErr := errors.New("NOPERM")
	fake := &fakeWakeCmdable{pubErr: pubErr}
	if err := EmitPoolCapacityWake(context.Background(), fakeWakeSlotProvider{cmd: fake}, clock, "pool-1"); !errors.Is(err, pubErr) {
		t.Fatalf("publish error = %v, want %v", err, pubErr)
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
