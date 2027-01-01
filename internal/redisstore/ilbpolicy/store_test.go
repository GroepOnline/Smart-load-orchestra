package ilbpolicy

import (
	"context"
	"errors"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

type testSlots struct {
	client redis.Cmdable
	err    error
	keys   []string
}

func (s *testSlots) Cmdable(_ context.Context, key string) (redis.Cmdable, error) {
	s.keys = append(s.keys, key)
	return s.client, s.err
}

type testPipeline struct {
	redis.Pipeliner
	increments map[string]int64
	key        string
	ttl        time.Duration
	execs      int
	err        error
}

func (p *testPipeline) HIncrBy(ctx context.Context, key, field string, incr int64) *redis.IntCmd {
	p.key = key
	if p.increments == nil {
		p.increments = map[string]int64{}
	}
	p.increments[field] += incr
	return redis.NewIntCmd(ctx)
}

func (p *testPipeline) PExpire(ctx context.Context, key string, ttl time.Duration) *redis.BoolCmd {
	p.key, p.ttl = key, ttl
	return redis.NewBoolCmd(ctx)
}

func (p *testPipeline) Exec(context.Context) ([]redis.Cmder, error) {
	p.execs++
	return nil, p.err
}

type testClient struct {
	redis.Cmdable
	pipe       *testPipeline
	hash       map[string]string
	readErr    error
	publishErr error
	channel    string
	payload    any
}

func (c *testClient) Pipeline() redis.Pipeliner { return c.pipe }

func (c *testClient) HGetAll(ctx context.Context, _ string) *redis.MapStringStringCmd {
	cmd := redis.NewMapStringStringCmd(ctx)
	cmd.SetVal(c.hash)
	cmd.SetErr(c.readErr)
	return cmd
}

func (c *testClient) Publish(ctx context.Context, channel string, payload any) *redis.IntCmd {
	c.channel, c.payload = channel, payload
	cmd := redis.NewIntCmd(ctx)
	cmd.SetErr(c.publishErr)
	return cmd
}

func TestCountersKeyPartitionsAndRejectsBadInput(t *testing.T) {
	sentinel := errors.New("bad key")
	for _, tc := range []struct {
		digest string
		epoch  int64
		want   string
	}{
		{"ABC-09_", 0, countersPrefix + "abc-09_"},
		{"ABC-09_", 12, countersPrefix + "abc-09_:e12"},
	} {
		got, err := CountersKey(tc.digest, tc.epoch, sentinel)
		if err != nil || got != tc.want {
			t.Fatalf("CountersKey = %q, %v; want %q", got, err, tc.want)
		}
	}
	for _, tc := range []struct {
		digest string
		epoch  int64
	}{
		{"abc", -1}, {"", 0}, {strings.Repeat("a", 129), 0},
		{"bad:tag", 0}, {"abc{tag}", 0}, {"space digest", 0},
	} {
		if _, err := CountersKey(tc.digest, tc.epoch, sentinel); !errors.Is(err, sentinel) {
			t.Fatalf("CountersKey(%q,%d) = %v; want wrapped key error", tc.digest, tc.epoch, err)
		}
	}
}

func TestIncrCountersPipelineAndErrors(t *testing.T) {
	ctx := context.Background()
	keyErr, transportErr := errors.New("bad key"), errors.New("slot unavailable")
	pipe := &testPipeline{}
	slots := &testSlots{client: &testClient{pipe: pipe}}
	if err := IncrCounters(ctx, nil, "", -1, map[string]int64{"a": 1}, keyErr); err != nil {
		t.Fatalf("missing provider should be best-effort no-op: %v", err)
	}
	if err := IncrCounters(ctx, slots, "", -1, nil, keyErr); err != nil || len(slots.keys) != 0 {
		t.Fatalf("empty deltas must avoid slot access: %v", err)
	}
	if err := IncrCounters(ctx, slots, "bad:key", 0, map[string]int64{"a": 1}, keyErr); !errors.Is(err, keyErr) {
		t.Fatalf("bad key = %v", err)
	}
	slots.err = transportErr
	if err := IncrCounters(ctx, slots, "abc", 0, map[string]int64{"a": 1}, keyErr); !errors.Is(err, transportErr) {
		t.Fatalf("slot failure = %v", err)
	}
	slots.err = nil
	if err := IncrCounters(ctx, slots, "abc", 0, map[string]int64{"": 5, "zero": 0}, keyErr); err != nil || pipe.execs != 0 {
		t.Fatalf("ignored fields executed pipeline: %v", err)
	}
	if err := IncrCounters(ctx, slots, "ABC", 2, map[string]int64{"a": 2, "b": -1, "zero": 0}, keyErr); err != nil {
		t.Fatal(err)
	}
	if pipe.execs != 1 || pipe.key != countersPrefix+"abc:e2" || pipe.ttl != defaultCounterTTL ||
		!maps.Equal(pipe.increments, map[string]int64{"a": 2, "b": -1}) {
		t.Fatalf("pipeline mismatch: %+v", pipe)
	}
	pipe.err = transportErr
	if err := IncrCounters(ctx, slots, "abc", 2, map[string]int64{"a": 1}, keyErr); !errors.Is(err, transportErr) {
		t.Fatalf("pipeline failure = %v", err)
	}
}

func TestLoadCountersPreservesIntegerValuesAndErrors(t *testing.T) {
	ctx := context.Background()
	keyErr, transportErr := errors.New("bad key"), errors.New("transport")
	client := &testClient{hash: map[string]string{"ok": "7", "negative": "-2", "invalid": "oops"}}
	slots := &testSlots{client: client}
	if _, err := LoadCounters(ctx, slots, "bad:key", 0, keyErr); !errors.Is(err, keyErr) {
		t.Fatalf("bad key = %v", err)
	}
	slots.err = transportErr
	if _, err := LoadCounters(ctx, slots, "abc", 0, keyErr); !errors.Is(err, transportErr) {
		t.Fatalf("slot failure = %v", err)
	}
	slots.err = nil
	client.readErr = redis.Nil
	if got, err := LoadCounters(ctx, slots, "abc", 0, keyErr); err != nil || got == nil || len(got) != 0 {
		t.Fatalf("missing counters = %v, %v", got, err)
	}
	client.readErr = transportErr
	if _, err := LoadCounters(ctx, slots, "abc", 0, keyErr); !errors.Is(err, transportErr) {
		t.Fatalf("read failure = %v", err)
	}
	client.readErr = nil
	if got, err := LoadCounters(ctx, slots, "abc", 0, keyErr); err != nil || !maps.Equal(got, map[string]int64{"ok": 7, "negative": -2}) {
		t.Fatalf("decoded counters = %v, %v", got, err)
	}
}

func TestPublishAndSubscribeFailures(t *testing.T) {
	ctx := context.Background()
	client := &testClient{}
	slots := &testSlots{client: client, err: errors.New("slot unavailable")}
	if err := PublishUpdate(ctx, slots, "rev2"); !errors.Is(err, slots.err) {
		t.Fatalf("publish slot failure = %v", err)
	}
	if _, _, err := SubscribeUpdates(ctx, slots); !errors.Is(err, slots.err) {
		t.Fatalf("subscribe slot failure = %v", err)
	}
	slots.err = nil
	if err := PublishUpdate(ctx, slots, "rev2"); err != nil || client.channel != RevisionChannel || client.payload != "rev2" {
		t.Fatalf("publish wrong revision: %s %v %v", client.channel, client.payload, err)
	}
	client.publishErr = errors.New("publish failed")
	if err := PublishUpdate(ctx, slots, "rev3"); !errors.Is(err, client.publishErr) {
		t.Fatalf("publish failure = %v", err)
	}
	if _, _, err := SubscribeUpdates(ctx, slots); err == nil || !strings.Contains(err.Error(), "does not support") {
		t.Fatalf("unsupported subscription = %v", err)
	}
}
