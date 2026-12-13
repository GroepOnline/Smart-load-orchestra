package webhook

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type fakeSlotProvider struct {
	redisstore.SlotClientProvider
	hashes map[string]map[string]string
	failOn string
}

type fakeHashCmdable struct {
	redis.Cmdable
	provider *fakeSlotProvider
}

func (p *fakeSlotProvider) Cmdable(_ context.Context, _ string) (redis.Cmdable, error) {
	return &fakeHashCmdable{provider: p}, nil
}

func (c *fakeHashCmdable) HSet(_ context.Context, key string, values ...any) *redis.IntCmd {
	cmd := redis.NewIntCmd(context.Background())
	if c.provider.failOn == "HSet" {
		cmd.SetErr(errors.New("simulated redis write error"))
		return cmd
	}
	if c.provider.hashes[key] == nil {
		c.provider.hashes[key] = make(map[string]string)
	}
	for i := 0; i+1 < len(values); i += 2 {
		field, _ := values[i].(string)
		switch v := values[i+1].(type) {
		case []byte:
			c.provider.hashes[key][field] = string(v)
		case string:
			c.provider.hashes[key][field] = v
		}
	}
	cmd.SetVal(1)
	return cmd
}

func (c *fakeHashCmdable) HGet(_ context.Context, key, field string) *redis.StringCmd {
	cmd := redis.NewStringCmd(context.Background())
	val, ok := c.provider.hashes[key][field]
	if !ok {
		cmd.SetErr(redis.Nil)
		return cmd
	}
	cmd.SetVal(val)
	return cmd
}

func (c *fakeHashCmdable) HVals(_ context.Context, key string) *redis.StringSliceCmd {
	cmd := redis.NewStringSliceCmd(context.Background())
	out := make([]string, 0, len(c.provider.hashes[key]))
	for _, v := range c.provider.hashes[key] {
		out = append(out, v)
	}
	cmd.SetVal(out)
	return cmd
}

func (c *fakeHashCmdable) HDel(_ context.Context, key string, fields ...string) *redis.IntCmd {
	cmd := redis.NewIntCmd(context.Background())
	var n int64
	for _, f := range fields {
		if _, ok := c.provider.hashes[key][f]; ok {
			delete(c.provider.hashes[key], f)
			n++
		}
	}
	cmd.SetVal(n)
	return cmd
}

func (c *fakeHashCmdable) HLen(_ context.Context, key string) *redis.IntCmd {
	cmd := redis.NewIntCmd(context.Background())
	cmd.SetVal(int64(len(c.provider.hashes[key])))
	return cmd
}

func TestRedisDeadLetterQueuePerSubscriptionKeyIsolation(t *testing.T) {
	slots := &fakeSlotProvider{hashes: make(map[string]map[string]string)}
	if _, err := NewRedisDeadLetterQueue(nil, "sub_1"); err == nil {
		t.Fatal("expected error for nil slots")
	}
	if _, err := NewRedisDeadLetterQueue(slots, "bad{sub"); err == nil {
		t.Fatal("expected error for invalid subID")
	}

	dlqA, err := NewRedisDeadLetterQueue(slots, "sub_A")
	if err != nil {
		t.Fatal(err)
	}
	dlqB, err := NewRedisDeadLetterQueue(slots, "sub_B")
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := dlqA.Put(ctx, DeadLetter{ID: "evt_1", Endpoint: "https://a.example/hook"}); err != nil {
		t.Fatal(err)
	}
	if err := dlqB.Put(ctx, DeadLetter{ID: "evt_1", Endpoint: "https://b.example/hook"}); err != nil {
		t.Fatal(err)
	}

	if _, ok := slots.hashes["{dlq:sub_A}"]["evt_1"]; !ok {
		t.Fatalf("missing {dlq:sub_A} key; hashes=%v", slots.hashes)
	}
	if _, ok := slots.hashes["{dlq:sub_B}"]["evt_1"]; !ok {
		t.Fatalf("missing {dlq:sub_B} key; hashes=%v", slots.hashes)
	}

	gotA, err := dlqA.Get(ctx, "evt_1")
	if err != nil || gotA.Endpoint != "https://a.example/hook" {
		t.Fatalf("gotA=%+v err=%v", gotA, err)
	}
	gotB, err := dlqB.Get(ctx, "evt_1")
	if err != nil || gotB.Endpoint != "https://b.example/hook" {
		t.Fatalf("gotB=%+v err=%v", gotB, err)
	}
	depthA, err := DeadLetterDepth(ctx, slots, "sub_A")
	if err != nil || depthA != 1 {
		t.Fatalf("depthA=%d err=%v", depthA, err)
	}
	if err := dlqA.Delete(ctx, "evt_1"); err != nil {
		t.Fatal(err)
	}
	if _, err := dlqA.Get(ctx, "evt_1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound after delete, got %v", err)
	}
	if _, err := dlqB.Get(ctx, "evt_1"); err != nil {
		t.Fatalf("deleting sub_A affected sub_B: %v", err)
	}
}

func TestSubscriptionDispatcherDeliverAndReplay(t *testing.T) {
	var status atomic.Int32
	status.Store(http.StatusServiceUnavailable)
	var hits atomic.Int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(int(status.Load()))
	}))
	t.Cleanup(srv.Close)

	slots := &fakeSlotProvider{hashes: make(map[string]map[string]string)}
	fixedNow := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

	if _, err := NewSubscriptionDispatcher("1.0.0", testSecrets, slots, 0); err == nil {
		t.Fatal("expected error for zero timeout")
	}
	if _, err := NewSubscriptionDispatcher("1.0.0", nil, slots, time.Second); err == nil {
		t.Fatal("expected error for nil resolver")
	}
	if _, err := NewSubscriptionDispatcher("1.0.0", testSecrets, nil, time.Second); err == nil {
		t.Fatal("expected error for nil slots")
	}
	prodDisp, err := NewSubscriptionDispatcher("1.0.0", testSecrets, slots, time.Second)
	if err != nil {
		t.Fatalf("NewSubscriptionDispatcher: %v", err)
	}
	if res := prodDisp.Replay(context.Background(), "evt_1"); res.Err == nil {
		t.Fatal("expected Replay without subID to fail closed")
	}

	disp, err := NewSubscriptionDispatcherWithClient(srv.Client(), testSecrets, slots, func() time.Time { return fixedNow })
	if err != nil {
		t.Fatal(err)
	}

	del := Delivery{
		ID:         "evt_01ARZ3NDEKTSV4RRFFQ69G5FA1",
		Endpoint:   srv.URL + "/hook",
		EventType:  "job.completed",
		Payload:    []byte(`{"id":"evt_01ARZ3NDEKTSV4RRFFQ69G5FA1"}`),
		SecretRefs: []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FA1"},
	}

	// Exhaust 2 retryable 503 attempts -> stored in {dlq:sub_1}.
	res, dlqErr := disp.DeliverWithRetries(context.Background(), "sub_1", del, 2)
	if dlqErr != nil || res.OK || !res.Retryable || res.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("res=%+v dlqErr=%v", res, dlqErr)
	}
	if hits.Load() != 2 {
		t.Fatalf("hits=%d want 2", hits.Load())
	}
	depth, err := DeadLetterDepth(context.Background(), slots, "sub_1")
	if err != nil || depth != 1 {
		t.Fatalf("depth=%d err=%v", depth, err)
	}

	// Replay while still 503 -> increments attempts and retains entry.
	repFail := disp.ReplaySubscription(context.Background(), "sub_1", del.ID)
	if repFail.OK || !repFail.Retryable {
		t.Fatalf("repFail=%+v", repFail)
	}
	dlq, _ := NewRedisDeadLetterQueue(slots, "sub_1")
	entry, err := dlq.Get(context.Background(), del.ID)
	if err != nil || entry.Attempts != 3 {
		t.Fatalf("entry=%+v err=%v", entry, err)
	}

	// Endpoint recovers -> Replay succeeds and deletes from {dlq:sub_1}.
	status.Store(http.StatusOK)
	repOK := disp.ReplaySubscription(context.Background(), "sub_1", del.ID)
	if !repOK.OK || repOK.Err != nil {
		t.Fatalf("repOK=%+v", repOK)
	}
	depth, _ = DeadLetterDepth(context.Background(), slots, "sub_1")
	if depth != 0 {
		t.Fatalf("depth after replay=%d, want 0", depth)
	}

	// Permanent 404 is never dead-lettered.
	status.Store(http.StatusNotFound)
	resPerm, dlqErr := disp.DeliverWithRetries(context.Background(), "sub_1", del, 3)
	if dlqErr != nil || resPerm.OK || resPerm.Retryable {
		t.Fatalf("resPerm=%+v dlqErr=%v", resPerm, dlqErr)
	}
	depth, _ = DeadLetterDepth(context.Background(), slots, "sub_1")
	if depth != 0 {
		t.Fatalf("permanent failure should not populate DLQ, depth=%d", depth)
	}
}
