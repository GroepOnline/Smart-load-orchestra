package webhook

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

var testDLQWritePin = redisstore.Pin{Local: 1, Timeout: time.Second}

type fakeSlotProvider struct {
	redisstore.SlotClientProvider
	hashes map[string]map[string]string
	runs   []recordedScriptRun
}

type recordedScriptRun struct {
	script string
	keys   []string
	pin    redisstore.Pin
}

func (p *fakeSlotProvider) Run(_ context.Context, script *redisstore.Script, keys []string, args []any, pin redisstore.Pin) (any, error) {
	if script == nil {
		return nil, errors.New("nil script")
	}
	p.runs = append(p.runs, recordedScriptRun{script: script.Name, keys: append([]string(nil), keys...), pin: pin})
	if len(keys) != 1 || len(args) < 1 {
		return nil, errors.New("bad script invocation")
	}
	key := keys[0]
	if p.hashes[key] == nil {
		p.hashes[key] = make(map[string]string)
	}
	id, _ := args[0].(string)
	switch script.Name {
	case redisstore.ControlWebhookDLQPut.Name:
		raw, _ := args[1].(string)
		p.hashes[key][id] = raw
		return int64(1), nil
	case redisstore.ControlWebhookDLQUpdate.Name:
		raw, ok := p.hashes[key][id]
		if !ok {
			return int64(0), nil
		}
		var entry DeadLetter
		if err := json.Unmarshal([]byte(raw), &entry); err != nil {
			return int64(0), nil
		}
		failedAt, err := time.Parse(time.RFC3339Nano, args[1].(string))
		if err != nil {
			return nil, err
		}
		entry.Attempts++
		entry.LastFailedAt = failedAt
		entry.LastError, _ = args[2].(string)
		entry.StatusCode, _ = args[3].(int)
		updated, err := json.Marshal(entry)
		if err != nil {
			return nil, err
		}
		p.hashes[key][id] = string(updated)
		return int64(1), nil
	case redisstore.ControlWebhookDLQDelete.Name:
		if _, ok := p.hashes[key][id]; !ok {
			return int64(0), nil
		}
		delete(p.hashes[key], id)
		return int64(1), nil
	default:
		return nil, errors.New("unexpected script " + script.Name)
	}
}

type fakeHashCmdable struct {
	redis.Cmdable
	provider *fakeSlotProvider
}

func (p *fakeSlotProvider) Cmdable(_ context.Context, _ string) (redis.Cmdable, error) {
	return &fakeHashCmdable{provider: p}, nil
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

func (c *fakeHashCmdable) HLen(_ context.Context, key string) *redis.IntCmd {
	cmd := redis.NewIntCmd(context.Background())
	cmd.SetVal(int64(len(c.provider.hashes[key])))
	return cmd
}

func TestRedisDeadLetterQueuePerSubscriptionKeyIsolation(t *testing.T) {
	slots := &fakeSlotProvider{hashes: make(map[string]map[string]string)}
	if _, err := NewRedisDeadLetterQueue(nil, "sub_1", testDLQWritePin); err == nil {
		t.Fatal("expected error for nil slots")
	}
	if _, err := NewRedisDeadLetterQueue(slots, "bad{sub", testDLQWritePin); err == nil {
		t.Fatal("expected error for invalid subID")
	}
	if _, err := NewRedisDeadLetterQueue(slots, "sub_A", redisstore.Pin{}); err == nil {
		t.Fatal("expected error for zero durability pin")
	}
	if _, err := NewRedisDeadLetterQueue(slots, "sub_A", redisstore.Pin{Local: 1}); err == nil {
		t.Fatal("expected error for durability pin without timeout")
	}

	dlqA, err := NewRedisDeadLetterQueue(slots, "sub_A", testDLQWritePin)
	if err != nil {
		t.Fatal(err)
	}
	dlqB, err := NewRedisDeadLetterQueue(slots, "sub_B", testDLQWritePin)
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

	if _, err := NewSubscriptionDispatcher("1.0.0", testSecrets, slots, testDLQWritePin, 0); err == nil {
		t.Fatal("expected error for zero timeout")
	}
	if _, err := NewSubscriptionDispatcher("1.0.0", nil, slots, testDLQWritePin, time.Second); err == nil {
		t.Fatal("expected error for nil resolver")
	}
	if _, err := NewSubscriptionDispatcher("1.0.0", testSecrets, nil, testDLQWritePin, time.Second); err == nil {
		t.Fatal("expected error for nil slots")
	}
	if _, err := NewSubscriptionDispatcher("1.0.0", testSecrets, slots, redisstore.Pin{}, time.Second); err == nil {
		t.Fatal("expected error for zero durability pin")
	}
	if _, err := NewSubscriptionDispatcherWithClient(srv.Client(), testSecrets, slots, redisstore.Pin{}, time.Now); err == nil {
		t.Fatal("expected error for zero durability pin with injected client")
	}
	prodDisp, err := NewSubscriptionDispatcher("1.0.0", testSecrets, slots, testDLQWritePin, time.Second)
	if err != nil {
		t.Fatalf("NewSubscriptionDispatcher: %v", err)
	}
	if res := prodDisp.Replay(context.Background(), "evt_1"); res.Err == nil {
		t.Fatal("expected Replay without subID to fail closed")
	}

	disp, err := NewSubscriptionDispatcherWithClient(srv.Client(), testSecrets, slots, testDLQWritePin, func() time.Time { return fixedNow })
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
	if dlqErr != nil || res.OK || !res.Retryable || !res.DeadLettered || res.StatusCode != http.StatusServiceUnavailable {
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
	dlq, _ := NewRedisDeadLetterQueue(slots, "sub_1", testDLQWritePin)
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

	wantScripts := []string{
		redisstore.ControlWebhookDLQPut.Name,
		redisstore.ControlWebhookDLQUpdate.Name,
		redisstore.ControlWebhookDLQDelete.Name,
	}
	if len(slots.runs) != len(wantScripts) {
		t.Fatalf("script runs=%v, want %v", slots.runs, wantScripts)
	}
	for i, want := range wantScripts {
		run := slots.runs[i]
		if run.script != want {
			t.Fatalf("run[%d].script=%q, want %q", i, run.script, want)
		}
		if len(run.keys) != 1 || run.keys[0] != "{dlq:sub_1}" {
			t.Fatalf("run[%d].keys=%v, want {dlq:sub_1}", i, run.keys)
		}
		if run.pin != testDLQWritePin || !run.pin.Required() {
			t.Fatalf("run[%d].pin=%+v, want required pin %+v", i, run.pin, testDLQWritePin)
		}
	}
}

func TestSubscriptionDispatcherRecordsExecutedAttemptsAfterCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var hits atomic.Int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
		cancel()
	}))
	t.Cleanup(srv.Close)

	slots := &fakeSlotProvider{hashes: make(map[string]map[string]string)}
	disp, err := NewSubscriptionDispatcherWithClient(srv.Client(), testSecrets, slots, testDLQWritePin, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	res, dlqErr := disp.DeliverWithRetries(ctx, "sub_cancel", Delivery{
		ID:         "evt_cancel",
		Endpoint:   srv.URL + "/hook",
		EventType:  "job.failed",
		Payload:    []byte(`{"id":"evt_cancel"}`),
		SecretRefs: []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FA1"},
	}, 5)
	if dlqErr != nil {
		t.Fatalf("dlqErr=%v", dlqErr)
	}
	if res.OK || !res.Retryable || !res.DeadLettered {
		t.Fatalf("res=%+v", res)
	}
	if hits.Load() != 1 {
		t.Fatalf("hits=%d, want 1", hits.Load())
	}
	raw := slots.hashes["{dlq:sub_cancel}"]["evt_cancel"]
	if raw == "" {
		t.Fatalf("missing canceled delivery dead letter: %v", slots.hashes)
	}
	var entry DeadLetter
	if err := json.Unmarshal([]byte(raw), &entry); err != nil {
		t.Fatal(err)
	}
	if entry.Attempts != 1 {
		t.Fatalf("entry.Attempts=%d, want 1 executed attempt", entry.Attempts)
	}
}

func TestSubscriptionDispatcherSecretBindingDeniedIsPermanent(t *testing.T) {
	slots := &fakeSlotProvider{hashes: make(map[string]map[string]string)}
	denyResolver := func(context.Context, []string) ([]string, error) {
		return nil, auth.ErrSecretBindingDenied
	}
	var hits atomic.Int32
	client := roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		hits.Add(1)
		return nil, errors.New("unexpected request")
	})
	disp, err := NewSubscriptionDispatcherWithClient(client, denyResolver, slots, testDLQWritePin, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	res, dlqErr := disp.DeliverWithRetries(context.Background(), "sub_1", Delivery{
		ID:         "evt_denied",
		Endpoint:   "https://receiver.example/hook",
		EventType:  "job.failed",
		Payload:    []byte(`{"id":"evt_denied"}`),
		SecretRefs: []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FA1"},
	}, 3)
	if dlqErr != nil {
		t.Fatalf("dlqErr=%v", dlqErr)
	}
	if res.OK || res.Retryable || res.DeadLettered || !errors.Is(res.Err, auth.ErrSecretBindingDenied) {
		t.Fatalf("res=%+v, want permanent binding denial without DLQ", res)
	}
	if hits.Load() != 0 {
		t.Fatalf("hits=%d, want no outbound request", hits.Load())
	}
	if len(slots.runs) != 0 {
		t.Fatalf("binding denial wrote DLQ scripts: %v", slots.runs)
	}
}

func TestSubscriptionDispatcherNoSecretRefsIsPermanent(t *testing.T) {
	slots := &fakeSlotProvider{hashes: make(map[string]map[string]string)}
	resolver := func(context.Context, []string) ([]string, error) {
		return nil, ErrNoSecretRefs
	}
	client := roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		return nil, errors.New("unexpected request")
	})
	disp, err := NewSubscriptionDispatcherWithClient(client, resolver, slots, testDLQWritePin, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	res, dlqErr := disp.DeliverWithRetries(context.Background(), "sub_1", Delivery{
		ID:        "evt_unsigned",
		Endpoint:  "https://receiver.example/hook",
		EventType: "job.failed",
		Payload:   []byte(`{"id":"evt_unsigned"}`),
	}, 3)
	if dlqErr != nil {
		t.Fatalf("dlqErr=%v", dlqErr)
	}
	if res.OK || res.Retryable || res.DeadLettered || !errors.Is(res.Err, ErrNoSecretRefs) {
		t.Fatalf("res=%+v, want permanent missing-secret-ref failure without DLQ", res)
	}
	if len(slots.runs) != 0 {
		t.Fatalf("missing secret refs wrote DLQ scripts: %v", slots.runs)
	}
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) Do(req *http.Request) (*http.Response, error) { return f(req) }

type countingMasterCmdable struct {
	redis.Cmdable
	depths    map[string]int64
	keyErrors map[string]error
	execCalls atomic.Int32
}

type countingMasterPipeliner struct {
	redis.Pipeliner
	master *countingMasterCmdable
	cmds   []redis.Cmder
}

func (p *countingMasterPipeliner) HLen(_ context.Context, key string) *redis.IntCmd {
	cmd := redis.NewIntCmd(context.Background())
	if err := p.master.keyErrors[key]; err != nil {
		cmd.SetErr(err)
	} else {
		cmd.SetVal(p.master.depths[key])
	}
	p.cmds = append(p.cmds, cmd)
	return cmd
}

func (p *countingMasterPipeliner) Exec(_ context.Context) ([]redis.Cmder, error) {
	p.master.execCalls.Add(1)
	var firstErr error
	for _, cmd := range p.cmds {
		if cmd.Err() != nil && firstErr == nil {
			firstErr = cmd.Err()
		}
	}
	return p.cmds, firstErr
}

func (c *countingMasterCmdable) Pipeline() redis.Pipeliner {
	return &countingMasterPipeliner{master: c}
}

type multiMasterSlotProvider struct {
	redisstore.SlotClientProvider
	byKey map[string]*countingMasterCmdable
	errs  map[string]error
}

func (p *multiMasterSlotProvider) Cmdable(_ context.Context, key string) (redis.Cmdable, error) {
	if err := p.errs[key]; err != nil {
		return nil, err
	}
	c, ok := p.byKey[key]
	if !ok {
		return nil, errors.New("unknown master for " + key)
	}
	return c, nil
}

func TestDeadLetterDepthsPipelinesPerMasterAndJoinsPartialErrors(t *testing.T) {
	ctx := context.Background()
	if _, err := DeadLetterDepths(ctx, nil, []string{"sub_a"}); err == nil {
		t.Fatal("expected nil slot provider error")
	}

	keyA, _ := redisstore.DeadLetterKey("sub_a")
	keyB, _ := redisstore.DeadLetterKey("sub_b")
	keyC, _ := redisstore.DeadLetterKey("sub_c")
	keyD, _ := redisstore.DeadLetterKey("sub_d")
	keyE, _ := redisstore.DeadLetterKey("sub_e")

	errKeyC := errors.New("hlen denied on sub_c")
	errRouteE := errors.New("slot route unavailable for sub_e")

	master1 := &countingMasterCmdable{
		depths:    map[string]int64{keyA: 3, keyB: 7},
		keyErrors: map[string]error{},
	}
	master2 := &countingMasterCmdable{
		depths:    map[string]int64{keyD: 2},
		keyErrors: map[string]error{keyC: errKeyC},
	}
	slots := &multiMasterSlotProvider{
		byKey: map[string]*countingMasterCmdable{
			keyA: master1,
			keyB: master1,
			keyC: master2,
			keyD: master2,
		},
		errs: map[string]error{
			keyE: errRouteE,
		},
	}

	empty, err := DeadLetterDepths(ctx, slots, nil)
	if err != nil || len(empty) != 0 {
		t.Fatalf("empty depths=%v err=%v", empty, err)
	}

	depths, err := DeadLetterDepths(ctx, slots, []string{"sub_a", "sub_b", "sub_c", "sub_d", "sub_e", "bad{sub"})
	if !errors.Is(err, errKeyC) || !errors.Is(err, errRouteE) || !errors.Is(err, redisstore.ErrKey) {
		t.Fatalf("joined err=%v, want errKeyC, errRouteE, and ErrKey", err)
	}
	if len(depths) != 3 || depths["sub_a"] != 3 || depths["sub_b"] != 7 || depths["sub_d"] != 2 {
		t.Fatalf("depths=%v, want sub_a=3 sub_b=7 sub_d=2", depths)
	}
	if _, ok := depths["sub_c"]; ok {
		t.Fatalf("failed sub_c should be omitted: %v", depths)
	}
	if master1.execCalls.Load() != 1 || master2.execCalls.Load() != 1 {
		t.Fatalf("pipeline execs master1=%d master2=%d, want 1 and 1", master1.execCalls.Load(), master2.execCalls.Load())
	}
}
