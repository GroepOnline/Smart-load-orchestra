package webhook

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

var testDLQWritePin = redisstore.Pin{Local: 1, Timeout: time.Second}

func testSecrets(_ context.Context, _ []string) ([]string, error) {
	return []string{testSecret, testSecret2}, nil
}

type fakeSlotProvider struct {
	redisstore.SlotClientProvider
	mu          sync.RWMutex
	hashes      map[string]map[string]string
	zsets       map[string]map[string]struct{}
	runs        []recordedScriptRun
	backfillErr error
	hvalsCalls  int64
	zrangeCalls int64
	hmgetCalls  int64
	hlenCalls   int64
	existsCalls int64
	bytesRead   int64
}

type recordedScriptRun struct {
	script string
	keys   []string
	pin    redisstore.Pin
}

func (p *fakeSlotProvider) ensureZSet(key string) map[string]struct{} {
	if p.zsets == nil {
		p.zsets = make(map[string]map[string]struct{})
	}
	if p.zsets[key] == nil {
		p.zsets[key] = make(map[string]struct{})
	}
	return p.zsets[key]
}

func (p *fakeSlotProvider) Run(_ context.Context, script *redisstore.Script, keys []string, args []any, pin redisstore.Pin) (any, error) {
	if script == nil {
		return nil, errors.New("nil script")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.runs = append(p.runs, recordedScriptRun{script: script.Name, keys: append([]string(nil), keys...), pin: pin})
	if len(keys) < 1 || len(args) < 1 {
		return nil, errors.New("bad script invocation")
	}
	key := keys[0]
	if p.hashes == nil {
		p.hashes = make(map[string]map[string]string)
	}
	if p.hashes[key] == nil {
		p.hashes[key] = make(map[string]string)
	}
	id, _ := args[0].(string)
	switch script.Name {
	case redisstore.ControlWebhookDLQPut.Name:
		if len(keys) != 3 || (len(args) != 3 && len(args) != 5) || keys[1] != key+":idx" || keys[2] != key+":idx:ready" {
			return nil, errors.New("bad dlq put script invocation")
		}
		bounded := len(args) == 5
		var maxEntries int64
		cutoffMember := ""
		if bounded {
			maxEntries, _ = args[3].(int64)
			cutoffMember, _ = args[4].(string)
		}
		var evicted int64
		if bounded && cutoffMember != "" {
			evicted += p.evictExpiredLocked(key, keys[1], cutoffMember, 256)
		}
		wasEmpty := len(p.hashes[key]) == 0
		raw, _ := args[1].(string)
		member, _ := args[2].(string)
		if prevRaw, ok := p.hashes[key][id]; ok {
			var prev DeadLetter
			if err := json.Unmarshal([]byte(prevRaw), &prev); err == nil {
				prevMember := formatDeadLetterIndexMember(prev.FirstFailedAt, id)
				if prevMember != member && p.zsets[keys[1]] != nil {
					delete(p.zsets[keys[1]], prevMember)
				}
			}
		}
		p.hashes[key][id] = raw
		p.ensureZSet(keys[1])[member] = struct{}{}
		if wasEmpty {
			if p.hashes[keys[2]] == nil {
				p.hashes[keys[2]] = make(map[string]string)
			}
			p.hashes[keys[2]]["v"] = "1"
		}
		if bounded && maxEntries > 0 {
			evicted += p.evictExcessLocked(key, keys[1], maxEntries, len(p.ensureZSet(keys[1])))
		}
		if bounded {
			return evicted, nil
		}
		return int64(1), nil
	case redisstore.ControlWebhookDLQReap.Name:
		if len(keys) != 3 || len(args) != 3 || keys[1] != key+":idx" || keys[2] != key+":idx:ready" {
			return nil, errors.New("bad dlq reap script invocation")
		}
		maxEntries, _ := args[0].(int64)
		cutoffMember, _ := args[1].(string)
		batchSize, _ := args[2].(int)
		evicted := p.evictExpiredLocked(key, keys[1], cutoffMember, batchSize)
		remaining := batchSize - int(evicted)
		if maxEntries > 0 && remaining > 0 {
			evicted += p.evictExcessLocked(key, keys[1], maxEntries, remaining)
		}
		if evicted > 0 && len(p.hashes[key]) == 0 {
			delete(p.hashes, keys[2])
		}
		return evicted, nil
	case redisstore.ControlWebhookDLQUpdate.Name:
		if len(keys) != 1 || len(args) != 4 {
			return nil, errors.New("bad dlq update script invocation")
		}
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
		if len(keys) != 3 || len(args) != 1 || keys[1] != key+":idx" || keys[2] != key+":idx:ready" {
			return nil, errors.New("bad dlq delete script invocation")
		}
		prevRaw, ok := p.hashes[key][id]
		deleted := int64(0)
		if ok {
			var prev DeadLetter
			if err := json.Unmarshal([]byte(prevRaw), &prev); err == nil && p.zsets[keys[1]] != nil {
				delete(p.zsets[keys[1]], formatDeadLetterIndexMember(prev.FirstFailedAt, id))
			}
			delete(p.hashes[key], id)
			deleted = 1
		}
		if len(p.hashes[key]) == 0 {
			delete(p.hashes, keys[2])
		}
		return deleted, nil
	case redisstore.ControlWebhookDLQBackfill.Name:
		if len(keys) != 3 || len(args) < 1 || (len(args)-1)%2 != 0 || keys[1] != key+":idx" || keys[2] != key+":idx:ready" {
			return nil, errors.New("bad dlq backfill script invocation")
		}
		if p.backfillErr != nil {
			return nil, p.backfillErr
		}
		markReady, _ := args[0].(string)
		var indexed int64
		for i := 1; i < len(args); i += 2 {
			entryID, _ := args[i].(string)
			member, _ := args[i+1].(string)
			if _, ok := p.hashes[key][entryID]; ok {
				p.ensureZSet(keys[1])[member] = struct{}{}
				indexed++
			}
		}
		if markReady == "1" && len(p.hashes[key]) > 0 {
			if p.hashes[keys[2]] == nil {
				p.hashes[keys[2]] = make(map[string]string)
			}
			p.hashes[keys[2]]["v"] = "1"
		}
		return indexed, nil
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
	c.provider.mu.RLock()
	val, ok := c.provider.hashes[key][field]
	c.provider.mu.RUnlock()
	if !ok {
		cmd.SetErr(redis.Nil)
		return cmd
	}
	atomic.AddInt64(&c.provider.bytesRead, int64(len(val)))
	cmd.SetVal(val)
	return cmd
}

func (c *fakeHashCmdable) HMGet(_ context.Context, key string, fields ...string) *redis.SliceCmd {
	atomic.AddInt64(&c.provider.hmgetCalls, 1)
	cmd := redis.NewSliceCmd(context.Background())
	c.provider.mu.RLock()
	h := c.provider.hashes[key]
	out := make([]any, len(fields))
	var n int64
	for i, field := range fields {
		if val, ok := h[field]; ok {
			out[i] = val
			n += int64(len(val))
		}
	}
	c.provider.mu.RUnlock()
	atomic.AddInt64(&c.provider.bytesRead, n)
	cmd.SetVal(out)
	return cmd
}

func (c *fakeHashCmdable) HVals(_ context.Context, key string) *redis.StringSliceCmd {
	atomic.AddInt64(&c.provider.hvalsCalls, 1)
	cmd := redis.NewStringSliceCmd(context.Background())
	c.provider.mu.RLock()
	out := make([]string, 0, len(c.provider.hashes[key]))
	var n int64
	for _, v := range c.provider.hashes[key] {
		out = append(out, v)
		n += int64(len(v))
	}
	c.provider.mu.RUnlock()
	atomic.AddInt64(&c.provider.bytesRead, n)
	cmd.SetVal(out)
	return cmd
}

func (c *fakeHashCmdable) HLen(_ context.Context, key string) *redis.IntCmd {
	atomic.AddInt64(&c.provider.hlenCalls, 1)
	cmd := redis.NewIntCmd(context.Background())
	c.provider.mu.RLock()
	n := int64(len(c.provider.hashes[key]))
	c.provider.mu.RUnlock()
	cmd.SetVal(n)
	return cmd
}

func (c *fakeHashCmdable) Exists(_ context.Context, keys ...string) *redis.IntCmd {
	atomic.AddInt64(&c.provider.existsCalls, 1)
	cmd := redis.NewIntCmd(context.Background())
	c.provider.mu.RLock()
	var n int64
	for _, key := range keys {
		if len(c.provider.hashes[key]) > 0 || len(c.provider.zsets[key]) > 0 {
			n++
		}
	}
	c.provider.mu.RUnlock()
	cmd.SetVal(n)
	return cmd
}

func (c *fakeHashCmdable) ZRangeArgs(_ context.Context, z redis.ZRangeArgs) *redis.StringSliceCmd {
	atomic.AddInt64(&c.provider.zrangeCalls, 1)
	cmd := redis.NewStringSliceCmd(context.Background())
	c.provider.mu.RLock()
	set := c.provider.zsets[z.Key]
	members := make([]string, 0, len(set))
	for m := range set {
		members = append(members, m)
	}
	c.provider.mu.RUnlock()
	slices.Sort(members)

	startStr, _ := z.Start.(string)
	filtered := make([]string, 0, len(members))
	for _, m := range members {
		if startStr == "-" || startStr == "" {
			filtered = append(filtered, m)
			continue
		}
		if strings.HasPrefix(startStr, "(") {
			if m > startStr[1:] {
				filtered = append(filtered, m)
			}
			continue
		}
		if strings.HasPrefix(startStr, "[") {
			if m >= startStr[1:] {
				filtered = append(filtered, m)
			}
		}
	}
	if z.Count > 0 && int64(len(filtered)) > z.Count {
		filtered = filtered[:z.Count]
	}
	var n int64
	for _, m := range filtered {
		n += int64(len(m))
	}
	atomic.AddInt64(&c.provider.bytesRead, n)
	cmd.SetVal(filtered)
	return cmd
}

func newTestSubscriptionDispatcher(t *testing.T, subID string, handler http.HandlerFunc) (*SubscriptionDispatcher, *httptest.Server, DeadLetterQueue) {
	t.Helper()
	d, server, dlq, _ := newTestSubscriptionDispatcherWithBreaker(t, subID, handler, nil)
	return d, server, dlq
}

// newTestSubscriptionDispatcherWithBreaker mirrors NewSubscriptionDispatcher's
// transport chain so tests can prove the breaker survives the SSRF transport
// replacement. A nil breaker keeps the plain SSRF transport.
func newTestSubscriptionDispatcherWithBreaker(t *testing.T, subID string, handler http.HandlerFunc, breaker *httpclient.Breaker) (*SubscriptionDispatcher, *httptest.Server, DeadLetterQueue, *int32) {
	t.Helper()
	var hits int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&hits, 1)
		handler(w, r)
	}))
	t.Cleanup(server.Close)
	pool := x509.NewCertPool()
	pool.AddCert(server.Certificate())
	var rt http.RoundTripper = newSSRFTransport(ssrfConfig{
		Timeout:   5 * time.Second,
		UserAgent: "chefgroep-exec-webhook/9.9.9-test",
		Resolver: func(context.Context, string) ([]net.IP, error) {
			return []net.IP{net.ParseIP("93.184.216.34")}, nil
		},
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			_, port, err := net.SplitHostPort(addr)
			if err != nil {
				return nil, err
			}
			return (&net.Dialer{Timeout: 5 * time.Second}).DialContext(ctx, network, net.JoinHostPort("127.0.0.1", port))
		},
		RootCAs: pool,
	})
	if breaker != nil {
		rt = httpclient.NewBreakerTransport(breaker, rt, httpclient.WithInconclusiveErrors(func(err error) bool {
			return errors.Is(err, ErrBlockedAddress) || errors.Is(err, ErrInvalidEndpoint)
		}))
	}
	client := &http.Client{
		Transport: rt,
		Timeout:   5 * time.Second,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	slots := &fakeSlotProvider{hashes: make(map[string]map[string]string)}
	dlq, err := NewRedisDeadLetterQueue(slots, subID, testDLQWritePin)
	if err != nil {
		t.Fatal(err)
	}
	d, err := NewSubscriptionDispatcherWithClient(client, testSecrets, slots, testDLQWritePin, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	return d, server, dlq, &hits
}

func testDelivery(server *httptest.Server) Delivery {
	return Delivery{
		ID:         "del_test_01",
		Endpoint:   server.URL + "/hook",
		EventType:  "job.finished",
		Payload:    []byte(`{"job":"j1","status":"ok"}`),
		SecretRefs: []string{"sec_01", "sec_02"},
	}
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
	if _, err := NewSubscriptionDispatcher("bad version\n", testSecrets, slots, testDLQWritePin, time.Second); err == nil {
		t.Fatal("expected error for invalid version")
	}
	prodDisp, err := NewSubscriptionDispatcher("1.0.0", testSecrets, slots, testDLQWritePin, time.Second)
	if err != nil {
		t.Fatalf("NewSubscriptionDispatcher: %v", err)
	}
	if prodDisp.now == nil {
		t.Fatal("clock not initialized")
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
		wantKeys := []string{"{dlq:sub_1}", "{dlq:sub_1}:idx", "{dlq:sub_1}:idx:ready"}
		if want == redisstore.ControlWebhookDLQUpdate.Name {
			wantKeys = []string{"{dlq:sub_1}"}
		}
		if !slices.Equal(run.keys, wantKeys) {
			t.Fatalf("run[%d].keys=%v, want %v", i, run.keys, wantKeys)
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

func TestRedisDeadLetterQueueListSortedOldestFirst(t *testing.T) {
	slots := &fakeSlotProvider{hashes: make(map[string]map[string]string)}
	dlq, err := NewRedisDeadLetterQueue(slots, "sub_sort", testDLQWritePin)
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	entries := []DeadLetter{
		{ID: "evt_c", Endpoint: "https://a.example/h", EventType: "job.failed", FirstFailedAt: base.Add(2 * time.Minute), LastFailedAt: base.Add(3 * time.Minute)},
		{ID: "evt_b", Endpoint: "https://a.example/h", EventType: "job.failed", FirstFailedAt: base, LastFailedAt: base.Add(time.Minute)},
		{ID: "evt_a", Endpoint: "https://a.example/h", EventType: "job.failed", FirstFailedAt: base, LastFailedAt: base.Add(time.Minute)},
	}
	ctx := context.Background()
	for _, entry := range entries {
		if err := dlq.Put(ctx, entry); err != nil {
			t.Fatal(err)
		}
	}
	gotRedis, err := dlq.List(ctx)
	if err != nil {
		t.Fatal(err)
	}
	wantIDs := []string{"evt_a", "evt_b", "evt_c"}
	if len(gotRedis) != len(wantIDs) {
		t.Fatalf("len(redis)=%d want=%d", len(gotRedis), len(wantIDs))
	}
	for i, want := range wantIDs {
		if gotRedis[i].ID != want {
			t.Fatalf("index %d: redis=%q want=%q", i, gotRedis[i].ID, want)
		}
	}

	client := roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		return nil, errors.New("unexpected request")
	})
	disp, err := NewSubscriptionDispatcherWithClient(client, testSecrets, slots, testDLQWritePin, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	listed, err := disp.ListSubscription(ctx, "sub_sort")
	if err != nil {
		t.Fatalf("ListSubscription: %v", err)
	}
	if len(listed) != len(wantIDs) || listed[0].ID != "evt_a" || listed[1].ID != "evt_b" || listed[2].ID != "evt_c" {
		t.Fatalf("ListSubscription order = %+v, want %v", listed, wantIDs)
	}
	if _, err := disp.ListSubscription(ctx, "bad{sub"); err == nil {
		t.Fatal("expected error for invalid subID in ListSubscription")
	}
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) Do(req *http.Request) (*http.Response, error) { return f(req) }

func TestSubscriptionDispatcherDeliverSuccess(t *testing.T) {
	var gotSig, gotID, gotTS, gotCT, gotUA string
	var gotBody []byte
	d, server, dlq := newTestSubscriptionDispatcher(t, "sub_1", func(w http.ResponseWriter, r *http.Request) {
		gotSig = r.Header.Get("webhook-signature")
		gotID = r.Header.Get("webhook-id")
		gotTS = r.Header.Get("webhook-timestamp")
		gotCT = r.Header.Get("Content-Type")
		gotUA = r.Header.Get("User-Agent")
		gotBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
	})
	res, dlqErr := d.DeliverWithRetries(context.Background(), "sub_1", testDelivery(server), 1)
	if dlqErr != nil || !res.OK || res.Err != nil || res.StatusCode != 200 {
		t.Fatalf("res = %+v dlqErr = %v", res, dlqErr)
	}
	if gotID != "del_test_01" || gotTS == "" || !strings.HasPrefix(gotSig, "v1,") {
		t.Errorf("headers id=%q ts=%q sig=%q", gotID, gotTS, gotSig)
	}
	if gotCT != "application/json" {
		t.Errorf("content-type = %q", gotCT)
	}
	if gotUA != "chefgroep-exec-webhook/9.9.9-test" {
		t.Errorf("UA = %q", gotUA)
	}
	if string(gotBody) != `{"job":"j1","status":"ok"}` {
		t.Errorf("body = %q", gotBody)
	}
	entries, err := dlq.List(context.Background())
	if err != nil || len(entries) != 0 {
		t.Errorf("DLQ populated on success: %v %v", entries, err)
	}
}

func TestSubscriptionDispatcherDeliverFailureClasses(t *testing.T) {
	cases := []struct {
		name      string
		status    int
		wantRetry bool
		wantInDLQ bool
	}{
		{"server error", 500, true, true},
		{"bad gateway", 502, true, true},
		{"too many", 429, true, true},
		{"timeout status", 408, true, true},
		{"redirect", 302, false, false},
		{"not found", 404, false, false},
		{"teapot", 418, false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d, server, dlq := newTestSubscriptionDispatcher(t, "sub_1", func(w http.ResponseWriter, _ *http.Request) {
				if tc.status == 302 {
					w.Header().Set("Location", "/elsewhere")
				}
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte("boom"))
			})
			del := testDelivery(server)
			del.ID = "del_" + tc.name
			res, dlqErr := d.DeliverWithRetries(context.Background(), "sub_1", del, 1)
			if dlqErr != nil {
				t.Fatalf("dlqErr = %v", dlqErr)
			}
			if res.OK {
				t.Fatalf("unexpected OK for %d", tc.status)
			}
			if res.Retryable != tc.wantRetry {
				t.Errorf("retryable = %v; want %v", res.Retryable, tc.wantRetry)
			}
			entries, err := dlq.List(context.Background())
			if err != nil {
				t.Fatalf("dlq.List: %v", err)
			}
			if (len(entries) > 0) != tc.wantInDLQ {
				t.Errorf("dlq len = %d; wantInDLQ %v", len(entries), tc.wantInDLQ)
			}
			if tc.wantInDLQ {
				e := entries[0]
				if e.ID != del.ID || e.StatusCode != tc.status || e.Attempts != 1 || e.SecretRefs == nil {
					t.Errorf("entry = %+v", e)
				}
				if strings.Contains(e.LastError, testSecret) {
					t.Error("DLQ leaked secret material")
				}
			}
		})
	}
}

func TestSubscriptionDispatcherValidationAndResolver(t *testing.T) {
	d, server, _ := newTestSubscriptionDispatcher(t, "sub_1", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(200) })
	del := testDelivery(server)

	bad := del
	bad.Endpoint = "http://" + strings.TrimPrefix(server.URL, "https://") + "/x"
	if res, dlqErr := d.DeliverWithRetries(context.Background(), "sub_1", bad, 1); dlqErr != nil || res.Retryable || !errors.Is(res.Err, ErrInvalidEndpoint) {
		t.Errorf("http endpoint res = %+v dlqErr = %v", res, dlqErr)
	}
	bad = del
	bad.Endpoint = "https://user:pw@example.com/x"
	if res, dlqErr := d.DeliverWithRetries(context.Background(), "sub_1", bad, 1); dlqErr != nil || res.Retryable || !errors.Is(res.Err, ErrInvalidEndpoint) {
		t.Errorf("userinfo endpoint res = %+v dlqErr = %v", res, dlqErr)
	}

	resolveFail, err := NewSubscriptionDispatcherWithClient(d.client, func(context.Context, []string) ([]string, error) {
		return nil, errors.New("vault down")
	}, d.slots, d.writePin, d.now)
	if err != nil {
		t.Fatal(err)
	}
	if res, dlqErr := resolveFail.DeliverWithRetries(context.Background(), "sub_1", del, 1); dlqErr != nil || !res.Retryable || !res.DeadLettered || res.Err == nil {
		t.Errorf("resolver failure res = %+v dlqErr = %v", res, dlqErr)
	}

	badSecret, err := NewSubscriptionDispatcherWithClient(d.client, func(context.Context, []string) ([]string, error) {
		return []string{"!!!bad!!!"}, nil
	}, d.slots, d.writePin, d.now)
	if err != nil {
		t.Fatal(err)
	}
	if res, dlqErr := badSecret.DeliverWithRetries(context.Background(), "sub_1", del, 1); dlqErr != nil || res.Retryable || res.DeadLettered || res.Err == nil {
		t.Errorf("bad secret res = %+v dlqErr = %v", res, dlqErr)
	}

	// Network-level failure (unreachable port) must land in DLQ as retryable.
	dead := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {}))
	deadURL := dead.URL
	dead.Close() // now nothing listens
	del2 := del
	del2.Endpoint = deadURL + "/hook"
	del2.ID = "del_netfail"
	if res, dlqErr := d.DeliverWithRetries(context.Background(), "sub_1", del2, 1); dlqErr != nil || !res.Retryable || !res.DeadLettered || res.Err == nil {
		t.Errorf("network failure res = %+v dlqErr = %v", res, dlqErr)
	}
}

func TestSubscriptionDispatcherReplayMissing(t *testing.T) {
	d, _, _ := newTestSubscriptionDispatcher(t, "sub_1", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	if res := d.ReplaySubscription(context.Background(), "sub_1", "del_missing"); !errors.Is(res.Err, ErrNotFound) {
		t.Errorf("replay of missing entry = %+v; want ErrNotFound", res)
	}
}

func TestSubscriptionDispatcherReplayConcurrentSerialized(t *testing.T) {
	var mu sync.Mutex
	hits := 0
	d, server, dlq := newTestSubscriptionDispatcher(t, "sub_1", func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		hits++
		n := hits
		mu.Unlock()
		if n == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	del := testDelivery(server)
	if res, dlqErr := d.DeliverWithRetries(context.Background(), "sub_1", del, 1); dlqErr != nil || res.OK || !res.Retryable {
		t.Fatalf("deliver = %+v dlqErr = %v", res, dlqErr)
	}
	const n = 8
	results := make([]Result, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			results[i] = d.ReplaySubscription(context.Background(), "sub_1", del.ID)
		}(i)
	}
	wg.Wait()
	mu.Lock()
	total := hits
	mu.Unlock()
	// Initial delivery plus exactly one replay: concurrent replays must be
	// serialized and deduplicated, never multiplied.
	if total != 2 {
		t.Errorf("endpoint hits = %d; want 2", total)
	}
	okCount := 0
	for _, r := range results {
		if r.OK {
			okCount++
		} else if !errors.Is(r.Err, ErrNotFound) {
			t.Errorf("replay result = %+v; want OK or ErrNotFound", r)
		}
	}
	if okCount != 1 {
		t.Errorf("successful replays = %d; want 1", okCount)
	}
	entries, err := dlq.List(context.Background())
	if err != nil || len(entries) != 0 {
		t.Errorf("dlq len = %d err = %v; want 0 after successful replay", len(entries), err)
	}
}

// TestSubscriptionDispatcherBreakerIgnoresBlockedEndpoint pins that a local
// SSRF rejection never opens the circuit: once it did, the dispatcher
// classified the resulting breaker error as retryable and dead-lettered
// deliveries to an endpoint that can never accept them.
func TestSubscriptionDispatcherBreakerIgnoresBlockedEndpoint(t *testing.T) {
	ctx := t.Context()
	slots := &fakeSlotProvider{hashes: make(map[string]map[string]string)}
	d, err := NewSubscriptionDispatcher("1.0.0", SecretResolver(testSecrets), slots, testDLQWritePin, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 7; i++ {
		res, dlqErr := d.DeliverWithRetries(ctx, "sub_1", Delivery{
			ID:         fmt.Sprintf("del_blocked_%02d", i),
			Endpoint:   "https://127.0.0.1/hook",
			EventType:  "job.created",
			Payload:    []byte(`{"job":"j1"}`),
			SecretRefs: []string{"sec_01"},
		}, 1)
		if dlqErr != nil {
			t.Fatalf("delivery %d: dlqErr = %v", i, dlqErr)
		}
		if !errors.Is(res.Err, ErrBlockedAddress) {
			t.Fatalf("delivery %d: err = %v; want ErrBlockedAddress", i, res.Err)
		}
		if res.Retryable {
			t.Fatalf("delivery %d: blocked endpoint reported retryable", i)
		}
	}
	depth, err := DeadLetterDepth(ctx, slots, "sub_1")
	if err != nil {
		t.Fatal(err)
	}
	if depth != 0 {
		t.Fatalf("dead letters = %d; want 0 for a permanently blocked endpoint", depth)
	}
}

// TestSubscriptionDispatcherBreakerFailsFastForFailingReceiver proves the
// breaker is wired into the delivery path after the SSRF transport replaces
// the default one.
func TestSubscriptionDispatcherBreakerFailsFastForFailingReceiver(t *testing.T) {
	breaker, err := httpclient.NewBreaker(httpclient.BreakerConfig{
		FailureThreshold: 2,
		OpenDuration:     10 * time.Second,
		MaxOpenDuration:  40 * time.Second,
		HalfOpenProbes:   1,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	d, server, dlq, hits := newTestSubscriptionDispatcherWithBreaker(t, "sub_1", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}, breaker)
	for i := 0; i < 2; i++ {
		res, dlqErr := d.DeliverWithRetries(ctx, "sub_1", testDelivery(server), 1)
		if dlqErr != nil || res.OK || !res.Retryable {
			t.Fatalf("delivery %d: ok=%v retryable=%v dlqErr=%v; want a retryable failure", i, res.OK, res.Retryable, dlqErr)
		}
	}
	res, dlqErr := d.DeliverWithRetries(ctx, "sub_1", testDelivery(server), 1)
	if dlqErr != nil {
		t.Fatalf("dlqErr = %v", dlqErr)
	}
	if !errors.Is(res.Err, httpclient.ErrCircuitOpen) {
		t.Fatalf("err = %v; want ErrCircuitOpen", res.Err)
	}
	if !res.Retryable {
		t.Error("open-circuit delivery must stay retryable so it can be replayed")
	}
	if got := atomic.LoadInt32(hits); got != 2 {
		t.Errorf("receiver hits = %d; want 2 (fail fast)", got)
	}
	items, err := dlq.List(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 1 {
		t.Fatalf("dead letters = %d; want one record for the repeated delivery id", len(items))
	}
	if !strings.Contains(items[0].LastError, "circuit breaker open") {
		t.Errorf("last error = %q; want the fail-fast attempt recorded", items[0].LastError)
	}
}

func TestRedisDeadLetterQueueIndexedPaginationAndTieBreaks(t *testing.T) {
	slots := &fakeSlotProvider{hashes: make(map[string]map[string]string)}
	dlq, err := newRedisDeadLetterQueue(slots, "sub_idx", testDLQWritePin)
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	entries := []DeadLetter{
		{ID: "evt_d", FirstFailedAt: base.Add(time.Second), LastFailedAt: base.Add(2 * time.Second)},
		{ID: "evt_b", FirstFailedAt: base, LastFailedAt: base.Add(time.Second)},
		{ID: "evt_c", FirstFailedAt: base.Add(500 * time.Nanosecond), LastFailedAt: base.Add(time.Second)},
		{ID: "evt_a", FirstFailedAt: base, LastFailedAt: base.Add(time.Second)},
	}
	ctx := context.Background()
	for _, entry := range entries {
		if err := dlq.Put(ctx, entry); err != nil {
			t.Fatal(err)
		}
	}
	// Overwriting evt_d with an earlier timestamp must remove its old ZSET member.
	if err := dlq.Put(ctx, DeadLetter{ID: "evt_d", FirstFailedAt: base.Add(-time.Second), LastFailedAt: base}); err != nil {
		t.Fatal(err)
	}
	if got := len(slots.zsets["{dlq:sub_idx}:idx"]); got != 4 {
		t.Fatalf("index cardinality after overwrite = %d, want 4", got)
	}

	var gotIDs []string
	var cursor *DeadLetterCursor
	for {
		page, err := dlq.ListPage(ctx, cursor, 2)
		if err != nil {
			t.Fatalf("ListPage: %v", err)
		}
		if page.TotalDepth != 4 {
			t.Fatalf("TotalDepth=%d, want 4", page.TotalDepth)
		}
		for _, item := range page.Items {
			gotIDs = append(gotIDs, item.ID)
		}
		if !page.HasMore {
			break
		}
		last := page.Items[len(page.Items)-1]
		cursor = &DeadLetterCursor{FirstFailedAt: last.FirstFailedAt, ID: last.ID}
	}
	wantIDs := []string{"evt_d", "evt_a", "evt_b", "evt_c"}
	if !slices.Equal(gotIDs, wantIDs) {
		t.Fatalf("indexed pagination order=%v, want %v", gotIDs, wantIDs)
	}
}

func TestRedisDeadLetterQueueListPageStaleMembersAndLegacyFallback(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

	// Stale ZSET members whose hash fields were concurrently deleted are skipped.
	slots := &fakeSlotProvider{hashes: make(map[string]map[string]string)}
	dlq, err := newRedisDeadLetterQueue(slots, "sub_stale", testDLQWritePin)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 5 {
		if err := dlq.Put(ctx, DeadLetter{
			ID:            fmt.Sprintf("evt_%02d", i),
			FirstFailedAt: base.Add(time.Duration(i) * time.Second),
		}); err != nil {
			t.Fatal(err)
		}
	}
	// Simulate concurrent hash deletion leaving stale index entries for evt_01 and evt_02.
	delete(slots.hashes["{dlq:sub_stale}"], "evt_01")
	delete(slots.hashes["{dlq:sub_stale}"], "evt_02")

	page1, err := dlq.ListPage(ctx, nil, 2)
	if err != nil {
		t.Fatalf("ListPage with stale members: %v", err)
	}
	if page1.TotalDepth != 3 || !page1.HasMore || len(page1.Items) != 2 || page1.Items[0].ID != "evt_00" || page1.Items[1].ID != "evt_03" {
		t.Fatalf("page1=%+v, want [evt_00 evt_03] HasMore=true TotalDepth=3", page1)
	}
	page2, err := dlq.ListPage(ctx, &DeadLetterCursor{FirstFailedAt: page1.Items[1].FirstFailedAt, ID: page1.Items[1].ID}, 2)
	if err != nil {
		t.Fatalf("page2: %v", err)
	}
	if page2.HasMore || len(page2.Items) != 1 || page2.Items[0].ID != "evt_04" {
		t.Fatalf("page2=%+v, want [evt_04] HasMore=false", page2)
	}

	// Legacy fallback: hash exists with entries, but {dlq:<subId>}:idx does not exist.
	legacySlots := &fakeSlotProvider{hashes: make(map[string]map[string]string)}
	legacyDLQ, err := newRedisDeadLetterQueue(legacySlots, "sub_legacy", testDLQWritePin)
	if err != nil {
		t.Fatal(err)
	}
	legacySlots.hashes["{dlq:sub_legacy}"] = make(map[string]string)
	for _, entry := range []DeadLetter{
		{ID: "evt_b", FirstFailedAt: base.Add(time.Second)},
		{ID: "evt_a", FirstFailedAt: base},
		{ID: "evt_c", FirstFailedAt: base.Add(2 * time.Second)},
	} {
		raw, err := json.Marshal(entry)
		if err != nil {
			t.Fatal(err)
		}
		legacySlots.hashes["{dlq:sub_legacy}"][entry.ID] = string(raw)
	}
	lp1, err := legacyDLQ.ListPage(ctx, nil, 2)
	if err != nil {
		t.Fatalf("legacy page1: %v", err)
	}
	if lp1.TotalDepth != 3 || !lp1.HasMore || len(lp1.Items) != 2 || lp1.Items[0].ID != "evt_a" || lp1.Items[1].ID != "evt_b" {
		t.Fatalf("legacy page1=%+v", lp1)
	}
	lp2, err := legacyDLQ.ListPage(ctx, &DeadLetterCursor{FirstFailedAt: lp1.Items[1].FirstFailedAt, ID: lp1.Items[1].ID}, 2)
	if err != nil {
		t.Fatalf("legacy page2: %v", err)
	}
	if lp2.TotalDepth != 3 || lp2.HasMore || len(lp2.Items) != 1 || lp2.Items[0].ID != "evt_c" {
		t.Fatalf("legacy page2=%+v", lp2)
	}
}

func TestListSubscriptionPageBoundedCommandsZeroHVals(t *testing.T) {
	slots := &fakeSlotProvider{hashes: make(map[string]map[string]string)}
	dlq, err := newRedisDeadLetterQueue(slots, "sub_bounded", testDLQWritePin)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	for i := range 50 {
		if err := dlq.Put(ctx, DeadLetter{
			ID:            fmt.Sprintf("evt_%03d", i),
			Endpoint:      "https://hook.example/events",
			EventType:     "job.failed",
			Payload:       bytes.Repeat([]byte("x"), 256),
			FirstFailedAt: base.Add(time.Duration(i) * time.Millisecond),
		}); err != nil {
			t.Fatal(err)
		}
	}
	client := roundTripperFunc(func(*http.Request) (*http.Response, error) {
		return nil, errors.New("unexpected request")
	})
	disp, err := NewSubscriptionDispatcherWithClient(client, testSecrets, slots, testDLQWritePin, time.Now)
	if err != nil {
		t.Fatal(err)
	}

	page, err := disp.ListSubscriptionPage(ctx, "sub_bounded", nil, 20)
	if err != nil {
		t.Fatalf("ListSubscriptionPage: %v", err)
	}
	if page.TotalDepth != 50 || len(page.Items) != 20 || !page.HasMore {
		t.Fatalf("page=%+v", page)
	}
	if got := atomic.LoadInt64(&slots.hvalsCalls); got != 0 {
		t.Fatalf("HVALS calls=%d, want 0 on indexed queue", got)
	}
	if got := atomic.LoadInt64(&slots.hlenCalls); got != 1 {
		t.Fatalf("HLEN calls=%d, want 1", got)
	}
	if got := atomic.LoadInt64(&slots.zrangeCalls); got != 1 {
		t.Fatalf("ZRANGE calls=%d, want 1", got)
	}
	if got := atomic.LoadInt64(&slots.hmgetCalls); got != 1 {
		t.Fatalf("HMGET calls=%d, want 1", got)
	}
	if _, err := disp.ListSubscriptionPage(ctx, "sub_bounded", nil, 0); err == nil {
		t.Fatal("expected error for non-positive limit")
	}
}

func seedLegacyDLQHash(t *testing.T, slots *fakeSlotProvider, subID string, entries []DeadLetter) {
	t.Helper()
	key, err := redisstore.DeadLetterKey(subID)
	if err != nil {
		t.Fatal(err)
	}
	if slots.hashes == nil {
		slots.hashes = make(map[string]map[string]string)
	}
	slots.hashes[key] = make(map[string]string, len(entries))
	for _, entry := range entries {
		raw, err := json.Marshal(entry)
		if err != nil {
			t.Fatal(err)
		}
		slots.hashes[key][entry.ID] = string(raw)
	}
}

func collectAllDeadLetterIDs(t *testing.T, dlq *redisDeadLetterQueue, pageSize, wantTotal int) []string {
	t.Helper()
	ctx := context.Background()
	var gotIDs []string
	var cursor *DeadLetterCursor
	for {
		page, err := dlq.ListPage(ctx, cursor, pageSize)
		if err != nil {
			t.Fatalf("ListPage: %v", err)
		}
		if page.TotalDepth != wantTotal {
			t.Fatalf("TotalDepth=%d, want %d", page.TotalDepth, wantTotal)
		}
		for _, item := range page.Items {
			gotIDs = append(gotIDs, item.ID)
		}
		if !page.HasMore {
			break
		}
		last := page.Items[len(page.Items)-1]
		cursor = &DeadLetterCursor{FirstFailedAt: last.FirstFailedAt, ID: last.ID}
	}
	return gotIDs
}

func TestRedisDeadLetterQueueLegacyHashPutAndLazyBackfill(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

	slots := &fakeSlotProvider{hashes: make(map[string]map[string]string)}
	dlq, err := newRedisDeadLetterQueue(slots, "sub_upgrade", testDLQWritePin)
	if err != nil {
		t.Fatal(err)
	}
	// Seed N=3 pre-existing legacy hash entries with no ZSET and no readiness marker.
	seedLegacyDLQHash(t, slots, "sub_upgrade", []DeadLetter{
		{ID: "evt_02", FirstFailedAt: base.Add(2 * time.Second)},
		{ID: "evt_00", FirstFailedAt: base},
		{ID: "evt_01", FirstFailedAt: base.Add(time.Second)},
	})

	// One post-upgrade Put adds evt_03 to hash and ZSET without setting the readiness marker.
	if err := dlq.Put(ctx, DeadLetter{ID: "evt_03", FirstFailedAt: base.Add(3 * time.Second)}); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if len(slots.hashes["{dlq:sub_upgrade}:idx:ready"]) != 0 {
		t.Fatalf("Put on non-empty legacy hash must not set readiness marker")
	}

	// First full pagination pass triggers one lazy backfill under WAITAOF and returns all N+1 entries oldest-first.
	gotIDs := collectAllDeadLetterIDs(t, dlq, 2, 4)
	wantIDs := []string{"evt_00", "evt_01", "evt_02", "evt_03"}
	if !slices.Equal(gotIDs, wantIDs) {
		t.Fatalf("first pagination order=%v, want %v", gotIDs, wantIDs)
	}
	if len(slots.hashes["{dlq:sub_upgrade}:idx:ready"]) == 0 {
		t.Fatalf("readiness marker was not set after lazy backfill")
	}
	if got := atomic.LoadInt64(&slots.hvalsCalls); got != 1 {
		t.Fatalf("HVALS calls after first pagination=%d, want 1 (single backfill)", got)
	}
	var backfillRuns int
	for _, run := range slots.runs {
		if run.script == redisstore.ControlWebhookDLQBackfill.Name {
			backfillRuns++
			if run.pin != testDLQWritePin || !run.pin.Required() {
				t.Fatalf("backfill pin=%+v, want required pin %+v", run.pin, testDLQWritePin)
			}
		}
	}
	if backfillRuns != 1 {
		t.Fatalf("backfill runs=%d, want 1", backfillRuns)
	}

	// Subsequent paged reads use listIndexedPage with zero HVALS calls.
	atomic.StoreInt64(&slots.hvalsCalls, 0)
	gotIDs2 := collectAllDeadLetterIDs(t, dlq, 2, 4)
	if !slices.Equal(gotIDs2, wantIDs) {
		t.Fatalf("second pagination order=%v, want %v", gotIDs2, wantIDs)
	}
	if got := atomic.LoadInt64(&slots.hvalsCalls); got != 0 {
		t.Fatalf("HVALS calls on ready queue=%d, want 0", got)
	}
}

func TestRedisDeadLetterQueueSelfHealsPartialIndex(t *testing.T) {
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

	slots := &fakeSlotProvider{hashes: make(map[string]map[string]string)}
	dlq, err := newRedisDeadLetterQueue(slots, "sub_partial", testDLQWritePin)
	if err != nil {
		t.Fatal(err)
	}
	// Simulate pre-existing partial-index corruption: 4 hash entries, only evt_03 in ZSET, no readiness marker.
	seedLegacyDLQHash(t, slots, "sub_partial", []DeadLetter{
		{ID: "evt_00", FirstFailedAt: base},
		{ID: "evt_01", FirstFailedAt: base.Add(time.Second)},
		{ID: "evt_02", FirstFailedAt: base.Add(2 * time.Second)},
		{ID: "evt_03", FirstFailedAt: base.Add(3 * time.Second)},
	})
	slots.ensureZSet("{dlq:sub_partial}:idx")[formatDeadLetterIndexMember(base.Add(3*time.Second), "evt_03")] = struct{}{}

	gotIDs := collectAllDeadLetterIDs(t, dlq, 2, 4)
	wantIDs := []string{"evt_00", "evt_01", "evt_02", "evt_03"}
	if !slices.Equal(gotIDs, wantIDs) {
		t.Fatalf("self-healed pagination order=%v, want %v", gotIDs, wantIDs)
	}
	if len(slots.hashes["{dlq:sub_partial}:idx:ready"]) == 0 {
		t.Fatalf("readiness marker was not set after self-healing partial index")
	}

	atomic.StoreInt64(&slots.hvalsCalls, 0)
	gotIDs2 := collectAllDeadLetterIDs(t, dlq, 2, 4)
	if !slices.Equal(gotIDs2, wantIDs) {
		t.Fatalf("post-heal pagination order=%v, want %v", gotIDs2, wantIDs)
	}
	if got := atomic.LoadInt64(&slots.hvalsCalls); got != 0 {
		t.Fatalf("HVALS calls after self-heal=%d, want 0", got)
	}
}

func TestRedisDeadLetterQueueBackfillFailureFallsBackToLegacy(t *testing.T) {
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

	slots := &fakeSlotProvider{
		hashes:      make(map[string]map[string]string),
		backfillErr: errors.New("waitaof timeout"),
	}
	dlq, err := newRedisDeadLetterQueue(slots, "sub_fallback", testDLQWritePin)
	if err != nil {
		t.Fatal(err)
	}
	seedLegacyDLQHash(t, slots, "sub_fallback", []DeadLetter{
		{ID: "evt_02", FirstFailedAt: base.Add(2 * time.Second)},
		{ID: "evt_00", FirstFailedAt: base},
		{ID: "evt_01", FirstFailedAt: base.Add(time.Second)},
	})

	// Even when backfill write fails, ListPage returns complete oldest-first pages without setting readiness.
	gotIDs := collectAllDeadLetterIDs(t, dlq, 2, 3)
	wantIDs := []string{"evt_00", "evt_01", "evt_02"}
	if !slices.Equal(gotIDs, wantIDs) {
		t.Fatalf("fallback pagination order=%v, want %v", gotIDs, wantIDs)
	}
	if len(slots.hashes["{dlq:sub_fallback}:idx:ready"]) != 0 {
		t.Fatalf("readiness marker must remain unset when backfill fails")
	}
}

func TestRedisDeadLetterQueueDeleteFinalEntryClearsReadinessMarker(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

	slots := &fakeSlotProvider{hashes: make(map[string]map[string]string)}
	dlq, err := newRedisDeadLetterQueue(slots, "sub_cleanup", testDLQWritePin)
	if err != nil {
		t.Fatal(err)
	}
	if err := dlq.Put(ctx, DeadLetter{ID: "evt_00", FirstFailedAt: base}); err != nil {
		t.Fatal(err)
	}
	if err := dlq.Put(ctx, DeadLetter{ID: "evt_01", FirstFailedAt: base.Add(time.Second)}); err != nil {
		t.Fatal(err)
	}
	if len(slots.hashes["{dlq:sub_cleanup}:idx:ready"]) == 0 {
		t.Fatalf("new subscription first Put must set readiness marker")
	}
	// Deleting non-final entry keeps readiness marker.
	if err := dlq.Delete(ctx, "evt_00"); err != nil {
		t.Fatal(err)
	}
	if len(slots.hashes["{dlq:sub_cleanup}:idx:ready"]) == 0 {
		t.Fatalf("deleting non-final entry must preserve readiness marker")
	}
	// Deleting final entry clears readiness marker.
	if err := dlq.Delete(ctx, "evt_01"); err != nil {
		t.Fatal(err)
	}
	if len(slots.hashes["{dlq:sub_cleanup}:idx:ready"]) != 0 {
		t.Fatalf("deleting final entry must clear readiness marker")
	}
}

func BenchmarkDeadLetterListPageVsList(b *testing.B) {
	const (
		entryCount = 2000
		pageLimit  = 20
	)
	slots := &fakeSlotProvider{hashes: make(map[string]map[string]string)}
	dlq, err := newRedisDeadLetterQueue(slots, "sub_bench", testDLQWritePin)
	if err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	payload := bytes.Repeat([]byte("a"), 1024)
	for i := range entryCount {
		if err := dlq.Put(ctx, DeadLetter{
			ID:            fmt.Sprintf("evt_%04d", i),
			Endpoint:      "https://hook.example/events",
			EventType:     "job.failed",
			Payload:       payload,
			StatusCode:    503,
			LastError:     "503 unavailable",
			Attempts:      3,
			FirstFailedAt: base.Add(time.Duration(i) * time.Millisecond),
			LastFailedAt:  base.Add(time.Duration(i)*time.Millisecond + time.Second),
		}); err != nil {
			b.Fatal(err)
		}
	}

	b.Run("IndexedListPage_2000x20", func(b *testing.B) {
		atomic.StoreInt64(&slots.bytesRead, 0)
		b.ResetTimer()
		for b.Loop() {
			var cursor *DeadLetterCursor
			for {
				page, err := dlq.ListPage(ctx, cursor, pageLimit)
				if err != nil {
					b.Fatal(err)
				}
				if !page.HasMore {
					break
				}
				last := page.Items[len(page.Items)-1]
				cursor = &DeadLetterCursor{FirstFailedAt: last.FirstFailedAt, ID: last.ID}
			}
		}
		b.ReportMetric(float64(atomic.LoadInt64(&slots.bytesRead))/float64(b.N), "valkey-bytes/op")
	})

	b.Run("LegacyFullList_2000x20", func(b *testing.B) {
		atomic.StoreInt64(&slots.bytesRead, 0)
		b.ResetTimer()
		for b.Loop() {
			for pageIdx := 0; pageIdx < entryCount/pageLimit; pageIdx++ {
				if _, err := dlq.List(ctx); err != nil {
					b.Fatal(err)
				}
			}
		}
		b.ReportMetric(float64(atomic.LoadInt64(&slots.bytesRead))/float64(b.N), "valkey-bytes/op")
	})
}
