package webhook

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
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
	mu     sync.RWMutex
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
	p.mu.Lock()
	defer p.mu.Unlock()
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
	c.provider.mu.RLock()
	val, ok := c.provider.hashes[key][field]
	c.provider.mu.RUnlock()
	if !ok {
		cmd.SetErr(redis.Nil)
		return cmd
	}
	cmd.SetVal(val)
	return cmd
}

func (c *fakeHashCmdable) HVals(_ context.Context, key string) *redis.StringSliceCmd {
	cmd := redis.NewStringSliceCmd(context.Background())
	c.provider.mu.RLock()
	out := make([]string, 0, len(c.provider.hashes[key]))
	for _, v := range c.provider.hashes[key] {
		out = append(out, v)
	}
	c.provider.mu.RUnlock()
	cmd.SetVal(out)
	return cmd
}

func (c *fakeHashCmdable) HLen(_ context.Context, key string) *redis.IntCmd {
	cmd := redis.NewIntCmd(context.Background())
	c.provider.mu.RLock()
	n := int64(len(c.provider.hashes[key]))
	c.provider.mu.RUnlock()
	cmd.SetVal(n)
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
