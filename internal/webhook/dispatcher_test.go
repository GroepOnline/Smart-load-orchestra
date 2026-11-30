package webhook

import (
	"context"
	"crypto/x509"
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

	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
)

func testSecrets(_ context.Context, refs []string) ([]string, error) {
	return []string{testSecret, testSecret2}, nil
}

func newTestDispatcher(t *testing.T, handler http.HandlerFunc) (*Dispatcher, *httptest.Server, *memoryDeadLetterQueue) {
	t.Helper()
	d, server, dlq, _ := newTestDispatcherWithBreaker(t, handler, nil)
	return d, server, dlq
}

// newTestDispatcherWithBreaker mirrors NewDispatcher's transport chain so a
// test can prove the breaker survives the SSRF transport replacement. A nil
// breaker keeps the plain SSRF transport used by the older tests.
func newTestDispatcherWithBreaker(t *testing.T, handler http.HandlerFunc, breaker *httpclient.Breaker) (*Dispatcher, *httptest.Server, *memoryDeadLetterQueue, *int32) {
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
	dlq := &memoryDeadLetterQueue{items: make(map[string]DeadLetter)}
	d := &Dispatcher{
		client: &http.Client{
			Transport: rt,
			Timeout:   5 * time.Second,
			CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		resolve: testSecrets,
		dlq:     dlq,
		now:     time.Now,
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

func TestNewDispatcherValidation(t *testing.T) {
	resolve := SecretResolver(testSecrets)
	dlq := NewMemoryDeadLetterQueue()
	if _, err := NewDispatcher("1.0.0", resolve, dlq, 0); err == nil {
		t.Error("zero timeout accepted")
	}
	if _, err := NewDispatcher("1.0.0", nil, dlq, time.Second); err == nil {
		t.Error("nil resolver accepted")
	}
	if _, err := NewDispatcher("1.0.0", resolve, nil, time.Second); err == nil {
		t.Error("nil dlq accepted")
	}
	if _, err := NewDispatcher("bad version\n", resolve, dlq, time.Second); err == nil {
		t.Error("invalid version accepted")
	}
	d, err := NewDispatcher("1.0.0", resolve, dlq, time.Second)
	if err != nil {
		t.Fatalf("NewDispatcher: %v", err)
	}
	if d.now == nil {
		t.Error("clock not initialized")
	}
}

func TestDeliverSuccess(t *testing.T) {
	var gotSig, gotID, gotTS, gotCT, gotUA string
	var gotBody []byte
	d, server, dlq := newTestDispatcher(t, func(w http.ResponseWriter, r *http.Request) {
		gotSig = r.Header.Get("webhook-signature")
		gotID = r.Header.Get("webhook-id")
		gotTS = r.Header.Get("webhook-timestamp")
		gotCT = r.Header.Get("Content-Type")
		gotUA = r.Header.Get("User-Agent")
		gotBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
	})
	res := d.Deliver(context.Background(), testDelivery(server))
	if !res.OK || res.Err != nil || res.StatusCode != 200 {
		t.Fatalf("res = %+v", res)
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
	entries, _ := dlq.List(context.Background())
	if len(entries) != 0 {
		t.Error("DLQ populated on success")
	}
}

func TestDeliverFailureClasses(t *testing.T) {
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
			d, server, dlq := newTestDispatcher(t, func(w http.ResponseWriter, r *http.Request) {
				if tc.status == 302 {
					w.Header().Set("Location", "/elsewhere")
				}
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte("boom"))
			})
			del := testDelivery(server)
			del.ID = "del_" + tc.name
			res := d.Deliver(context.Background(), del)
			if res.OK {
				t.Fatalf("unexpected OK for %d", tc.status)
			}
			if res.Retryable != tc.wantRetry {
				t.Errorf("retryable = %v; want %v", res.Retryable, tc.wantRetry)
			}
			entries, _ := dlq.List(context.Background())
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

func TestDeliverValidationAndResolver(t *testing.T) {
	d, server, _ := newTestDispatcher(t, func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) })
	del := testDelivery(server)

	bad := del
	bad.Endpoint = "http://" + strings.TrimPrefix(server.URL, "https://") + "/x"
	if res := d.Deliver(context.Background(), bad); res.Retryable || !errors.Is(res.Err, ErrInvalidEndpoint) {
		t.Errorf("http endpoint res = %+v", res)
	}
	bad = del
	bad.Endpoint = "https://user:pw@example.com/x"
	if res := d.Deliver(context.Background(), bad); res.Retryable || !errors.Is(res.Err, ErrInvalidEndpoint) {
		t.Errorf("userinfo endpoint res = %+v", res)
	}

	resolveFail := &Dispatcher{client: d.client, resolve: func(context.Context, []string) ([]string, error) {
		return nil, errors.New("vault down")
	}, dlq: d.dlq, now: d.now}
	if res := resolveFail.Deliver(context.Background(), del); !res.Retryable || res.Err == nil {
		t.Errorf("resolver failure res = %+v", res)
	}

	badSecret := &Dispatcher{client: d.client, resolve: func(context.Context, []string) ([]string, error) {
		return []string{"!!!bad!!!"}, nil
	}, dlq: d.dlq, now: d.now}
	if res := badSecret.Deliver(context.Background(), del); res.Retryable || res.Err == nil {
		t.Errorf("bad secret res = %+v", res)
	}

	// Network-level failure (unreachable port) must land in DLQ as retryable.
	dead := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	deadURL := dead.URL
	dead.Close() // now nothing listens
	del2 := del
	del2.Endpoint = deadURL + "/hook"
	del2.ID = "del_netfail"
	if res := d.Deliver(context.Background(), del2); !res.Retryable || res.Err == nil {
		t.Errorf("network failure res = %+v", res)
	}
}

func TestReplayLifecycle(t *testing.T) {
	attempts := 0
	var mu sync.Mutex
	d, server, dlq := newTestDispatcher(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		attempts++
		mu.Unlock()
		if attempts == 1 {
			w.WriteHeader(500)
			return
		}
		w.WriteHeader(200)
	})
	del := testDelivery(server)
	res := d.Deliver(context.Background(), del)
	if res.OK || !res.Retryable {
		t.Fatalf("first deliver = %+v", res)
	}
	entries, _ := dlq.List(context.Background())
	if len(entries) != 1 {
		t.Fatalf("dlq len = %d", len(entries))
	}

	// Replay succeeds -> entry removed, fresh signature sent.
	res = d.Replay(context.Background(), del.ID)
	if !res.OK {
		t.Fatalf("replay = %+v", res)
	}
	entries, _ = dlq.List(context.Background())
	if len(entries) != 0 {
		t.Error("entry not deleted after successful replay")
	}
	mu.Lock()
	if attempts != 2 {
		t.Errorf("attempts = %d; want 2", attempts)
	}
	mu.Unlock()

	// Replay of unknown ID errors.
	if res := d.Replay(context.Background(), "del_missing"); res.Err == nil {
		t.Error("replay of missing entry succeeded")
	}
}

func TestReplayConcurrentSerialized(t *testing.T) {
	var mu sync.Mutex
	hits := 0
	d, server, dlq := newTestDispatcher(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		hits++
		mu.Unlock()
		if hits == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	del := testDelivery(server)
	if res := d.Deliver(context.Background(), del); res.OK || !res.Retryable {
		t.Fatalf("deliver = %+v", res)
	}
	const n = 8
	results := make([]Result, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			results[i] = d.Replay(context.Background(), del.ID)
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
	entries, _ := dlq.List(context.Background())
	if len(entries) != 0 {
		t.Errorf("dlq len = %d; want 0 after successful replay", len(entries))
	}
}

func TestReplayFailureIncrementsAttempts(t *testing.T) {
	d, server, dlq := newTestDispatcher(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(503)
	})
	del := testDelivery(server)
	d.Deliver(context.Background(), del)
	res := d.Replay(context.Background(), del.ID)
	if res.OK || !res.Retryable {
		t.Fatalf("replay = %+v", res)
	}
	e, err := dlq.Get(context.Background(), del.ID)
	if err != nil {
		t.Fatal(err)
	}
	if e.Attempts != 2 {
		t.Errorf("attempts = %d; want 2", e.Attempts)
	}
	if e.StatusCode != 503 {
		t.Errorf("status = %d", e.StatusCode)
	}
}

func TestMemoryDeadLetterQueue(t *testing.T) {
	q := NewMemoryDeadLetterQueue()
	ctx := context.Background()
	d := DeadLetter{ID: "a", Payload: []byte("p"), SecretRefs: []string{"s"}, FirstFailedAt: time.Now()}
	if err := q.Put(ctx, d); err != nil {
		t.Fatal(err)
	}
	got, err := q.Get(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	// Mutating returned slices must not corrupt stored state.
	got.Payload[0] = 'X'
	got.SecretRefs[0] = "evil"
	again, _ := q.Get(ctx, "a")
	if string(again.Payload) != "p" || again.SecretRefs[0] != "s" {
		t.Error("store not isolated from caller mutation")
	}
	if _, err := q.Get(ctx, "missing"); !errors.Is(err, ErrNotFound) {
		t.Errorf("get missing err = %v", err)
	}
	list, err := q.List(ctx)
	if err != nil || len(list) != 1 {
		t.Fatalf("list = %v, %v", list, err)
	}
	if err := q.Delete(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if err := q.Delete(ctx, "a"); err != nil {
		t.Error("delete not idempotent")
	}
	if _, err := q.Get(ctx, "a"); !errors.Is(err, ErrNotFound) {
		t.Error("entry still present after delete")
	}
}

func TestMemoryDeadLetterQueueConcurrent(t *testing.T) {
	q := &memoryDeadLetterQueue{items: make(map[string]DeadLetter)}
	ctx := context.Background()
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			id := string(rune('a' + i))
			_ = q.Put(ctx, DeadLetter{ID: id, Payload: []byte(id)})
			_, _ = q.Get(ctx, id)
			_, _ = q.List(ctx)
			_ = q.Delete(ctx, id)
		}(i)
	}
	wg.Wait()
}

// TestDispatcherBreakerIgnoresBlockedEndpoint pins that a local SSRF rejection
// never opens the circuit: once it did, the dispatcher classified the resulting
// breaker error as retryable and dead-lettered deliveries to an endpoint that
// can never accept them.
func TestDispatcherBreakerIgnoresBlockedEndpoint(t *testing.T) {
	ctx := t.Context()
	dlq := NewMemoryDeadLetterQueue()
	d, err := NewDispatcher("1.0.0", SecretResolver(testSecrets), dlq, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 7; i++ {
		res := d.Deliver(ctx, Delivery{
			ID:         fmt.Sprintf("del_blocked_%02d", i),
			Endpoint:   "https://127.0.0.1/hook",
			EventType:  "job.created",
			Payload:    []byte(`{"job":"j1"}`),
			SecretRefs: []string{"sec_01"},
		})
		if !errors.Is(res.Err, ErrBlockedAddress) {
			t.Fatalf("delivery %d: err = %v; want ErrBlockedAddress", i, res.Err)
		}
		if res.Retryable {
			t.Fatalf("delivery %d: blocked endpoint reported retryable", i)
		}
	}
	items, err := dlq.List(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 0 {
		t.Fatalf("dead letters = %d; want 0 for a permanently blocked endpoint", len(items))
	}
}

// TestDispatcherBreakerFailsFastForFailingReceiver proves the breaker is wired
// into the delivery path after the SSRF transport replaces the default one.
func TestDispatcherBreakerFailsFastForFailingReceiver(t *testing.T) {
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
	d, server, dlq, hits := newTestDispatcherWithBreaker(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}, breaker)
	for i := 0; i < 2; i++ {
		res := d.Deliver(ctx, testDelivery(server))
		if res.OK || !res.Retryable {
			t.Fatalf("delivery %d: ok=%v retryable=%v; want a retryable failure", i, res.OK, res.Retryable)
		}
	}
	res := d.Deliver(ctx, testDelivery(server))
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
