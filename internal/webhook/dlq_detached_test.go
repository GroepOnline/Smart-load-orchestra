package webhook

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type ctxAwareSlotProvider struct {
	*fakeSlotProvider
	mu             sync.Mutex
	seenCtxErr     error
	seenHasTimeout bool
	seenRemaining  time.Duration
}

func (p *ctxAwareSlotProvider) Run(ctx context.Context, script *redisstore.Script, keys []string, args []any, pin redisstore.Pin) (any, error) {
	p.mu.Lock()
	p.seenCtxErr = ctx.Err()
	if deadline, ok := ctx.Deadline(); ok {
		p.seenHasTimeout = true
		p.seenRemaining = time.Until(deadline)
	}
	p.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return p.fakeSlotProvider.Run(ctx, script, keys, args, pin)
}

func TestDeliverWithRetriesDetachesDLQWriteOnCanceledContext(t *testing.T) {
	now := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)

	t.Run("canceled during HTTP attempt still persists DLQ", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			cancel()
			w.WriteHeader(http.StatusServiceUnavailable)
		}))
		t.Cleanup(srv.Close)

		slots := &ctxAwareSlotProvider{
			fakeSlotProvider: &fakeSlotProvider{hashes: make(map[string]map[string]string)},
		}
		d, err := NewSubscriptionDispatcherWithClient(
			srv.Client(),
			testSecrets,
			slots,
			testDLQWritePin,
			func() time.Time { return now },
			WithRetryPolicy(RetryPolicy{
				InitialBackoff: 50 * time.Millisecond,
				MaxBackoff:     200 * time.Millisecond,
				MaxRetryAfter:  500 * time.Millisecond,
			}),
		)
		if err != nil {
			t.Fatalf("NewSubscriptionDispatcherWithClient: %v", err)
		}

		res, dlqErr := d.DeliverWithRetries(ctx, "sub_canceled_attempt", Delivery{
			ID:         "evt_canceled_1",
			Endpoint:   srv.URL + "/hook",
			EventType:  "spoor.device.new",
			Payload:    []byte(`{"source":"spoor"}`),
			SecretRefs: []string{"sec_primary"},
		}, 3)
		if dlqErr != nil {
			t.Fatalf("expected detached DLQ write to succeed, got dlqErr=%v", dlqErr)
		}
		if !res.DeadLettered {
			t.Fatalf("expected DeadLettered=true, got %+v", res)
		}
		slots.mu.Lock()
		seenErr := slots.seenCtxErr
		hasTimeout := slots.seenHasTimeout
		rem := slots.seenRemaining
		slots.mu.Unlock()
		if seenErr != nil {
			t.Fatalf("DLQ write saw canceled context: %v", seenErr)
		}
		if !hasTimeout || rem <= 0 || rem > 2*testDLQWritePin.Timeout+time.Second {
			t.Fatalf("expected bounded detached timeout around %s, got hasTimeout=%v rem=%s", 2*testDLQWritePin.Timeout, hasTimeout, rem)
		}
		items, err := d.ListSubscription(context.Background(), "sub_canceled_attempt")
		if err != nil {
			t.Fatalf("ListSubscription: %v", err)
		}
		if len(items) != 1 || items[0].ID != "evt_canceled_1" {
			t.Fatalf("unexpected DLQ items: %+v", items)
		}
	})

	t.Run("canceled during retry backoff still persists DLQ", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusTooManyRequests)
		}))
		t.Cleanup(srv.Close)

		slots := &ctxAwareSlotProvider{
			fakeSlotProvider: &fakeSlotProvider{hashes: make(map[string]map[string]string)},
		}
		d, err := NewSubscriptionDispatcherWithClient(
			srv.Client(),
			testSecrets,
			slots,
			testDLQWritePin,
			func() time.Time { return now },
			WithRetryPolicy(RetryPolicy{
				InitialBackoff: 100 * time.Millisecond,
				MaxBackoff:     500 * time.Millisecond,
				MaxRetryAfter:  time.Second,
			}),
		)
		if err != nil {
			t.Fatalf("NewSubscriptionDispatcherWithClient: %v", err)
		}
		d.sleep = func(sleepCtx context.Context, _ time.Duration) error {
			cancel()
			return sleepCtx.Err()
		}

		res, dlqErr := d.DeliverWithRetries(ctx, "sub_canceled_backoff", Delivery{
			ID:         "evt_canceled_2",
			Endpoint:   srv.URL + "/hook",
			EventType:  "spoor.device.new",
			Payload:    []byte(`{"source":"spoor"}`),
			SecretRefs: []string{"sec_primary"},
		}, 3)
		if dlqErr != nil {
			t.Fatalf("expected detached DLQ write to succeed, got dlqErr=%v", dlqErr)
		}
		if !res.DeadLettered {
			t.Fatalf("expected DeadLettered=true, got %+v", res)
		}
		items, err := d.ListSubscription(context.Background(), "sub_canceled_backoff")
		if err != nil {
			t.Fatalf("ListSubscription: %v", err)
		}
		if len(items) != 1 || items[0].ID != "evt_canceled_2" || items[0].StatusCode != http.StatusTooManyRequests {
			t.Fatalf("unexpected DLQ items: %+v", items)
		}
	})

	t.Run("direct redisDeadLetterQueue.Put detaches canceled context", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		slots := &ctxAwareSlotProvider{
			fakeSlotProvider: &fakeSlotProvider{hashes: make(map[string]map[string]string)},
		}
		dlq, err := NewRedisDeadLetterQueue(slots, "sub_direct_put", testDLQWritePin)
		if err != nil {
			t.Fatalf("NewRedisDeadLetterQueue: %v", err)
		}
		err = dlq.Put(ctx, DeadLetter{
			ID:            "evt_direct_1",
			Endpoint:      "https://example.test/hook",
			EventType:     "spoor.device.new",
			Payload:       []byte(`{"source":"spoor"}`),
			StatusCode:    http.StatusServiceUnavailable,
			LastError:     "503",
			Attempts:      1,
			FirstFailedAt: now,
			LastFailedAt:  now,
		})
		if err != nil {
			t.Fatalf("Put with canceled context failed: %v", err)
		}
		slots.mu.Lock()
		seenErr := slots.seenCtxErr
		hasTimeout := slots.seenHasTimeout
		slots.mu.Unlock()
		if seenErr != nil || !hasTimeout {
			t.Fatalf("expected active deadline-bounded context in Put, got err=%v hasTimeout=%v", seenErr, hasTimeout)
		}
	})
}

func TestDeliverWithRetriesBackoffAndCappedRetryAfterOn429And5xx(t *testing.T) {
	now := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)
	var attempts atomic.Int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		switch attempts.Add(1) {
		case 1:
			w.Header().Set("Retry-After", "10") // capped to 500ms
			w.WriteHeader(http.StatusTooManyRequests)
		case 2:
			w.WriteHeader(http.StatusServiceUnavailable)
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	t.Cleanup(srv.Close)

	slots := &fakeSlotProvider{hashes: make(map[string]map[string]string)}
	d, err := NewSubscriptionDispatcherWithClient(
		srv.Client(),
		testSecrets,
		slots,
		testDLQWritePin,
		func() time.Time { return now },
		WithRetryPolicy(RetryPolicy{
			InitialBackoff: 100 * time.Millisecond,
			MaxBackoff:     400 * time.Millisecond,
			MaxRetryAfter:  500 * time.Millisecond,
		}),
	)
	if err != nil {
		t.Fatalf("NewSubscriptionDispatcherWithClient: %v", err)
	}
	d.randInt64N = func(bound int64) int64 { return bound - 1 }
	var slept []time.Duration
	d.sleep = func(_ context.Context, delay time.Duration) error {
		slept = append(slept, delay)
		return nil
	}

	res, dlqErr := d.DeliverWithRetries(context.Background(), "sub_retry_429_503", Delivery{
		ID:         "evt_retry_1",
		Endpoint:   srv.URL + "/hook",
		EventType:  "spoor.device.new",
		Payload:    []byte(`{"source":"spoor"}`),
		SecretRefs: []string{"sec_primary"},
	}, 3)
	if dlqErr != nil || !res.OK {
		t.Fatalf("expected eventual delivery success, got res=%+v dlqErr=%v", res, dlqErr)
	}
	if len(slept) != 2 {
		t.Fatalf("expected 2 backoff sleeps, got %v", slept)
	}
	if slept[0] != 500*time.Millisecond {
		t.Fatalf("first sleep (capped Retry-After on 429) = %s, want 500ms", slept[0])
	}
	if slept[1] != 200*time.Millisecond {
		t.Fatalf("second sleep (exponential backoff on 503) = %s, want 200ms", slept[1])
	}
}

func TestReplaySubscriptionEnforcesMaxDeliveryAttempts(t *testing.T) {
	now := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)
	slots := &fakeSlotProvider{hashes: make(map[string]map[string]string)}
	if _, err := NewSubscriptionDispatcher("1.0.0", testSecrets, slots, testDLQWritePin, time.Second, WithMaxDeliveryAttempts(0)); err == nil {
		t.Fatal("expected WithMaxDeliveryAttempts(0) to fail")
	}

	t.Run("stops at configured max attempts on persistent 503", func(t *testing.T) {
		var attempts atomic.Int32
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			attempts.Add(1)
			w.WriteHeader(http.StatusServiceUnavailable)
		}))
		t.Cleanup(srv.Close)

		s := &fakeSlotProvider{hashes: make(map[string]map[string]string)}
		d, err := NewSubscriptionDispatcherWithClient(
			srv.Client(),
			testSecrets,
			s,
			testDLQWritePin,
			func() time.Time { return now },
			WithRetryPolicy(RetryPolicy{
				InitialBackoff: time.Millisecond,
				MaxBackoff:     5 * time.Millisecond,
				MaxRetryAfter:  10 * time.Millisecond,
			}),
			WithMaxDeliveryAttempts(3),
		)
		if err != nil {
			t.Fatalf("NewSubscriptionDispatcherWithClient: %v", err)
		}
		d.sleep = func(_ context.Context, _ time.Duration) error { return nil }

		dlq, err := NewRedisDeadLetterQueue(s, "sub_replay_cap", testDLQWritePin)
		if err != nil {
			t.Fatalf("NewRedisDeadLetterQueue: %v", err)
		}
		if err := dlq.Put(context.Background(), DeadLetter{
			ID:            "evt_replay_cap_1",
			Endpoint:      srv.URL + "/hook",
			EventType:     "spoor.device.new",
			Payload:       []byte(`{"source":"spoor"}`),
			SecretRefs:    []string{"sec_primary"},
			Attempts:      1,
			FirstFailedAt: now,
			LastFailedAt:  now,
		}); err != nil {
			t.Fatalf("dlq.Put: %v", err)
		}

		res := d.ReplaySubscription(context.Background(), "sub_replay_cap", "evt_replay_cap_1")
		if res.OK || !res.Retryable || !res.DeadLettered {
			t.Fatalf("unexpected replay result: %+v", res)
		}
		if got := attempts.Load(); got != 3 {
			t.Fatalf("replay attempts = %d, want 3", got)
		}
	})

	t.Run("succeeds within configured max attempts and deletes DLQ", func(t *testing.T) {
		var attempts atomic.Int32
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			if attempts.Add(1) < 3 {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusOK)
		}))
		t.Cleanup(srv.Close)

		s := &fakeSlotProvider{hashes: make(map[string]map[string]string)}
		d, err := NewSubscriptionDispatcherWithClient(
			srv.Client(),
			testSecrets,
			s,
			testDLQWritePin,
			func() time.Time { return now },
			WithRetryPolicy(RetryPolicy{
				InitialBackoff: time.Millisecond,
				MaxBackoff:     5 * time.Millisecond,
				MaxRetryAfter:  10 * time.Millisecond,
			}),
			WithMaxDeliveryAttempts(3),
		)
		if err != nil {
			t.Fatalf("NewSubscriptionDispatcherWithClient: %v", err)
		}
		d.sleep = func(_ context.Context, _ time.Duration) error { return nil }

		dlq, err := NewRedisDeadLetterQueue(s, "sub_replay_ok", testDLQWritePin)
		if err != nil {
			t.Fatalf("NewRedisDeadLetterQueue: %v", err)
		}
		if err := dlq.Put(context.Background(), DeadLetter{
			ID:            "evt_replay_ok_1",
			Endpoint:      srv.URL + "/hook",
			EventType:     "spoor.device.new",
			Payload:       []byte(`{"source":"spoor"}`),
			SecretRefs:    []string{"sec_primary"},
			Attempts:      1,
			FirstFailedAt: now,
			LastFailedAt:  now,
		}); err != nil {
			t.Fatalf("dlq.Put: %v", err)
		}

		res := d.ReplaySubscription(context.Background(), "sub_replay_ok", "evt_replay_ok_1")
		if !res.OK || res.Err != nil {
			t.Fatalf("expected replay success on 3rd attempt, got %+v", res)
		}
		if got := attempts.Load(); got != 3 {
			t.Fatalf("replay attempts = %d, want 3", got)
		}
		depth, err := DeadLetterDepth(context.Background(), s, "sub_replay_ok")
		if err != nil || depth != 0 {
			t.Fatalf("DLQ depth after successful replay = (%d, %v), want (0, nil)", depth, err)
		}
	})
}
