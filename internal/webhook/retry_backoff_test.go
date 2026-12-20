package webhook

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
)

func TestRetryPolicyValidationAndBackoffGrowth(t *testing.T) {
	valid := RetryPolicy{
		InitialBackoff: 100 * time.Millisecond,
		MaxBackoff:     500 * time.Millisecond,
		MaxRetryAfter:  2 * time.Second,
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid policy rejected: %v", err)
	}
	for name, p := range map[string]RetryPolicy{
		"zero_initial":    {InitialBackoff: 0, MaxBackoff: time.Second, MaxRetryAfter: time.Second},
		"max_lt_initial":  {InitialBackoff: 500 * time.Millisecond, MaxBackoff: 100 * time.Millisecond, MaxRetryAfter: time.Second},
		"zero_retryAfter": {InitialBackoff: 100 * time.Millisecond, MaxBackoff: time.Second, MaxRetryAfter: 0},
	} {
		if err := p.Validate(); err == nil {
			t.Fatalf("invalid policy %s accepted", name)
		}
	}

	wantCaps := []time.Duration{
		100 * time.Millisecond,
		200 * time.Millisecond,
		400 * time.Millisecond,
		500 * time.Millisecond,
		500 * time.Millisecond,
	}
	for idx, want := range wantCaps {
		if got := valid.expBackoffCap(idx); got != want {
			t.Fatalf("expBackoffCap(%d)=%s, want %s", idx, got, want)
		}
	}

	// Full jitter must always lie in [0, capDelay].
	for idx, capDelay := range wantCaps {
		for _, sample := range []int64{0, int64(capDelay) / 2, int64(capDelay)} {
			got := valid.nextDelay(idx, 0, func(n int64) int64 {
				if n != int64(capDelay)+1 {
					t.Fatalf("rand bound=%d, want %d", n, int64(capDelay)+1)
				}
				return sample
			})
			if got < 0 || got > capDelay {
				t.Fatalf("jittered delay %s out of [0, %s]", got, capDelay)
			}
			if got != time.Duration(sample) {
				t.Fatalf("nextDelay=%s, want %s", got, time.Duration(sample))
			}
		}
	}
}

func TestParseRetryAfterDeltaAndHTTPDate(t *testing.T) {
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)

	tests := []struct {
		name   string
		header string
		want   time.Duration
		ok     bool
	}{
		{name: "empty", header: "", want: 0, ok: false},
		{name: "whitespace", header: "   ", want: 0, ok: false},
		{name: "delta_zero", header: "0", want: 0, ok: true},
		{name: "delta_seconds", header: " 3 ", want: 3 * time.Second, ok: true},
		{name: "delta_negative", header: "-5", want: 0, ok: false},
		{name: "delta_overflow", header: "999999999999999", want: time.Duration(math.MaxInt64), ok: true},
		{name: "http_date_future", header: now.Add(4 * time.Second).UTC().Format(http.TimeFormat), want: 4 * time.Second, ok: true},
		{name: "http_date_past", header: now.Add(-10 * time.Second).UTC().Format(http.TimeFormat), want: 0, ok: true},
		{name: "garbage", header: "not-a-date", want: 0, ok: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := parseRetryAfter(tc.header, now)
			if ok != tc.ok || got != tc.want {
				t.Fatalf("parseRetryAfter(%q)=(%s, %v), want (%s, %v)", tc.header, got, ok, tc.want, tc.ok)
			}
		})
	}

	policy := RetryPolicy{
		InitialBackoff: 100 * time.Millisecond,
		MaxBackoff:     500 * time.Millisecond,
		MaxRetryAfter:  1500 * time.Millisecond,
	}
	// Retry-After larger than backoff wins, clamped at MaxRetryAfter.
	if got := policy.nextDelay(0, 10*time.Second, func(int64) int64 { return 50 * int64(time.Millisecond) }); got != 1500*time.Millisecond {
		t.Fatalf("clamped Retry-After=%s, want 1.5s", got)
	}
	// Backoff larger than Retry-After wins.
	if got := policy.nextDelay(2, 100*time.Millisecond, func(int64) int64 { return 350 * int64(time.Millisecond) }); got != 350*time.Millisecond {
		t.Fatalf("backoff over Retry-After=%s, want 350ms", got)
	}
}

func TestDeliverWithRetriesHonorsRetryAfterDeltaAndHTTPDate(t *testing.T) {
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	var attempt int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := atomic.AddInt32(&attempt, 1)
		switch n {
		case 1:
			w.Header().Set("Retry-After", "5") // clamped to 1s
			w.WriteHeader(http.StatusTooManyRequests)
		case 2:
			w.Header().Set("Retry-After", now.Add(time.Second).UTC().Format(http.TimeFormat))
			w.WriteHeader(http.StatusServiceUnavailable)
		case 3:
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(http.StatusRequestTimeout)
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	t.Cleanup(srv.Close)

	slots := &fakeSlotProvider{hashes: make(map[string]map[string]string)}
	policy := RetryPolicy{
		InitialBackoff: 100 * time.Millisecond,
		MaxBackoff:     400 * time.Millisecond,
		MaxRetryAfter:  time.Second,
	}
	d, err := NewSubscriptionDispatcherWithClient(
		srv.Client(),
		testSecrets,
		slots,
		testDLQWritePin,
		func() time.Time { return now },
		WithRetryPolicy(policy),
	)
	if err != nil {
		t.Fatalf("NewSubscriptionDispatcherWithClient: %v", err)
	}
	// Pin jitter to 50ms so we can assert exact max(jitter, capped_retry_after).
	d.randInt64N = func(int64) int64 { return int64(50 * time.Millisecond) }
	var waits []time.Duration
	d.sleep = func(_ context.Context, delay time.Duration) error {
		waits = append(waits, delay)
		return nil
	}

	res, dlqErr := d.DeliverWithRetries(context.Background(), "sub_ra", testDelivery(srv), 4)
	if dlqErr != nil || !res.OK {
		t.Fatalf("DeliverWithRetries res=%+v dlqErr=%v", res, dlqErr)
	}
	// Attempt 1 (429, Retry-After: 5s -> clamped 1s) vs 50ms -> 1s
	// Attempt 2 (503, HTTP-date 1s ahead) vs 50ms -> 1s
	// Attempt 3 (408, Retry-After: 0) vs 50ms -> 50ms
	if len(waits) != 3 {
		t.Fatalf("waits=%v, want 3 entries", waits)
	}
	if waits[0] != time.Second {
		t.Fatalf("waits[0]=%s, want 1s (clamped Retry-After)", waits[0])
	}
	if waits[1] != time.Second {
		t.Fatalf("waits[1]=%s, want 1s (HTTP-date Retry-After)", waits[1])
	}
	if waits[2] != 50*time.Millisecond {
		t.Fatalf("waits[2]=%s, want 50ms (jittered backoff)", waits[2])
	}
}

func TestDeliverWithRetriesAbortsImmediatelyOnContextDone(t *testing.T) {
	var hits int32
	firstHit := make(chan struct{})
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if atomic.AddInt32(&hits, 1) == 1 {
			close(firstHit)
		}
		w.Header().Set("Retry-After", "5")
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	t.Cleanup(srv.Close)

	slots := &fakeSlotProvider{hashes: make(map[string]map[string]string)}
	d, err := NewSubscriptionDispatcherWithClient(
		srv.Client(),
		testSecrets,
		slots,
		testDLQWritePin,
		time.Now,
		WithRetryPolicy(RetryPolicy{
			InitialBackoff: 5 * time.Second,
			MaxBackoff:     5 * time.Second,
			MaxRetryAfter:  5 * time.Second,
		}),
	)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		<-firstHit
		time.Sleep(15 * time.Millisecond)
		cancel()
	}()

	start := time.Now()
	res, dlqErr := d.DeliverWithRetries(ctx, "sub_cancel_wait", testDelivery(srv), 3)
	elapsed := time.Since(start)
	if elapsed > time.Second {
		t.Fatalf("DeliverWithRetries took %s after ctx cancellation, want immediate abort", elapsed)
	}
	if atomic.LoadInt32(&hits) != 1 {
		t.Fatalf("hits=%d, want 1 (must not retry after ctx canceled during wait)", atomic.LoadInt32(&hits))
	}
	if res.OK || !res.Retryable || dlqErr != nil {
		t.Fatalf("res=%+v dlqErr=%v, want retryable failure without DLQ write error", res, dlqErr)
	}
}

func TestDeliverWithRetriesAbortsOnCircuitOpenExceedingBudget(t *testing.T) {
	var calls int32
	openClient := deliveryFunc(func(_ *http.Request) (*http.Response, error) {
		atomic.AddInt32(&calls, 1)
		return nil, &httpclient.CircuitOpenError{Key: "https://example.invalid", RetryIn: 10 * time.Second}
	})
	slots := &fakeSlotProvider{hashes: make(map[string]map[string]string)}
	d, err := NewSubscriptionDispatcherWithClient(
		openClient,
		testSecrets,
		slots,
		testDLQWritePin,
		time.Now,
		WithRetryPolicy(RetryPolicy{
			InitialBackoff: 100 * time.Millisecond,
			MaxBackoff:     500 * time.Millisecond,
			MaxRetryAfter:  time.Second,
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	res, dlqErr := d.DeliverWithRetries(context.Background(), "sub_cb", Delivery{
		ID:         "del_cb_1",
		Endpoint:   "https://example.invalid/hook",
		EventType:  "job.finished",
		Payload:    []byte(`{"ok":true}`),
		SecretRefs: []string{"sec_01"},
	}, 4)
	elapsed := time.Since(start)
	if elapsed > 500*time.Millisecond {
		t.Fatalf("circuit-open abort took %s, want immediate abort", elapsed)
	}
	if dlqErr != nil || !res.DeadLettered || !errors.Is(res.Err, httpclient.ErrCircuitOpen) {
		t.Fatalf("res=%+v dlqErr=%v, want dead-lettered ErrCircuitOpen", res, dlqErr)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("calls=%d, want 1 (must abort immediately when cooldown exceeds remaining budget)", got)
	}
}

func TestDeliverWithRetriesCumulativeBudgetWithCircuitOpen(t *testing.T) {
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	var calls int32
	client := deliveryFunc(func(_ *http.Request) (*http.Response, error) {
		switch atomic.AddInt32(&calls, 1) {
		case 1:
			// CircuitOpenError consumes 800ms out of the 1000ms total budget.
			return nil, &httpclient.CircuitOpenError{Key: "https://example.invalid", RetryIn: 800 * time.Millisecond}
		case 2:
			// Retryable 503 with Retry-After: 5s (clamped to 500ms), which must be
			// capped to the remaining 200ms budget so total wait <= worstCaseRemaining.
			hdr := make(http.Header)
			hdr.Set("Retry-After", "5")
			return &http.Response{
				StatusCode: http.StatusServiceUnavailable,
				Header:     hdr,
				Body:       http.NoBody,
			}, nil
		default:
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     make(http.Header),
				Body:       http.NoBody,
			}, nil
		}
	})

	policy := RetryPolicy{
		InitialBackoff: 100 * time.Millisecond,
		MaxBackoff:     400 * time.Millisecond,
		MaxRetryAfter:  500 * time.Millisecond,
	}
	const maxAttempts = 3
	budget := policy.worstCaseRemaining(1, maxAttempts)
	if budget != time.Second {
		t.Fatalf("worstCaseRemaining(1, %d)=%s, want 1s", maxAttempts, budget)
	}

	slots := &fakeSlotProvider{hashes: make(map[string]map[string]string)}
	d, err := NewSubscriptionDispatcherWithClient(
		client,
		testSecrets,
		slots,
		testDLQWritePin,
		func() time.Time { return now },
		WithRetryPolicy(policy),
	)
	if err != nil {
		t.Fatal(err)
	}
	d.randInt64N = func(int64) int64 { return int64(50 * time.Millisecond) }
	var waits []time.Duration
	d.sleep = func(_ context.Context, delay time.Duration) error {
		waits = append(waits, delay)
		return nil
	}

	res, dlqErr := d.DeliverWithRetries(context.Background(), "sub_cb_budget", Delivery{
		ID:         "del_cb_budget",
		Endpoint:   "https://example.invalid/hook",
		EventType:  "job.finished",
		Payload:    []byte(`{"ok":true}`),
		SecretRefs: []string{"sec_01"},
	}, maxAttempts)
	if dlqErr != nil || !res.OK {
		t.Fatalf("DeliverWithRetries res=%+v dlqErr=%v, want OK", res, dlqErr)
	}
	if len(waits) != 2 {
		t.Fatalf("waits=%v, want 2 sleeps", waits)
	}
	if waits[0] != 800*time.Millisecond || waits[1] != 200*time.Millisecond {
		t.Fatalf("waits=%v, want [800ms 200ms]", waits)
	}
	totalWait := waits[0] + waits[1]
	if totalWait > budget {
		t.Fatalf("totalWait=%s exceeds worstCaseRemaining=%s", totalWait, budget)
	}
}

func TestDeliverWithRetriesAbortsWhenBudgetExhausted(t *testing.T) {
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	policy := RetryPolicy{
		InitialBackoff: 100 * time.Millisecond,
		MaxBackoff:     400 * time.Millisecond,
		MaxRetryAfter:  500 * time.Millisecond,
	}
	const maxAttempts = 4
	budget := policy.worstCaseRemaining(1, maxAttempts)
	if budget != 1500*time.Millisecond {
		t.Fatalf("worstCaseRemaining(1, %d)=%s, want 1.5s", maxAttempts, budget)
	}

	var calls int32
	client := deliveryFunc(func(_ *http.Request) (*http.Response, error) {
		if atomic.AddInt32(&calls, 1) == 1 {
			// Consume the entire retry budget on the first retry wait.
			return nil, &httpclient.CircuitOpenError{Key: "https://example.invalid", RetryIn: budget}
		}
		hdr := make(http.Header)
		hdr.Set("Retry-After", "1")
		return &http.Response{
			StatusCode: http.StatusServiceUnavailable,
			Header:     hdr,
			Body:       http.NoBody,
		}, nil
	})

	slots := &fakeSlotProvider{hashes: make(map[string]map[string]string)}
	d, err := NewSubscriptionDispatcherWithClient(
		client,
		testSecrets,
		slots,
		testDLQWritePin,
		func() time.Time { return now },
		WithRetryPolicy(policy),
	)
	if err != nil {
		t.Fatal(err)
	}
	d.randInt64N = func(int64) int64 { return int64(50 * time.Millisecond) }
	var waits []time.Duration
	d.sleep = func(_ context.Context, delay time.Duration) error {
		waits = append(waits, delay)
		return nil
	}

	res, dlqErr := d.DeliverWithRetries(context.Background(), "sub_budget_exhausted", Delivery{
		ID:         "del_budget_exhausted",
		Endpoint:   "https://example.invalid/hook",
		EventType:  "job.finished",
		Payload:    []byte(`{"ok":true}`),
		SecretRefs: []string{"sec_01"},
	}, maxAttempts)
	if dlqErr != nil || res.OK || !res.DeadLettered {
		t.Fatalf("DeliverWithRetries res=%+v dlqErr=%v, want dead-lettered failure", res, dlqErr)
	}
	if got := atomic.LoadInt32(&calls); got != 2 {
		t.Fatalf("calls=%d, want 2 (must stop retrying once remainingBudget hits 0)", got)
	}
	if len(waits) != 1 || waits[0] != budget {
		t.Fatalf("waits=%v, want [%s]", waits, budget)
	}
	entries, err := d.ListSubscription(context.Background(), "sub_budget_exhausted")
	if err != nil || len(entries) != 1 || entries[0].Attempts != 2 {
		t.Fatalf("dlq entries=%+v err=%v, want 1 entry with Attempts=2", entries, err)
	}
}

type deliveryFunc func(*http.Request) (*http.Response, error)

func (f deliveryFunc) Do(req *http.Request) (*http.Response, error) { return f(req) }

func TestIntegrationBriefReceiverBlipRecoversWithoutTrippingBreakerOrDLQ(t *testing.T) {
	blipUntil := time.Now().Add(120 * time.Millisecond)
	breaker, err := httpclient.NewBreaker(httpclient.DefaultBreakerConfig())
	if err != nil {
		t.Fatal(err)
	}
	d, server, dlq, hits := newTestSubscriptionDispatcherWithBreaker(t, "sub_blip", func(w http.ResponseWriter, _ *http.Request) {
		if time.Now().Before(blipUntil) {
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}, breaker)

	if err := WithRetryPolicy(RetryPolicy{
		InitialBackoff: 80 * time.Millisecond,
		MaxBackoff:     200 * time.Millisecond,
		MaxRetryAfter:  500 * time.Millisecond,
	})(d); err != nil {
		t.Fatal(err)
	}
	// Deterministic upper-half jitter so 2 retries span > 120ms reliably.
	d.randInt64N = func(n int64) int64 { return n - 1 }

	res, dlqErr := d.DeliverWithRetries(context.Background(), "sub_blip", testDelivery(server), 3)
	if dlqErr != nil || !res.OK || res.DeadLettered {
		t.Fatalf("expected recovery within 3 attempts: res=%+v dlqErr=%v hits=%d", res, dlqErr, atomic.LoadInt32(hits))
	}
	if state := breaker.State(server.URL); state != httpclient.StateClosed {
		t.Fatalf("breaker state=%s, want %s", state, httpclient.StateClosed)
	}
	entries, err := dlq.List(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("dlq entries=%d, want 0", len(entries))
	}
}

func TestWithRetryPolicyRejectsInvalid(t *testing.T) {
	slots := &fakeSlotProvider{hashes: make(map[string]map[string]string)}
	if _, err := NewSubscriptionDispatcher("1.0.0", testSecrets, slots, testDLQWritePin, time.Second, WithRetryPolicy(RetryPolicy{})); err == nil {
		t.Fatal("expected NewSubscriptionDispatcher to reject invalid RetryPolicy")
	}
	if _, err := NewSubscriptionDispatcherWithClient(deliveryFunc(func(*http.Request) (*http.Response, error) {
		return nil, fmt.Errorf("unused")
	}), testSecrets, slots, testDLQWritePin, time.Now, WithRetryPolicy(RetryPolicy{})); err == nil {
		t.Fatal("expected NewSubscriptionDispatcherWithClient to reject invalid RetryPolicy")
	}
}

func BenchmarkRetryBackoffCalculation(b *testing.B) {
	policy := RetryPolicy{
		InitialBackoff: 200 * time.Millisecond,
		MaxBackoff:     1000 * time.Millisecond,
		MaxRetryAfter:  2000 * time.Millisecond,
	}
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	dateHeader := now.Add(2 * time.Second).UTC().Format(http.TimeFormat)

	b.Run("DeltaSeconds", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			ra, _ := parseRetryAfter("3", now)
			_ = policy.nextDelay(i%3, ra, defaultRandInt64N)
		}
	})
	b.Run("HTTPDate", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			ra, _ := parseRetryAfter(dateHeader, now)
			_ = policy.nextDelay(i%3, ra, defaultRandInt64N)
		}
	})
}
