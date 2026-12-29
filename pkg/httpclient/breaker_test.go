package httpclient

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{t: time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func testResponse(status int) *http.Response {
	return &http.Response{
		StatusCode: status,
		Status:     fmt.Sprintf("%d %s", status, http.StatusText(status)),
		Body:       http.NoBody,
		Header:     make(http.Header),
	}
}

func testRequest(t *testing.T, target string) *http.Request {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, target, nil)
	if err != nil {
		t.Fatal(err)
	}
	return req
}

func testBreakerConfig() BreakerConfig {
	return BreakerConfig{
		FailureThreshold: 2,
		OpenDuration:     10 * time.Second,
		MaxOpenDuration:  40 * time.Second,
		HalfOpenProbes:   1,
	}
}

func mustBreaker(t *testing.T, cfg BreakerConfig, clock *fakeClock) *Breaker {
	t.Helper()
	b, err := newBreaker(cfg, clock.Now)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func doTrip(t *testing.T, b *Breaker, base http.RoundTripper, req *http.Request) (*http.Response, error) {
	t.Helper()
	return b.RoundTrip(base, req)
}

func closeBody(t *testing.T, res *http.Response) {
	t.Helper()
	if res != nil && res.Body != nil {
		if err := res.Body.Close(); err != nil {
			t.Errorf("close body: %v", err)
		}
	}
}

func trippingBreaker(t *testing.T, cfg BreakerConfig, clock *fakeClock) (*Breaker, *http.Request, *int32) {
	t.Helper()
	b := mustBreaker(t, cfg, clock)
	req := testRequest(t, "https://api.example.com/v1/hook")
	var calls int32
	base := roundTripFunc(func(*http.Request) (*http.Response, error) {
		atomic.AddInt32(&calls, 1)
		return testResponse(http.StatusInternalServerError), nil
	})
	for i := 0; i < cfg.FailureThreshold; i++ {
		res, err := doTrip(t, b, base, req)
		if err != nil {
			t.Fatalf("failure %d: %v", i, err)
		}
		closeBody(t, res)
	}
	if got := b.State("https://api.example.com"); got != StateOpen {
		t.Fatalf("state after threshold = %s; want open", got)
	}
	return b, req, &calls
}

func TestBreakerConfigValidation(t *testing.T) {
	valid := DefaultBreakerConfig()
	if err := valid.validate(); err != nil {
		t.Fatalf("default config invalid: %v", err)
	}
	if _, err := NewBreaker(valid); err != nil {
		t.Fatalf("NewBreaker(default) = %v", err)
	}
	cases := map[string]BreakerConfig{
		"zero threshold":    {FailureThreshold: 0, OpenDuration: time.Second, MaxOpenDuration: time.Second, HalfOpenProbes: 1},
		"negative open":     {FailureThreshold: 1, OpenDuration: -time.Second, MaxOpenDuration: time.Second, HalfOpenProbes: 1},
		"max below open":    {FailureThreshold: 1, OpenDuration: 2 * time.Second, MaxOpenDuration: time.Second, HalfOpenProbes: 1},
		"zero max open":     {FailureThreshold: 1, OpenDuration: time.Second, MaxOpenDuration: 0, HalfOpenProbes: 1},
		"zero probe budget": {FailureThreshold: 1, OpenDuration: time.Second, MaxOpenDuration: time.Second, HalfOpenProbes: 0},
	}
	for name, cfg := range cases {
		if _, err := NewBreaker(cfg); err == nil {
			t.Errorf("%s: invalid config accepted", name)
		}
	}
	if _, err := newBreaker(valid, nil); err == nil {
		t.Error("nil clock accepted")
	}
}

func TestBreakerOpensAndFailsFast(t *testing.T) {
	clock := newFakeClock()
	b, req, calls := trippingBreaker(t, testBreakerConfig(), clock)

	_, err := doTrip(t, b, roundTripFunc(func(*http.Request) (*http.Response, error) {
		t.Error("open circuit reached the network")
		return testResponse(http.StatusOK), nil
	}), req)
	if !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("err = %v; want ErrCircuitOpen", err)
	}
	var openErr *CircuitOpenError
	if !errors.As(err, &openErr) {
		t.Fatalf("err type = %T; want *CircuitOpenError", err)
	}
	if openErr.Key != "https://api.example.com" {
		t.Errorf("key = %q; want api.example.com", openErr.Key)
	}
	if openErr.RetryIn != 10*time.Second {
		t.Errorf("retry in = %s; want 10s", openErr.RetryIn)
	}
	if !strings.Contains(err.Error(), "retry in 10s") {
		t.Errorf("error text = %q; want retry hint", err.Error())
	}
	if got := atomic.LoadInt32(calls); got != 2 {
		t.Errorf("calls = %d; want 2 (fail fast)", got)
	}
}

func TestBreakerHalfOpenRecovery(t *testing.T) {
	clock := newFakeClock()
	cfg := testBreakerConfig()
	b, req, _ := trippingBreaker(t, cfg, clock)

	clock.Advance(cfg.OpenDuration)
	if got := b.State("https://api.example.com"); got != StateOpen {
		t.Fatalf("state before probe = %s; want open until a request arrives", got)
	}
	res, err := doTrip(t, b, roundTripFunc(func(*http.Request) (*http.Response, error) {
		return testResponse(http.StatusOK), nil
	}), req)
	if err != nil {
		t.Fatalf("probe: %v", err)
	}
	closeBody(t, res)
	if got := b.State("https://api.example.com"); got != StateClosed {
		t.Fatalf("state after successful probe = %s; want closed", got)
	}
	// A fresh outage starts at the base cooldown again.
	var calls int32
	failing := roundTripFunc(func(*http.Request) (*http.Response, error) {
		atomic.AddInt32(&calls, 1)
		return testResponse(http.StatusBadGateway), nil
	})
	for i := 0; i < cfg.FailureThreshold; i++ {
		res, err := doTrip(t, b, failing, req)
		if err != nil {
			t.Fatalf("failure %d: %v", i, err)
		}
		closeBody(t, res)
	}
	_, err = doTrip(t, b, failing, req)
	var openErr *CircuitOpenError
	if !errors.As(err, &openErr) || openErr.RetryIn != cfg.OpenDuration {
		t.Fatalf("err = %v; want open with base cooldown %s", err, cfg.OpenDuration)
	}
}

func TestBreakerHalfOpenProbeBudget(t *testing.T) {
	clock := newFakeClock()
	cfg := testBreakerConfig()
	b, req, _ := trippingBreaker(t, cfg, clock)
	clock.Advance(cfg.OpenDuration)

	started := make(chan struct{})
	release := make(chan struct{})
	probeDone := make(chan error, 1)
	go func() {
		_, err := b.RoundTrip(roundTripFunc(func(*http.Request) (*http.Response, error) {
			close(started)
			<-release
			return testResponse(http.StatusOK), nil
		}), req)
		probeDone <- err
	}()
	<-started

	if _, err := doTrip(t, b, roundTripFunc(func(*http.Request) (*http.Response, error) {
		t.Error("second probe reached the network")
		return testResponse(http.StatusOK), nil
	}), req); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("second concurrent probe err = %v; want ErrCircuitOpen", err)
	}
	var openErr *CircuitOpenError
	_, err := b.admit("https://api.example.com")
	if !errors.As(err, &openErr) {
		t.Fatalf("admit err = %v; want *CircuitOpenError", err)
	}
	if openErr.RetryIn != 0 {
		t.Errorf("retry in = %s; want zero when probe budget is exhausted", openErr.RetryIn)
	}
	if !strings.Contains(openErr.Error(), "open") {
		t.Errorf("error text = %q", openErr.Error())
	}

	close(release)
	if err := <-probeDone; err != nil {
		t.Fatalf("probe: %v", err)
	}
	if got := b.State("https://api.example.com"); got != StateClosed {
		t.Fatalf("state = %s; want closed", got)
	}
}

func TestBreakerHalfOpenFailureBacksOff(t *testing.T) {
	clock := newFakeClock()
	cfg := testBreakerConfig()
	b, req, _ := trippingBreaker(t, cfg, clock)
	failing := roundTripFunc(func(*http.Request) (*http.Response, error) {
		return testResponse(http.StatusServiceUnavailable), nil
	})

	clock.Advance(cfg.OpenDuration)
	res, err := doTrip(t, b, failing, req)
	if err != nil {
		t.Fatalf("failed probe: %v", err)
	}
	closeBody(t, res)
	if got := b.State("https://api.example.com"); got != StateOpen {
		t.Fatalf("state after failed probe = %s; want open", got)
	}

	clock.Advance(2*cfg.OpenDuration - time.Second)
	_, err = doTrip(t, b, failing, req)
	var openErr *CircuitOpenError
	if !errors.As(err, &openErr) || openErr.RetryIn != time.Second {
		t.Fatalf("err = %v; want open with 1s remaining", err)
	}

	clock.Advance(time.Second)
	res, err = doTrip(t, b, roundTripFunc(func(*http.Request) (*http.Response, error) {
		return testResponse(http.StatusOK), nil
	}), req)
	if err != nil {
		t.Fatalf("second probe: %v", err)
	}
	closeBody(t, res)
	if got := b.State("https://api.example.com"); got != StateClosed {
		t.Fatalf("state = %s; want closed", got)
	}
}

func TestBreakerCooldownCapped(t *testing.T) {
	clock := newFakeClock()
	cfg := testBreakerConfig()
	b, req, _ := trippingBreaker(t, cfg, clock)
	failing := roundTripFunc(func(*http.Request) (*http.Response, error) {
		return testResponse(http.StatusInternalServerError), nil
	})
	// Each failed probe doubles the cooldown until MaxOpenDuration.
	for _, want := range []time.Duration{20 * time.Second, 40 * time.Second, 40 * time.Second} {
		state := b.State("https://api.example.com")
		if state != StateOpen {
			t.Fatalf("state = %s; want open", state)
		}
		// The previous cooldown is unknown here, so probe when admitted and
		// assert the next rejection reports the expected cooldown.
		for {
			res, err := doTrip(t, b, failing, req)
			if err == nil {
				closeBody(t, res)
				break
			}
			var openErr *CircuitOpenError
			if !errors.As(err, &openErr) {
				t.Fatalf("unexpected error: %v", err)
			}
			clock.Advance(openErr.RetryIn)
		}
		// The failed probe above re-opened the circuit with the new cooldown.
		_, err := doTrip(t, b, failing, req)
		var openErr *CircuitOpenError
		if !errors.As(err, &openErr) {
			t.Fatalf("expected open circuit, got %v", err)
		}
		if openErr.RetryIn != want {
			t.Fatalf("cooldown = %s; want %s", openErr.RetryIn, want)
		}
		clock.Advance(want)
	}
}

func TestBreakerIgnoresClientErrorsAndRedirects(t *testing.T) {
	clock := newFakeClock()
	cfg := testBreakerConfig()
	b := mustBreaker(t, cfg, clock)
	req := testRequest(t, "https://api.example.com/items")
	for _, status := range []int{http.StatusBadRequest, http.StatusUnauthorized, http.StatusNotFound, http.StatusMovedPermanently} {
		for i := 0; i < cfg.FailureThreshold+1; i++ {
			res, err := doTrip(t, b, roundTripFunc(func(*http.Request) (*http.Response, error) {
				return testResponse(status), nil
			}), req)
			if err != nil {
				t.Fatalf("status %d: %v", status, err)
			}
			closeBody(t, res)
		}
	}
	if got := b.State("https://api.example.com"); got != StateClosed {
		t.Fatalf("state = %s; want closed after client errors", got)
	}
}

func TestBreakerCountsRetryableStatuses(t *testing.T) {
	for _, status := range []int{http.StatusRequestTimeout, http.StatusTooManyRequests, http.StatusInternalServerError, http.StatusBadGateway, 599} {
		clock := newFakeClock()
		cfg := testBreakerConfig()
		cfg.FailureThreshold = 1
		b := mustBreaker(t, cfg, clock)
		req := testRequest(t, "https://api.example.com/x")
		res, err := doTrip(t, b, roundTripFunc(func(*http.Request) (*http.Response, error) {
			return testResponse(status), nil
		}), req)
		if err != nil {
			t.Fatalf("status %d: %v", status, err)
		}
		closeBody(t, res)
		if got := b.State("https://api.example.com"); got != StateOpen {
			t.Errorf("status %d: state = %s; want open", status, got)
		}
	}
}

func TestBreakerCountsTransportErrors(t *testing.T) {
	clock := newFakeClock()
	cfg := testBreakerConfig()
	cfg.FailureThreshold = 1
	b := mustBreaker(t, cfg, clock)
	req := testRequest(t, "https://api.example.com/x")
	res, err := doTrip(t, b, roundTripFunc(func(*http.Request) (*http.Response, error) {
		return nil, errors.New("connection refused")
	}), req)
	if err == nil || res != nil {
		t.Fatalf("round trip = %v, %v; want transport error", res, err)
	}
	if got := b.State("https://api.example.com"); got != StateOpen {
		t.Fatalf("state = %s; want open", got)
	}
}

func TestBreakerCallerCancellationIsInconclusive(t *testing.T) {
	clock := newFakeClock()
	cfg := testBreakerConfig()
	b := mustBreaker(t, cfg, clock)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://api.example.com/x", nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < cfg.FailureThreshold*2; i++ {
		_, err := doTrip(t, b, roundTripFunc(func(*http.Request) (*http.Response, error) {
			return nil, context.Canceled
		}), req)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v; want context.Canceled", err)
		}
	}
	if got := b.State("https://api.example.com"); got != StateClosed {
		t.Fatalf("state = %s; want closed after caller cancellations", got)
	}

	// A cancelled half-open probe releases its budget instead of tripping.
	trippingBreakerReq := testRequest(t, "https://api.example.com/x")
	failing := roundTripFunc(func(*http.Request) (*http.Response, error) {
		return testResponse(http.StatusInternalServerError), nil
	})
	for i := 0; i < cfg.FailureThreshold; i++ {
		res, err := b.RoundTrip(failing, trippingBreakerReq)
		if err != nil {
			t.Fatalf("failure %d: %v", i, err)
		}
		closeBody(t, res)
	}
	clock.Advance(cfg.OpenDuration)
	_, err = b.RoundTrip(roundTripFunc(func(*http.Request) (*http.Response, error) {
		return nil, context.Canceled
	}), req)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("probe err = %v; want context.Canceled", err)
	}
	if got := b.State("https://api.example.com"); got != StateHalfOpen {
		t.Fatalf("state = %s; want half-open after inconclusive probe", got)
	}
	// The cancelled probe freed the slot for a real recovery probe.
	res, err := b.RoundTrip(roundTripFunc(func(*http.Request) (*http.Response, error) {
		return testResponse(http.StatusOK), nil
	}), req)
	if err != nil {
		t.Fatalf("recovery probe: %v", err)
	}
	closeBody(t, res)
	if got := b.State("https://api.example.com"); got != StateClosed {
		t.Fatalf("state = %s; want closed", got)
	}
}

func TestBreakerSuccessResetsFailureStreak(t *testing.T) {
	clock := newFakeClock()
	cfg := testBreakerConfig()
	b := mustBreaker(t, cfg, clock)
	req := testRequest(t, "https://api.example.com/x")
	fail := roundTripFunc(func(*http.Request) (*http.Response, error) {
		return testResponse(http.StatusInternalServerError), nil
	})
	ok := roundTripFunc(func(*http.Request) (*http.Response, error) {
		return testResponse(http.StatusOK), nil
	})
	for _, base := range []http.RoundTripper{fail, ok, fail} {
		res, err := b.RoundTrip(base, req)
		if err != nil {
			t.Fatal(err)
		}
		closeBody(t, res)
	}
	if got := b.State("https://api.example.com"); got != StateClosed {
		t.Fatalf("state = %s; want closed (streak reset by success)", got)
	}
	res, err := b.RoundTrip(fail, req)
	if err != nil {
		t.Fatal(err)
	}
	closeBody(t, res)
	if got := b.State("https://api.example.com"); got != StateOpen {
		t.Fatalf("state = %s; want open after a fresh streak", got)
	}
}

func TestBreakerPerDestinationIsolation(t *testing.T) {
	clock := newFakeClock()
	cfg := testBreakerConfig()
	b := mustBreaker(t, cfg, clock)
	failing := roundTripFunc(func(*http.Request) (*http.Response, error) {
		return testResponse(http.StatusBadGateway), nil
	})
	bad := testRequest(t, "https://github.example.com/checks")
	for i := 0; i < cfg.FailureThreshold; i++ {
		res, err := b.RoundTrip(failing, bad)
		if err != nil {
			t.Fatal(err)
		}
		closeBody(t, res)
	}
	if got := b.State("https://github.example.com"); got != StateOpen {
		t.Fatalf("github state = %s; want open", got)
	}
	good := testRequest(t, "https://storage.example.com/bucket")
	res, err := b.RoundTrip(roundTripFunc(func(*http.Request) (*http.Response, error) {
		return testResponse(http.StatusOK), nil
	}), good)
	if err != nil {
		t.Fatalf("healthy destination blocked: %v", err)
	}
	closeBody(t, res)
}

func TestBreakerStaleCompletionIgnored(t *testing.T) {
	clock := newFakeClock()
	cfg := testBreakerConfig()
	b := mustBreaker(t, cfg, clock)
	stale, err := b.admit("https://api.example.com")
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < cfg.FailureThreshold; i++ {
		p, err := b.admit("https://api.example.com")
		if err != nil {
			t.Fatalf("admit %d: %v", i, err)
		}
		b.complete(p, outcomeFailure)
	}
	if got := b.State("https://api.example.com"); got != StateOpen {
		t.Fatalf("state = %s; want open", got)
	}
	b.complete(stale, outcomeSuccess)
	if got := b.State("https://api.example.com"); got != StateOpen {
		t.Fatalf("state = %s; want open after stale success", got)
	}
}

func TestBreakerConcurrent(t *testing.T) {
	clock := newFakeClock()
	cfg := DefaultBreakerConfig()
	b := mustBreaker(t, cfg, clock)
	req := testRequest(t, "https://api.example.com/x")
	ok := roundTripFunc(func(*http.Request) (*http.Response, error) {
		return testResponse(http.StatusOK), nil
	})
	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := b.RoundTrip(ok, req)
			if err != nil {
				t.Errorf("round trip: %v", err)
				return
			}
			_ = res.Body.Close()
			_ = b.State("https://api.example.com")
		}()
	}
	wg.Wait()
	if got := b.State("https://api.example.com"); got != StateClosed {
		t.Fatalf("state = %s; want closed", got)
	}
}

func TestBreakerStateAndDestinationKey(t *testing.T) {
	clock := newFakeClock()
	b := mustBreaker(t, testBreakerConfig(), clock)
	if got := b.State("unknown.example.com"); got != StateClosed {
		t.Errorf("unknown state = %s; want closed", got)
	}
	cases := map[BreakerState]string{
		StateClosed:     "closed",
		StateOpen:       "open",
		StateHalfOpen:   "half-open",
		BreakerState(7): "BreakerState(7)",
	}
	for state, want := range cases {
		if got := state.String(); got != want {
			t.Errorf("%d.String() = %q; want %q", int(state), got, want)
		}
	}

	keyCases := []struct {
		name string
		req  *http.Request
		want string
	}{
		{"nil request", nil, ""},
		{"nil URL", &http.Request{}, ""},
		{"host", &http.Request{URL: &url.URL{Host: "api.example.com:8443"}}, "api.example.com:8443"},
		{"scheme and host", &http.Request{URL: &url.URL{Scheme: "https", Host: "api.example.com:8443"}}, "https://api.example.com:8443"},
		{"scheme only", &http.Request{URL: &url.URL{Scheme: "https"}}, "https"},
	}
	for _, tc := range keyCases {
		if got := destinationKey(tc.req); got != tc.want {
			t.Errorf("%s: destinationKey = %q; want %q", tc.name, got, tc.want)
		}
	}
	httpReq := testRequest(t, "http://api.example.com/x")
	httpsReq := testRequest(t, "https://api.example.com/x")
	if destinationKey(httpReq) == destinationKey(httpsReq) {
		t.Fatal("http and https destinations share a breaker key")
	}
}

func TestBreakerNilSafety(t *testing.T) {
	var b *Breaker
	req := testRequest(t, "https://api.example.com/x")
	base := roundTripFunc(func(*http.Request) (*http.Response, error) {
		return testResponse(http.StatusOK), nil
	})
	res, err := b.RoundTrip(base, req)
	if err != nil {
		t.Fatalf("nil breaker: %v", err)
	}
	closeBody(t, res)
	if got := NewBreakerTransport(nil, base); got == nil {
		t.Fatal("NewBreakerTransport(nil, base) returned nil")
	} else if _, ok := got.(roundTripFunc); !ok {
		t.Fatalf("NewBreakerTransport(nil, base) = %T; want base unchanged", got)
	}
}

func TestClassify(t *testing.T) {
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	if got := classify(cancelled, nil, context.Canceled); got != outcomeInconclusive {
		t.Errorf("cancelled = %d; want inconclusive", got)
	}
	var nilCtx context.Context
	if got := classify(nilCtx, nil, errors.New("dial")); got != outcomeFailure {
		t.Errorf("transport error = %d; want failure", got)
	}
	if got := classify(t.Context(), nil, nil); got != outcomeInconclusive {
		t.Errorf("nil response = %d; want inconclusive", got)
	}
	if got := classify(t.Context(), testResponse(http.StatusOK), nil); got != outcomeSuccess {
		t.Errorf("200 = %d; want success", got)
	}
	if got := classify(t.Context(), testResponse(http.StatusInternalServerError), nil); got != outcomeFailure {
		t.Errorf("500 = %d; want failure", got)
	}
}

func TestNewWiresCircuitBreaker(t *testing.T) {
	var hits int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&hits, 1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()
	cfg := testBreakerConfig()
	cfg.FailureThreshold = 2
	client, err := New("runner", "1.2.3", WithCircuitBreaker(cfg))
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < cfg.FailureThreshold; i++ {
		res, err := client.Get(server.URL)
		if err != nil {
			t.Fatalf("request %d: %v", i, err)
		}
		closeBody(t, res)
	}
	res, err := client.Get(server.URL)
	if res != nil {
		closeBody(t, res)
	}
	if !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("err = %v; want ErrCircuitOpen", err)
	}
	if got := atomic.LoadInt32(&hits); got != 2 {
		t.Errorf("server hits = %d; want 2", got)
	}
}

func TestNewWithoutCircuitBreaker(t *testing.T) {
	var hits int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&hits, 1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()
	client, err := New("runner", "1.2.3", WithoutCircuitBreaker())
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 8; i++ {
		res, err := client.Get(server.URL)
		if err != nil {
			t.Fatalf("request %d: %v", i, err)
		}
		closeBody(t, res)
	}
	if got := atomic.LoadInt32(&hits); got != 8 {
		t.Errorf("server hits = %d; want 8", got)
	}
}

func TestNewRejectsInvalidBreakerConfig(t *testing.T) {
	if _, err := New("runner", "1.2.3", WithCircuitBreaker(BreakerConfig{})); err == nil {
		t.Fatal("invalid breaker config accepted")
	}
	client, err := New("runner", "1.2.3", nil)
	if err != nil {
		t.Fatalf("nil option: %v", err)
	}
	if client == nil {
		t.Fatal("nil client")
	}
}

func TestBreakerTransportWraps(t *testing.T) {
	clock := newFakeClock()
	cfg := testBreakerConfig()
	cfg.FailureThreshold = 1
	b := mustBreaker(t, cfg, clock)
	var hits int32
	base := roundTripFunc(func(*http.Request) (*http.Response, error) {
		atomic.AddInt32(&hits, 1)
		return testResponse(http.StatusInternalServerError), nil
	})
	rt := NewBreakerTransport(b, base)
	req := testRequest(t, "https://api.example.com/x")
	res, err := rt.RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	closeBody(t, res)
	if _, err := rt.RoundTrip(req); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("err = %v; want ErrCircuitOpen", err)
	}
	if got := atomic.LoadInt32(&hits); got != 1 {
		t.Errorf("hits = %d; want 1", got)
	}
}

func TestCircuitOpenErrorMessage(t *testing.T) {
	err := &CircuitOpenError{Key: "https://api.example.com"}
	if got := err.Error(); !strings.Contains(got, "https://api.example.com") {
		t.Errorf("error = %q; want destination", got)
	}
	if !errors.Is(fmt.Errorf("wrap: %w", err), ErrCircuitOpen) {
		t.Error("wrapped circuit error does not match ErrCircuitOpen")
	}
	if errors.Is(err, context.Canceled) {
		t.Error("circuit error matches unrelated sentinel")
	}
}

// hangingServer answers nothing until the client gives up, so every attempt
// ends in a timeout instead of a status.
func hangingServer(t *testing.T) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	t.Cleanup(server.Close)
	return server
}

func serverKey(server *httptest.Server) string {
	return server.URL
}

// TestBreakerCountsClientTimeouts pins the headline behavior: a dependency that
// hangs (the classic unhealthy case) must open the circuit. http.Client.Timeout
// installs a deadline on the request context, so classifying every non-nil
// ctx.Err() as inconclusive left the breaker blind to it.
func TestBreakerCountsClientTimeouts(t *testing.T) {
	server := hangingServer(t)
	cfg := testBreakerConfig()
	b := mustBreaker(t, cfg, newFakeClock())
	client := &http.Client{
		Timeout:   20 * time.Millisecond,
		Transport: NewBreakerTransport(b, http.DefaultTransport),
	}
	for i := 0; i < cfg.FailureThreshold; i++ {
		res, err := client.Get(server.URL)
		if res != nil {
			closeBody(t, res)
		}
		if err == nil {
			t.Fatalf("attempt %d: want a timeout error", i)
		}
	}
	if got := b.State(serverKey(server)); got != StateOpen {
		t.Fatalf("state after %d client timeouts = %s; want open", cfg.FailureThreshold, got)
	}
	_, err := client.Get(server.URL)
	if !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("err = %v; want ErrCircuitOpen after timeouts", err)
	}
}

// TestBreakerCountsCallerDeadlineExpiry covers the other deadline source: the
// node client and the Checks client bound the whole call with a context.
func TestBreakerCountsCallerDeadlineExpiry(t *testing.T) {
	server := hangingServer(t)
	cfg := testBreakerConfig()
	b := mustBreaker(t, cfg, newFakeClock())
	client := &http.Client{Transport: NewBreakerTransport(b, http.DefaultTransport)}
	for i := 0; i < cfg.FailureThreshold; i++ {
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL, nil)
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		res, err := client.Do(req)
		cancel()
		if res != nil {
			closeBody(t, res)
		}
		if err == nil {
			t.Fatalf("attempt %d: want a deadline error", i)
		}
	}
	if got := b.State(serverKey(server)); got != StateOpen {
		t.Fatalf("state after %d deadline expiries = %s; want open", cfg.FailureThreshold, got)
	}
}

// TestNewDefaultBreakerFailsFastOnTimeouts is the production wiring end to end:
// the default client must stop paying the timeout on every call once the
// dependency is known to be hanging.
func TestNewDefaultBreakerFailsFastOnTimeouts(t *testing.T) {
	server := hangingServer(t)
	client, err := New("runner", "1.2.3")
	if err != nil {
		t.Fatal(err)
	}
	client.Timeout = 20 * time.Millisecond
	threshold := DefaultBreakerConfig().FailureThreshold
	for i := 0; i < threshold; i++ {
		res, err := client.Get(server.URL)
		if res != nil {
			closeBody(t, res)
		}
		if err == nil {
			t.Fatalf("attempt %d: want a timeout error", i)
		}
		if errors.Is(err, ErrCircuitOpen) {
			t.Fatalf("attempt %d: circuit opened before the threshold", i)
		}
	}
	res, err := client.Get(server.URL)
	if res != nil {
		closeBody(t, res)
	}
	if !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("err = %v; want ErrCircuitOpen after %d timeouts", err, threshold)
	}
}

// TestNewDefaultBreakerTrips pins the default: New installs a breaker without
// any option, so a dependency returning 5xx is short-circuited.
func TestNewDefaultBreakerTrips(t *testing.T) {
	var hits int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&hits, 1)
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer server.Close()
	client, err := New("runner", "1.2.3")
	if err != nil {
		t.Fatal(err)
	}
	threshold := DefaultBreakerConfig().FailureThreshold
	for i := 0; i < threshold; i++ {
		res, err := client.Get(server.URL)
		if err != nil {
			t.Fatalf("request %d: %v", i, err)
		}
		closeBody(t, res)
	}
	res, err := client.Get(server.URL)
	if res != nil {
		closeBody(t, res)
	}
	if !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("err = %v; want ErrCircuitOpen from the default breaker", err)
	}
	if got := atomic.LoadInt32(&hits); got != int32(threshold) {
		t.Errorf("server hits = %d; want %d (fail fast)", got, threshold)
	}
}

// TestBreakerTransportSkipsInconclusiveErrors pins that a local policy
// rejection releases the permit instead of counting as a dependency failure,
// while a real transport error still trips the circuit.
func TestBreakerTransportSkipsInconclusiveErrors(t *testing.T) {
	clock := newFakeClock()
	cfg := testBreakerConfig()
	b := mustBreaker(t, cfg, clock)
	req := testRequest(t, "https://api.example.com/x")
	errLocal := errors.New("blocked by policy")
	inconclusive := WithInconclusiveErrors(func(err error) bool { return errors.Is(err, errLocal) })
	rt := NewBreakerTransport(b, roundTripFunc(func(*http.Request) (*http.Response, error) {
		return nil, fmt.Errorf("refused: %w", errLocal)
	}), inconclusive)
	for i := 0; i < cfg.FailureThreshold*3; i++ {
		if _, err := rt.RoundTrip(req); !errors.Is(err, errLocal) {
			t.Fatalf("call %d: err = %v; want the local error", i, err)
		}
	}
	if got := b.State("https://api.example.com"); got != StateClosed {
		t.Fatalf("state = %s; want closed after local rejections", got)
	}
	rt = NewBreakerTransport(b, roundTripFunc(func(*http.Request) (*http.Response, error) {
		return nil, errors.New("connection refused")
	}), inconclusive)
	for i := 0; i < cfg.FailureThreshold; i++ {
		if _, err := rt.RoundTrip(req); err == nil {
			t.Fatalf("call %d: want a transport error", i)
		}
	}
	if got := b.State("https://api.example.com"); got != StateOpen {
		t.Fatalf("state = %s; want open after real transport errors", got)
	}
}

// TestBreakerNilInconclusiveOption keeps the option list nil-safe.
func TestBreakerNilInconclusiveOption(t *testing.T) {
	b := mustBreaker(t, testBreakerConfig(), newFakeClock())
	rt := NewBreakerTransport(b, roundTripFunc(func(*http.Request) (*http.Response, error) {
		return testResponse(http.StatusOK), nil
	}), nil)
	res, err := rt.RoundTrip(testRequest(t, "https://api.example.com/x"))
	if err != nil {
		t.Fatal(err)
	}
	closeBody(t, res)
}

// TestBreakerCooldownCapDoesNotOverflow pins that a large but valid
// MaxOpenDuration cannot overflow the doubled cooldown into a negative value:
// that would reopen the circuit with no cooldown at all.
func TestBreakerCooldownCapDoesNotOverflow(t *testing.T) {
	clock := newFakeClock()
	huge := time.Duration(math.MaxInt64)
	cfg := BreakerConfig{
		FailureThreshold: 1,
		OpenDuration:     huge,
		MaxOpenDuration:  huge,
		HalfOpenProbes:   1,
	}
	b := mustBreaker(t, cfg, clock)
	req := testRequest(t, "https://api.example.com/x")
	failing := roundTripFunc(func(*http.Request) (*http.Response, error) {
		return testResponse(http.StatusInternalServerError), nil
	})
	res, err := b.RoundTrip(failing, req)
	if err != nil {
		t.Fatal(err)
	}
	closeBody(t, res)
	clock.Advance(cfg.OpenDuration)
	// The half-open probe fails, which doubles a cooldown already at the cap.
	res, err = b.RoundTrip(failing, req)
	if err != nil {
		t.Fatalf("failed probe: %v", err)
	}
	closeBody(t, res)
	if got := b.State("https://api.example.com"); got != StateOpen {
		t.Fatalf("state = %s; want open", got)
	}
	_, err = b.RoundTrip(failing, req)
	var openErr *CircuitOpenError
	if !errors.As(err, &openErr) {
		t.Fatalf("err = %v; want ErrCircuitOpen while the capped cooldown runs", err)
	}
	if openErr.RetryIn <= 0 {
		t.Fatalf("retry in = %s; want a positive capped cooldown", openErr.RetryIn)
	}
}
