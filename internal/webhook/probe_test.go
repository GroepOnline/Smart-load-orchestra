package webhook

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSubscriptionDispatcherProbeSuccessDualSignedNoDLQ(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	var (
		mu              sync.Mutex
		receivedBody    []byte
		receivedHeaders http.Header
		readErr         error
	)
	var calls atomic.Int32

	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		hdr := r.Header.Clone()
		body, err := io.ReadAll(r.Body)
		mu.Lock()
		receivedHeaders = hdr
		receivedBody = body
		readErr = err
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "  pong ok  ")
	}))
	defer srv.Close()

	slots := &fakeSlotProvider{}
	disp, err := NewSubscriptionDispatcherWithClient(srv.Client(), testSecrets, slots, testDLQWritePin, func() time.Time { return now })
	if err != nil {
		t.Fatalf("NewSubscriptionDispatcherWithClient: %v", err)
	}

	payload := []byte(`{"event_type":"webhook.ping","delivery_id":"evt_01PROBE","subscription_id":"sub_01TEST"}`)
	res := disp.Probe(context.Background(), Delivery{
		ID:         "evt_01PROBE",
		Endpoint:   srv.URL + "/hook",
		EventType:  PingEventType,
		Payload:    payload,
		SecretRefs: []string{"sec_01A", "sec_01B"},
	})

	if !res.OK || res.StatusCode != http.StatusOK || res.Err != nil || res.Retryable || res.DeadLettered {
		t.Fatalf("unexpected probe result: %+v", res)
	}
	if res.ResponseSnippet != "pong ok" {
		t.Fatalf("ResponseSnippet = %q; want %q", res.ResponseSnippet, "pong ok")
	}
	if calls.Load() != 1 {
		t.Fatalf("calls = %d; want 1", calls.Load())
	}
	if len(slots.runs) != 0 {
		t.Fatalf("expected zero Valkey DLQ operations on probe, got %d", len(slots.runs))
	}

	mu.Lock()
	gotBody := append([]byte(nil), receivedBody...)
	gotHeaders := receivedHeaders.Clone()
	gotReadErr := readErr
	mu.Unlock()
	if gotReadErr != nil {
		t.Fatalf("read request body: %v", gotReadErr)
	}

	// Verify Standard Webhooks v1 dual-signing with both active rotation keys.
	for _, secret := range []string{testSecret, testSecret2} {
		verifier, err := NewSigner([]string{secret})
		if err != nil {
			t.Fatalf("NewSigner: %v", err)
		}
		if err := verifier.Verify(gotBody, gotHeaders, now); err != nil {
			t.Fatalf("signature failed verification for rotation secret: %v", err)
		}
	}
}

func TestSubscriptionDispatcherProbeFailuresNeverDeadLetter(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)

	t.Run("5xx bounded snippet and single attempt", func(t *testing.T) {
		t.Parallel()
		var calls atomic.Int32
		bigBody := strings.Repeat("x", probeSnippetMaxBytes+100)
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			calls.Add(1)
			w.WriteHeader(http.StatusBadGateway)
			_, _ = io.WriteString(w, bigBody)
		}))
		defer srv.Close()

		slots := &fakeSlotProvider{}
		disp, err := NewSubscriptionDispatcherWithClient(srv.Client(), testSecrets, slots, testDLQWritePin, func() time.Time { return now })
		if err != nil {
			t.Fatalf("NewSubscriptionDispatcherWithClient: %v", err)
		}

		res := disp.Probe(context.Background(), Delivery{
			ID:         "evt_01FAIL502",
			Endpoint:   srv.URL,
			EventType:  PingEventType,
			Payload:    []byte(`{"event_type":"webhook.ping"}`),
			SecretRefs: []string{"sec_01A"},
		})
		if res.OK || res.StatusCode != http.StatusBadGateway || !res.Retryable || res.DeadLettered || res.Err == nil {
			t.Fatalf("unexpected 502 probe result: %+v", res)
		}
		if calls.Load() != 1 {
			t.Fatalf("calls = %d; want 1 (no retries)", calls.Load())
		}
		if len(slots.runs) != 0 {
			t.Fatalf("expected zero DLQ writes on 502 probe, got %d", len(slots.runs))
		}
		if len(res.ResponseSnippet) != probeSnippetMaxBytes+3 || !strings.HasSuffix(res.ResponseSnippet, "...") {
			t.Fatalf("expected truncated snippet of len %d, got len %d (%q)", probeSnippetMaxBytes+3, len(res.ResponseSnippet), res.ResponseSnippet)
		}
	})

	t.Run("non-https rejected without DLQ", func(t *testing.T) {
		t.Parallel()
		slots := &fakeSlotProvider{}
		disp, err := NewSubscriptionDispatcher("test", testSecrets, slots, testDLQWritePin, time.Second)
		if err != nil {
			t.Fatalf("NewSubscriptionDispatcher: %v", err)
		}
		res := disp.Probe(context.Background(), Delivery{
			ID:         "evt_01HTTP",
			Endpoint:   "http://example.com/hook",
			EventType:  PingEventType,
			Payload:    []byte(`{"event_type":"webhook.ping"}`),
			SecretRefs: []string{"sec_01A"},
		})
		if res.OK || res.Retryable || res.DeadLettered || !errors.Is(res.Err, ErrInvalidEndpoint) {
			t.Fatalf("unexpected non-https probe result: %+v", res)
		}
		if len(slots.runs) != 0 {
			t.Fatalf("expected zero DLQ writes, got %d", len(slots.runs))
		}
	})

	t.Run("SSRF loopback blocked without DLQ", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		slots := &fakeSlotProvider{}
		disp, err := NewSubscriptionDispatcher("test", testSecrets, slots, testDLQWritePin, time.Second)
		if err != nil {
			t.Fatalf("NewSubscriptionDispatcher: %v", err)
		}
		res := disp.Probe(context.Background(), Delivery{
			ID:         "evt_01SSRF",
			Endpoint:   srv.URL,
			EventType:  PingEventType,
			Payload:    []byte(`{"event_type":"webhook.ping"}`),
			SecretRefs: []string{"sec_01A"},
		})
		if res.OK || res.Retryable || res.DeadLettered || !errors.Is(res.Err, ErrBlockedAddress) {
			t.Fatalf("unexpected SSRF probe result: %+v", res)
		}
		if len(slots.runs) != 0 {
			t.Fatalf("expected zero DLQ writes on SSRF block, got %d", len(slots.runs))
		}
	})

	t.Run("3xx redirect not followed and never dead-lettered", func(t *testing.T) {
		t.Parallel()
		var redirectTargetCalled atomic.Bool
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/target" {
				redirectTargetCalled.Store(true)
				w.WriteHeader(http.StatusOK)
				return
			}
			http.Redirect(w, r, "/target", http.StatusFound)
		}))
		defer srv.Close()

		client := srv.Client()
		client.CheckRedirect = func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		}
		slots := &fakeSlotProvider{}
		disp, err := NewSubscriptionDispatcherWithClient(client, testSecrets, slots, testDLQWritePin, func() time.Time { return now })
		if err != nil {
			t.Fatalf("NewSubscriptionDispatcherWithClient: %v", err)
		}
		res := disp.Probe(context.Background(), Delivery{
			ID:         "evt_01REDIR",
			Endpoint:   srv.URL + "/start",
			EventType:  PingEventType,
			Payload:    []byte(`{"event_type":"webhook.ping"}`),
			SecretRefs: []string{"sec_01A"},
		})
		if res.OK || res.StatusCode != http.StatusFound || res.Retryable || res.DeadLettered {
			t.Fatalf("unexpected redirect probe result: %+v", res)
		}
		if redirectTargetCalled.Load() {
			t.Fatal("redirect target was unexpectedly followed")
		}
		if len(slots.runs) != 0 {
			t.Fatalf("expected zero DLQ writes, got %d", len(slots.runs))
		}
	})
}
