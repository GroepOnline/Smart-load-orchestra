package webhook

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	standardwebhooks "github.com/standard-webhooks/standard-webhooks/libraries/go"
)

func TestSubscriptionDispatcherProbeSuccessAndDualSigningNoDLQ(t *testing.T) {
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	var attempts atomic.Int32
	var gotHeaders http.Header
	var gotBody []byte

	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		gotHeaders = r.Header.Clone()
		gotBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"received":true}`)
	}))
	defer srv.Close()

	slots := &fakeSlotProvider{}
	d, err := NewSubscriptionDispatcherWithClient(srv.Client(), testSecrets, slots, testDLQWritePin, func() time.Time { return now })
	if err != nil {
		t.Fatalf("NewSubscriptionDispatcherWithClient: %v", err)
	}

	payload, _ := json.Marshal(map[string]any{"type": EventTypePing, "ping": true})
	res := d.Probe(context.Background(), Delivery{
		ID:         "evt_01J5Z0Z0Z0Z0Z0Z0Z0Z0Z0Z0Z1",
		Endpoint:   srv.URL + "/hooks",
		Payload:    payload,
		SecretRefs: []string{"sec_01J5Z0Z0Z0Z0Z0Z0Z0Z0Z0Z0Z1", "sec_01J5Z0Z0Z0Z0Z0Z0Z0Z0Z0Z2"},
	})

	if !res.OK || res.StatusCode != http.StatusOK || res.Retryable || res.DeadLettered || res.Err != nil {
		t.Fatalf("unexpected probe result: %+v", res)
	}
	if res.ResponseSnippet != `{"received":true}` {
		t.Fatalf("ResponseSnippet = %q; want %q", res.ResponseSnippet, `{"received":true}`)
	}
	if attempts.Load() != 1 {
		t.Fatalf("attempts = %d; want 1", attempts.Load())
	}
	if len(slots.runs) != 0 {
		t.Fatalf("Probe must not write to Valkey DLQ, got %d script runs", len(slots.runs))
	}
	if gotHeaders.Get(standardwebhooks.HeaderWebhookID) != "evt_01J5Z0Z0Z0Z0Z0Z0Z0Z0Z0Z0Z1" {
		t.Fatalf("webhook-id = %q", gotHeaders.Get(standardwebhooks.HeaderWebhookID))
	}
	if gotHeaders.Get(standardwebhooks.HeaderWebhookTimestamp) == "" {
		t.Fatal("missing webhook-timestamp header")
	}
	// Verify dual-signing: both active rotation keys must verify the payload.
	for i, secret := range []string{testSecret, testSecret2} {
		signer, err := NewSigner([]string{secret})
		if err != nil {
			t.Fatalf("NewSigner[%d]: %v", i, err)
		}
		if err := signer.Verify(gotBody, gotHeaders, now); err != nil {
			t.Fatalf("signature did not verify with key %d: %v", i, err)
		}
	}
}

func TestSubscriptionDispatcherProbeFailuresNeverDeadLetterOrRetry(t *testing.T) {
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)

	t.Run("500 with oversized body is bounded and never dead-lettered", func(t *testing.T) {
		var attempts atomic.Int32
		largeBody := strings.Repeat("é", 400) // 800 bytes of multi-byte UTF-8
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			attempts.Add(1)
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = io.WriteString(w, largeBody)
		}))
		defer srv.Close()

		slots := &fakeSlotProvider{}
		d, err := NewSubscriptionDispatcherWithClient(srv.Client(), testSecrets, slots, testDLQWritePin, func() time.Time { return now })
		if err != nil {
			t.Fatalf("NewSubscriptionDispatcherWithClient: %v", err)
		}
		res := d.Probe(context.Background(), Delivery{
			ID:         "evt_01J5Z0Z0Z0Z0Z0Z0Z0Z0Z0Z0Z2",
			Endpoint:   srv.URL,
			EventType:  EventTypePing,
			Payload:    []byte(`{"type":"webhook.ping"}`),
			SecretRefs: []string{"sec_01J5Z0Z0Z0Z0Z0Z0Z0Z0Z0Z0Z1"},
		})
		if res.OK || res.StatusCode != http.StatusInternalServerError || !res.Retryable || res.DeadLettered || res.Err == nil {
			t.Fatalf("unexpected 500 probe result: %+v", res)
		}
		if attempts.Load() != 1 {
			t.Fatalf("attempts = %d; want 1 (no retries)", attempts.Load())
		}
		if len(slots.runs) != 0 {
			t.Fatalf("Probe must not write to Valkey DLQ, got %d script runs", len(slots.runs))
		}
		if len(res.ResponseSnippet) == 0 || len(res.ResponseSnippet) > probeResponseSnippetBytes {
			t.Fatalf("ResponseSnippet length = %d; want 1..%d", len(res.ResponseSnippet), probeResponseSnippetBytes)
		}
		if !utf8.ValidString(res.ResponseSnippet) {
			t.Fatal("ResponseSnippet is not valid UTF-8 after truncation")
		}
	})

	t.Run("400 permanent failure is not retryable and never dead-lettered", func(t *testing.T) {
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(w, "bad signature")
		}))
		defer srv.Close()

		slots := &fakeSlotProvider{}
		d, err := NewSubscriptionDispatcherWithClient(srv.Client(), testSecrets, slots, testDLQWritePin, func() time.Time { return now })
		if err != nil {
			t.Fatalf("NewSubscriptionDispatcherWithClient: %v", err)
		}
		res := d.Probe(context.Background(), Delivery{
			ID:         "evt_01J5Z0Z0Z0Z0Z0Z0Z0Z0Z0Z0Z3",
			Endpoint:   srv.URL,
			EventType:  EventTypePing,
			Payload:    []byte(`{"type":"webhook.ping"}`),
			SecretRefs: []string{"sec_01J5Z0Z0Z0Z0Z0Z0Z0Z0Z0Z0Z1"},
		})
		if res.OK || res.StatusCode != http.StatusBadRequest || res.Retryable || res.DeadLettered || res.Err == nil {
			t.Fatalf("unexpected 400 probe result: %+v", res)
		}
		if res.ResponseSnippet != "bad signature" {
			t.Fatalf("ResponseSnippet = %q; want %q", res.ResponseSnippet, "bad signature")
		}
		if len(slots.runs) != 0 {
			t.Fatalf("Probe must not write to Valkey DLQ, got %d script runs", len(slots.runs))
		}
	})

	t.Run("non-HTTPS and SSRF-blocked endpoints fail closed without DLQ", func(t *testing.T) {
		slots := &fakeSlotProvider{}
		d, err := NewSubscriptionDispatcher("1.0.0", testSecrets, slots, testDLQWritePin, time.Second)
		if err != nil {
			t.Fatalf("NewSubscriptionDispatcher: %v", err)
		}
		for _, tc := range []struct {
			name     string
			endpoint string
			wantErr  error
		}{
			{name: "http rejected", endpoint: "http://example.com/hook", wantErr: ErrInvalidEndpoint},
			{name: "loopback SSRF blocked", endpoint: "https://127.0.0.1/hook", wantErr: ErrBlockedAddress},
		} {
			t.Run(tc.name, func(t *testing.T) {
				res := d.Probe(context.Background(), Delivery{
					ID:         "evt_01J5Z0Z0Z0Z0Z0Z0Z0Z0Z0Z0Z4",
					Endpoint:   tc.endpoint,
					EventType:  EventTypePing,
					Payload:    []byte(`{"type":"webhook.ping"}`),
					SecretRefs: []string{"sec_01J5Z0Z0Z0Z0Z0Z0Z0Z0Z0Z0Z1"},
				})
				if res.OK || res.StatusCode != 0 || res.Retryable || res.DeadLettered || !errors.Is(res.Err, tc.wantErr) {
					t.Fatalf("unexpected %s result: %+v (want %v)", tc.name, res, tc.wantErr)
				}
				if len(slots.runs) != 0 {
					t.Fatalf("Probe must not write to Valkey DLQ, got %d script runs", len(slots.runs))
				}
			})
		}
	})
}
