package github

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

const testSecret = "whsec-test-secret"

func signPayload(payload []byte, secret string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	if _, err := mac.Write(payload); err != nil {
		panic(err)
	}
	return signatureScheme + hex.EncodeToString(mac.Sum(nil))
}

func mustMAC(payload []byte) []byte {
	return hmac.New(sha256.New, []byte(testSecret)).Sum(nil)
}

type fakeClock struct{ now time.Time }

func (c *fakeClock) Now() time.Time { return c.now }

func TestVerifySignature(t *testing.T) {
	payload := []byte(`{"action":"queued"}`)
	valid := signPayload(payload, testSecret)

	for _, tt := range []struct {
		name      string
		payload   []byte
		signature string
		secret    []byte
		want      error
	}{
		{"valid", payload, valid, []byte(testSecret), nil},
		{"uppercase hex digest", payload, signatureScheme + strings.ToUpper(strings.TrimPrefix(valid, signatureScheme)), []byte(testSecret), ErrMalformedSignature},
		{"surrounding whitespace", payload, "  " + valid + "\n", []byte(testSecret), ErrMalformedSignature},
		{"internal whitespace", payload, signatureScheme + hex.EncodeToString(mustMAC(payload))[:32] + " " + hex.EncodeToString(mustMAC(payload))[32:], []byte(testSecret), ErrMalformedSignature},
		{"trailing newline", payload, valid + "\n", []byte(testSecret), ErrMalformedSignature},
		{"wrong secret", payload, valid, []byte("other-secret"), ErrSignatureMismatch},
		{"tampered payload", []byte(`{"action":"completed"}`), valid, []byte(testSecret), ErrSignatureMismatch},
		{"missing header", payload, "", []byte(testSecret), ErrMissingSignature},
		{"missing scheme prefix", payload, hex.EncodeToString([]byte("deadbeef")), []byte(testSecret), ErrMalformedSignature},
		{"legacy sha1 scheme", payload, "sha1=" + strings.Repeat("a", 40), []byte(testSecret), ErrMalformedSignature},
		{"non-hex digest", payload, signatureScheme + "zzzz", []byte(testSecret), ErrMalformedSignature},
		{"short digest", payload, signatureScheme + "abcd", []byte(testSecret), ErrMalformedSignature},
		{"empty secret", payload, valid, nil, ErrMissingSecret},
	} {
		t.Run(tt.name, func(t *testing.T) {
			err := VerifySignature(tt.payload, tt.signature, tt.secret)
			if !errors.Is(err, tt.want) {
				t.Fatalf("VerifySignature() = %v; want %v", err, tt.want)
			}
		})
	}
}

func TestVerifyRequest(t *testing.T) {
	payload := []byte(`{"zen":"keep it logically awesome"}`)
	req := httptest.NewRequest(http.MethodPost, "/webhooks/github", strings.NewReader(string(payload)))
	req.Header.Set(HeaderSignature256, signPayload(payload, testSecret))
	req.Header.Set(HeaderDeliveryID, "delivery-1")
	req.Header.Set(HeaderEvent, EventWorkflowJob)

	got, err := VerifyRequest(req, []byte(testSecret))
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(payload) {
		t.Fatalf("payload = %q; want %q", got, payload)
	}
	if DeliveryID(req) != "delivery-1" || EventType(req) != EventWorkflowJob {
		t.Error("delivery metadata helpers returned wrong values")
	}

	bad := httptest.NewRequest(http.MethodPost, "/webhooks/github", strings.NewReader(string(payload)))
	bad.Header.Set(HeaderSignature256, signPayload(payload, "wrong"))
	if _, err := VerifyRequest(bad, []byte(testSecret)); !errors.Is(err, ErrSignatureMismatch) {
		t.Fatalf("VerifyRequest() = %v; want ErrSignatureMismatch", err)
	}

	// A body over MaxWebhookBodyBytes is rejected before signature work.
	huge := strings.NewReader(strings.Repeat("a", MaxWebhookBodyBytes+1))
	oversized := httptest.NewRequest(http.MethodPost, "/webhooks/github", huge)
	oversized.Header.Set(HeaderSignature256, signPayload([]byte(strings.Repeat("a", MaxWebhookBodyBytes+1)), testSecret))
	if _, err := VerifyRequest(oversized, []byte(testSecret)); !errors.Is(err, ErrPayloadTooLarge) {
		t.Fatalf("oversized body = %v; want ErrPayloadTooLarge", err)
	}

	// A body of exactly MaxWebhookBodyBytes is accepted.
	maxPayload := []byte(strings.Repeat("a", MaxWebhookBodyBytes))
	maxReq := httptest.NewRequest(http.MethodPost, "/webhooks/github", strings.NewReader(string(maxPayload)))
	maxReq.Header.Set(HeaderSignature256, signPayload(maxPayload, testSecret))
	gotMax, err := VerifyRequest(maxReq, []byte(testSecret))
	if err != nil || len(gotMax) != MaxWebhookBodyBytes {
		t.Fatalf("max-size body: len=%d err=%v; want %d, nil", len(gotMax), err, MaxWebhookBodyBytes)
	}

	// A nil request fails closed.
	if _, err := VerifyRequest(nil, []byte(testSecret)); err == nil {
		t.Error("nil request accepted")
	}
}

func TestMemoryDeduper(t *testing.T) {
	if _, err := NewMemoryDeduper(time.Hour, 2, nil); err == nil {
		t.Fatal("nil clock accepted")
	}

	ctx := context.Background()
	clock := &fakeClock{now: time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)}
	d, err := NewMemoryDeduper(time.Hour, 2, clock)
	if err != nil {
		t.Fatal(err)
	}
	if dup, err := d.Claim(ctx, "d-1"); err != nil || dup {
		t.Error("first claim reported duplicate or error")
	}
	if dup, err := d.Claim(ctx, "d-1"); err != nil || !dup {
		t.Error("second claim not reported duplicate")
	}
	if dup, err := d.Claim(ctx, "d-2"); err != nil || dup {
		t.Error("distinct delivery reported duplicate")
	}
	if _, err := d.Claim(ctx, ""); !errors.Is(err, ErrEmptyDeliveryID) {
		t.Error("empty delivery ID must fail closed with ErrEmptyDeliveryID")
	}

	clock.now = clock.now.Add(2 * time.Hour)
	if dup, err := d.Claim(ctx, "d-1"); err != nil || dup {
		t.Error("expired entry still reported duplicate")
	}

	if _, err := NewMemoryDeduper(0, 2, clock); err == nil {
		t.Error("zero TTL accepted")
	}
	if _, err := NewMemoryDeduper(time.Hour, 0, clock); err == nil {
		t.Error("zero capacity accepted")
	}
	dup, err := d.Claim(ctx, "d-2")
	if dup || err != nil {
		t.Fatal("capacity eviction broke fresh claim")
	}
	if _, err := d.Claim(ctx, "d-3"); err != nil {
		t.Fatal(err)
	}
	if len(d.seen) != 2 {
		t.Fatalf("seen = %d; want 2", len(d.seen))
	}
	if dup, _ := d.Claim(ctx, "d-2"); !dup {
		t.Error("recent claim must survive eviction")
	}
	if dup, _ := d.Claim(ctx, "d-1"); dup {
		t.Error("expired claim must not resurface")
	}

	// A cancelled context fails closed.
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := d.Claim(cancelled, "d-9"); err == nil {
		t.Error("cancelled context accepted")
	}
}

func TestMemoryDeduperConcurrent(t *testing.T) {
	d, err := NewMemoryDeduper(time.Hour, 2, &fakeClock{now: time.Date(2026, 11, 24, 0, 0, 0, 0, time.UTC)})
	if err != nil {
		t.Fatal(err)
	}
	const workers = 32
	var wg sync.WaitGroup
	var mu sync.Mutex
	fresh := 0
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			dup, err := d.Claim(context.Background(), "shared-delivery")
			if err != nil {
				t.Error(err)
				return
			}
			if !dup {
				mu.Lock()
				fresh++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if fresh != 1 {
		t.Fatalf("exactly one claim must win, got %d", fresh)
	}
}
