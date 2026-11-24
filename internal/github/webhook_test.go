package github

import (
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
		{"uppercase hex digest", payload, signatureScheme + strings.ToUpper(strings.TrimPrefix(valid, signatureScheme)), []byte(testSecret), nil},
		{"surrounding whitespace", payload, "  " + valid + "\n", []byte(testSecret), nil},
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
}

func TestMemoryDeduper(t *testing.T) {
	if _, err := NewMemoryDeduper(time.Hour, 2, nil); err == nil {
		t.Fatal("nil clock accepted")
	}

	clock := &fakeClock{now: time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)}
	d, err := NewMemoryDeduper(time.Hour, 2, clock)
	if err != nil {
		t.Fatal(err)
	}
	if d.Claim("d-1") {
		t.Error("first claim reported duplicate")
	}
	if !d.Claim("d-1") {
		t.Error("second claim not reported duplicate")
	}
	if d.Claim("d-2") {
		t.Error("distinct delivery reported duplicate")
	}
	if d.Claim("") {
		t.Error("empty delivery ID must never deduplicate")
	}
	if d.Claim("") {
		t.Error("empty delivery ID reported duplicate on repeat claim")
	}

	clock.now = clock.now.Add(2 * time.Hour)
	if d.Claim("d-1") {
		t.Error("expired entry still reported duplicate")
	}

	if _, err := NewMemoryDeduper(0, 2, clock); err == nil {
		t.Error("zero TTL accepted")
	}
	if _, err := NewMemoryDeduper(time.Hour, 0, clock); err == nil {
		t.Error("zero capacity accepted")
	}
	if d.Claim("d-2") || d.Claim("d-3") || len(d.seen) != 2 || !d.Claim("d-2") || d.Claim("d-1") {
		t.Fatal("capacity should evict the oldest claim and retain newer claims")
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
			if !d.Claim("shared-delivery") {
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
