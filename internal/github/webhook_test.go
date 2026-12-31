package github

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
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
