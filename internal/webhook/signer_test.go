package webhook

import (
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	standardwebhooks "github.com/standard-webhooks/standard-webhooks/libraries/go"
)

const testSecret = "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw"
const testSecret2 = "whsec_2buXeb1YzB7ZKz5xK3xKz5xK3xKz5xKz"

func mustSigner(t *testing.T, secrets ...string) *Signer {
	t.Helper()
	s, err := NewSigner(secrets)
	if err != nil {
		t.Fatalf("NewSigner: %v", err)
	}
	return s
}

func signedHeaders(t *testing.T, s *Signer, msgID string, ts time.Time, payload []byte) http.Header {
	t.Helper()
	h := http.Header{}
	if err := s.ApplyHeaders(h, msgID, ts, payload); err != nil {
		t.Fatalf("ApplyHeaders: %v", err)
	}
	return h
}

func TestNewSignerValidation(t *testing.T) {
	if _, err := NewSigner(nil); err == nil {
		t.Error("empty secrets accepted")
	}
	if _, err := NewSigner([]string{"not-base64!!!"}); err == nil {
		t.Error("invalid base64 secret accepted")
	}
	if _, err := NewSigner([]string{"whsec_!!!"}); err == nil {
		t.Error("invalid whsec secret accepted")
	}
}

func TestZeroValueSignerFailsClosed(t *testing.T) {
	var s Signer
	ts := time.Unix(0, 0)
	const wantErr = "webhook: at least one signing secret is required"
	sig, err := s.Sign("event", ts, nil)
	if err == nil || err.Error() != wantErr || sig != "" {
		t.Fatalf("Sign = (%q, %v); want empty signature and %q", sig, err, wantErr)
	}
	h := http.Header{}
	if err := s.ApplyHeaders(h, "event", ts, nil); err == nil || err.Error() != wantErr {
		t.Fatalf("ApplyHeaders error = %v; want %q", err, wantErr)
	}
	if len(h) != 0 {
		t.Fatalf("ApplyHeaders wrote headers on error: %v", h)
	}
}

func TestNewSignerErrorDiagnosticParity(t *testing.T) {
	_, refErr := standardwebhooks.NewWebhook("!")
	if refErr == nil {
		t.Fatal("reference NewWebhook accepted malformed base64")
	}
	_, gotErr := NewSigner([]string{"!"})
	if gotErr == nil {
		t.Fatal("NewSigner accepted malformed base64")
	}
	want := "webhook: invalid signing secret at index 0: " + refErr.Error()
	if gotErr.Error() != want {
		t.Fatalf("NewSigner error = %q; want %q", gotErr.Error(), want)
	}
}

func TestSignVerifyRoundTrip(t *testing.T) {
	s := mustSigner(t, testSecret)
	payload := []byte(`{"event":"job.finished"}`)
	now := time.Now()
	h := signedHeaders(t, s, "del_01TEST", now, payload)

	for _, name := range []string{"webhook-id", "webhook-timestamp", "webhook-signature"} {
		if h.Get(name) == "" {
			t.Fatalf("missing header %s", name)
		}
	}
	if got := h.Get("webhook-signature"); !strings.HasPrefix(got, "v1,") {
		t.Fatalf("signature %q lacks v1 prefix", got)
	}
	if err := s.Verify(payload, h, now); err != nil {
		t.Fatalf("Verify: %v", err)
	}
}

func TestSignMatchesReferenceVector(t *testing.T) {
	// Vector from the standard-webhooks Go library test suite.
	s := mustSigner(t, "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw")
	sig, err := s.Sign("msg_p5jXN8AQM9LWM0D4loKWxJek", time.Unix(1614265330, 0), []byte(`{"test": 2432232314}`))
	if err != nil {
		t.Fatal(err)
	}
	if sig != "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE=" {
		t.Fatalf("signature = %q; want reference vector", sig)
	}
}

func TestDualSecretRotation(t *testing.T) {
	s := mustSigner(t, testSecret, testSecret2)
	payload := []byte(`{"x":1}`)
	now := time.Now()
	h := signedHeaders(t, s, "del_rot", now, payload)

	sig := h.Get("webhook-signature")
	parts := strings.Fields(sig)
	if len(parts) != 2 {
		t.Fatalf("expected 2 versioned signatures, got %q", sig)
	}

	// Receiver holding only the old secret still verifies (rotation window).
	oldOnly := mustSigner(t, testSecret)
	if err := oldOnly.Verify(payload, h, now); err != nil {
		t.Fatalf("old secret should verify during rotation: %v", err)
	}
	newOnly := mustSigner(t, testSecret2)
	if err := newOnly.Verify(payload, h, now); err != nil {
		t.Fatalf("new secret should verify during rotation: %v", err)
	}
}

func TestVerifyRejections(t *testing.T) {
	s := mustSigner(t, testSecret)
	payload := []byte(`{"x":1}`)
	now := time.Now()
	base := signedHeaders(t, s, "del_v", now, payload)

	cases := []struct {
		name     string
		mutate   func(http.Header)
		payload  []byte
		verifyAt time.Time
	}{
		{"missing id", func(h http.Header) { h.Del("webhook-id") }, payload, now},
		{"missing timestamp", func(h http.Header) { h.Del("webhook-timestamp") }, payload, now},
		{"missing signature", func(h http.Header) { h.Del("webhook-signature") }, payload, now},
		{"bad timestamp", func(h http.Header) { h.Set("webhook-timestamp", "notanumber") }, payload, now},
		{"forged signature", func(h http.Header) { h.Set("webhook-signature", "v1,AAAA") }, payload, now},
		{"tampered payload", nil, []byte(`{"x":2}`), now},
		{"too old", nil, payload, now.Add(-StandardWebhookToleranceSec*time.Second - time.Second)},
		{"too new", nil, payload, now.Add(StandardWebhookToleranceSec*time.Second + time.Second)},
		{"at tolerance edge", nil, payload, now.Add(-StandardWebhookToleranceSec * time.Second)},
	}
	for _, tc := range cases {
		h := base.Clone()
		if tc.mutate != nil {
			tc.mutate(h)
		}
		err := s.Verify(tc.payload, h, tc.verifyAt)
		if tc.name == "at tolerance edge" {
			if err != nil {
				t.Errorf("%s: unexpected rejection: %v", tc.name, err)
			}
			continue
		}
		if err == nil {
			t.Errorf("%s: expected rejection", tc.name)
		}
	}
}

func TestVerifyWrongSecret(t *testing.T) {
	s := mustSigner(t, testSecret)
	other := mustSigner(t, testSecret2)
	payload := []byte(`{"x":1}`)
	now := time.Now()
	h := signedHeaders(t, s, "del_w", now, payload)
	if err := other.Verify(payload, h, now); err == nil {
		t.Error("signature verified under unrelated secret")
	}
}

func TestSignErrorPropagation(t *testing.T) {
	s := mustSigner(t, testSecret)
	// Force Sign failure by corrupting internal state is not possible via API;
	// instead assert ApplyHeaders surfaces Sign errors through bad msgID is N/A.
	// Verify empty-signature edge: a header with only foreign versions fails.
	h := http.Header{}
	h.Set("webhook-id", "x")
	h.Set("webhook-timestamp", fmt.Sprint(time.Now().Unix()))
	h.Set("webhook-signature", "v2,c2ln v9,AAAA")
	if err := s.Verify([]byte(`{}`), h, time.Now()); err == nil {
		t.Error("foreign signature versions accepted")
	}
}

func TestLibInterop(t *testing.T) {
	// Cross-check: library-produced headers verify through our Signer.
	wh, err := standardwebhooks.NewWebhook(testSecret)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	payload := []byte(`{"interop":true}`)
	sig, err := wh.Sign("msg_x", now, payload)
	if err != nil {
		t.Fatal(err)
	}
	h := http.Header{}
	h.Set(standardwebhooks.HeaderWebhookID, "msg_x")
	h.Set(standardwebhooks.HeaderWebhookTimestamp, fmt.Sprint(now.Unix()))
	h.Set(standardwebhooks.HeaderWebhookSignature, sig)
	s := mustSigner(t, testSecret)
	if err := s.Verify(payload, h, now); err != nil {
		t.Fatalf("interop verify: %v", err)
	}
}
