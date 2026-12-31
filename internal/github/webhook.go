package github

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
)

// Verification failures returned by VerifySignature and VerifyRequest.
// Callers match them with errors.Is.
var (
	ErrMissingSignature   = errors.New("missing X-Hub-Signature-256 header")
	ErrMalformedSignature = errors.New("malformed X-Hub-Signature-256 header")
	ErrSignatureMismatch  = errors.New("webhook signature mismatch")
	ErrMissingSecret      = errors.New("webhook secret is empty")
	ErrPayloadTooLarge    = errors.New("webhook payload exceeds the maximum size")
)

// isLowerHex reports whether s consists solely of lowercase hex digits.
func isLowerHex(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// VerifySignature authenticates payload against the X-Hub-Signature-256
// header value ("sha256=<hex HMAC-SHA256>") using secret. The comparison
// is constant-time. Parsing is strict: the header must match the exact
// format GitHub sends — the sha256= scheme followed by exactly 64
// lowercase hex digits, no surrounding or embedded whitespace — and any
// deviation is rejected as malformed. Missing, malformed and mismatched
// signatures are rejected with distinct sentinel errors. An empty secret
// fails closed.
func VerifySignature(payload []byte, signatureHeader string, secret []byte) error {
	if len(secret) == 0 {
		return ErrMissingSecret
	}
	if signatureHeader == "" {
		return ErrMissingSignature
	}
	hexDigest, ok := strings.CutPrefix(signatureHeader, signatureScheme)
	if !ok || len(hexDigest) != 2*sha256.Size || !isLowerHex(hexDigest) {
		return ErrMalformedSignature
	}
	mac, err := hex.DecodeString(hexDigest)
	if err != nil || len(mac) != sha256.Size {
		return ErrMalformedSignature
	}
	sum := hmac.New(sha256.New, secret)
	if _, err := sum.Write(payload); err != nil {
		return fmt.Errorf("compute webhook signature: %w", err)
	}
	if !hmac.Equal(sum.Sum(nil), mac) {
		return ErrSignatureMismatch
	}
	return nil
}

// VerifyRequest reads r.Body, verifies the X-Hub-Signature-256 signature
// and returns the raw payload for downstream processing. The body is read
// pre-authentication but bounded to MaxWebhookBodyBytes; a larger body is
// rejected with ErrPayloadTooLarge before any signature work. A nil
// request or nil body yields an error; the payload is returned unparsed.
func VerifyRequest(r *http.Request, secret []byte) ([]byte, error) {
	if r == nil || r.Body == nil {
		return nil, errors.New("webhook request requires a body")
	}
	payload, err := io.ReadAll(io.LimitReader(r.Body, MaxWebhookBodyBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read webhook body: %w", err)
	}
	if len(payload) > MaxWebhookBodyBytes {
		return nil, ErrPayloadTooLarge
	}
	if err := VerifySignature(payload, r.Header.Get(HeaderSignature256), secret); err != nil {
		return nil, err
	}
	return payload, nil
}

// EventType returns the X-GitHub-Event header value.
func EventType(r *http.Request) string {
	return r.Header.Get(HeaderEvent)
}

// DeliveryID returns the X-GitHub-Delivery header value.
func DeliveryID(r *http.Request) string {
	return r.Header.Get(HeaderDeliveryID)
}
