package webhook

import (
	"crypto/hmac"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	standardwebhooks "github.com/standard-webhooks/standard-webhooks/libraries/go"
)

var (
	errMissingSignatureHeaders = errors.New("missing required webhook signature headers")
	errTimestampTooOld         = errors.New("webhook timestamp outside tolerance (too old)")
	errTimestampTooNew         = errors.New("webhook timestamp outside tolerance (too new)")
	errNoMatchingSignature     = errors.New("no matching webhook signature found")
)

// Signer produces and verifies Standard Webhooks v1 signatures. It holds one or
// more signing keys so that secret rotation can dual-sign every delivery: the
// receiver accepts the message as long as any currently active secret verifies.
type Signer struct {
	keys []*standardwebhooks.Webhook
}

// NewSigner builds a Signer from resolved secret material. Each secret must be
// a base64-encoded key, optionally carrying the "whsec_" prefix defined by the
// specification. At least one secret is required; duplicates are kept so that
// dual-signing during rotation is explicit rather than deduplicated.
func NewSigner(secrets []string) (*Signer, error) {
	if len(secrets) == 0 {
		return nil, fmt.Errorf("webhook: at least one signing secret is required")
	}
	keys := make([]*standardwebhooks.Webhook, 0, len(secrets))
	for i, secret := range secrets {
		wh, err := standardwebhooks.NewWebhook(secret)
		if err != nil {
			return nil, fmt.Errorf("webhook: invalid signing secret at index %d: %w", i, err)
		}
		keys = append(keys, wh)
	}
	return &Signer{keys: keys}, nil
}

// Sign returns the webhook-signature header value for msgID/payload at
// timestamp ts. With multiple active secrets the result is a space-separated
// list of versioned signatures ("v1,<sig1> v1,<sig2>"), which is the
// dual-signing form receivers use during key rotation.
func (s *Signer) Sign(msgID string, ts time.Time, payload []byte) (string, error) {
	sigs := make([]string, 0, len(s.keys))
	for _, key := range s.keys {
		sig, err := key.Sign(msgID, ts, payload)
		if err != nil {
			return "", fmt.Errorf("webhook: sign message %q: %w", msgID, err)
		}
		sigs = append(sigs, sig)
	}
	return strings.Join(sigs, " "), nil
}

// ApplyHeaders writes the three Standard Webhooks v1 headers (webhook-id,
// webhook-timestamp, webhook-signature) onto h for the given message.
func (s *Signer) ApplyHeaders(h http.Header, msgID string, ts time.Time, payload []byte) error {
	signature, err := s.Sign(msgID, ts, payload)
	if err != nil {
		return err
	}
	h.Set(standardwebhooks.HeaderWebhookID, msgID)
	h.Set(standardwebhooks.HeaderWebhookTimestamp, strconv.FormatInt(ts.Unix(), 10))
	h.Set(standardwebhooks.HeaderWebhookSignature, signature)
	return nil
}

// Verify checks payload against the Standard Webhooks v1 headers in h using
// any active secret, enforcing the default replay window around now.
func (s *Signer) Verify(payload []byte, h http.Header, now time.Time) error {
	return s.VerifyWithTolerance(payload, h, now, time.Duration(StandardWebhookToleranceSec)*time.Second)
}

// VerifyWithTolerance checks payload against the Standard Webhooks v1 headers
// in h using any active secret, enforcing tolerance around now (defaulting to
// StandardWebhookToleranceSec when tolerance <= 0).
func (s *Signer) VerifyWithTolerance(payload []byte, h http.Header, now time.Time, tolerance time.Duration) error {
	if tolerance <= 0 {
		tolerance = time.Duration(StandardWebhookToleranceSec) * time.Second
	}
	msgID := h.Get(standardwebhooks.HeaderWebhookID)
	msgSignature := h.Get(standardwebhooks.HeaderWebhookSignature)
	msgTimestamp := h.Get(standardwebhooks.HeaderWebhookTimestamp)
	if msgID == "" || msgSignature == "" || msgTimestamp == "" {
		return fmt.Errorf("webhook: %w", errMissingSignatureHeaders)
	}
	tsUnix, err := strconv.ParseInt(msgTimestamp, 10, 64)
	if err != nil {
		return fmt.Errorf("webhook: parse webhook-timestamp: %w", err)
	}
	ts := time.Unix(tsUnix, 0)
	switch delta := now.Sub(ts); {
	case delta > tolerance:
		return fmt.Errorf("webhook: %w", errTimestampTooOld)
	case delta < -tolerance:
		return fmt.Errorf("webhook: %w", errTimestampTooNew)
	}
	for _, key := range s.keys {
		expected, err := key.Sign(msgID, ts, payload)
		if err != nil {
			return fmt.Errorf("webhook: verify message %q: %w", msgID, err)
		}
		for token := range strings.FieldsSeq(msgSignature) {
			if hmac.Equal([]byte(token), []byte(expected)) {
				return nil
			}
		}
	}
	return fmt.Errorf("webhook: %w", errNoMatchingSignature)
}
