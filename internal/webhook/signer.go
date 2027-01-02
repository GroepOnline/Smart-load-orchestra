package webhook

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"hash"
	"net/http"
	"net/textproto"
	"strconv"
	"strings"
	"sync"
	"time"

	standardwebhooks "github.com/standard-webhooks/standard-webhooks/libraries/go"
)

var (
	errMissingSignatureHeaders = errors.New("missing required webhook signature headers")
	errTimestampTooOld         = errors.New("webhook timestamp outside tolerance (too old)")
	errTimestampTooNew         = errors.New("webhook timestamp outside tolerance (too new)")
	errNoMatchingSignature     = errors.New("no matching webhook signature found")

	canonicalHeaderWebhookID        = textproto.CanonicalMIMEHeaderKey(standardwebhooks.HeaderWebhookID)
	canonicalHeaderWebhookTimestamp = textproto.CanonicalMIMEHeaderKey(standardwebhooks.HeaderWebhookTimestamp)
	canonicalHeaderWebhookSignature = textproto.CanonicalMIMEHeaderKey(standardwebhooks.HeaderWebhookSignature)
)

// Standard Webhooks v1 protocol constants (Class A).
// source: https://github.com/standard-webhooks/standard-webhooks/blob/main/spec/standard-webhooks.md
// checked: 2027-01-02
const (
	standardWebhookV1SigLen     = 47
	standardWebhookSecretPrefix = "whsec_"
)

type signerKey struct{ pool sync.Pool }

func newSignerKey(rawKey []byte) *signerKey {
	keyCopy := append([]byte(nil), rawKey...)
	return &signerKey{pool: sync.Pool{New: func() any { return hmac.New(sha256.New, keyCopy) }}}
}

func (k *signerKey) signInto(prefix, payload []byte, dst *[standardWebhookV1SigLen]byte) {
	mac, _ := k.pool.Get().(hash.Hash)
	mac.Reset()
	_, _ = mac.Write(prefix)
	_, _ = mac.Write(payload)
	var sumBuf [sha256.Size]byte
	sum := mac.Sum(sumBuf[:0])
	k.pool.Put(mac)
	dst[0], dst[1], dst[2] = 'v', '1', ','
	base64.StdEncoding.Encode(dst[3:], sum)
}

// Signer produces and verifies Standard Webhooks v1 signatures with optional dual-signing.
type Signer struct{ keys []*signerKey }

// NewSigner builds a Signer from base64-encoded secrets (optionally prefixed with "whsec_").
func NewSigner(secrets []string) (*Signer, error) {
	if len(secrets) == 0 {
		return nil, fmt.Errorf("webhook: at least one signing secret is required")
	}
	keys := make([]*signerKey, 0, len(secrets))
	for i, secret := range secrets {
		raw, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(secret, standardWebhookSecretPrefix))
		if err != nil {
			return nil, fmt.Errorf("webhook: invalid signing secret at index %d: unable to create webhook, err: %w", i, err)
		}
		if len(raw) == 0 {
			return nil, fmt.Errorf("webhook: invalid signing secret at index %d: %w", i, standardwebhooks.ErrEmptySecret)
		}
		keys = append(keys, newSignerKey(raw))
	}
	return &Signer{keys: keys}, nil
}

// Sign returns the space-separated Standard Webhooks v1 signature header value.
func (s *Signer) Sign(msgID string, ts time.Time, payload []byte) (string, error) {
	if len(s.keys) == 0 {
		return "", fmt.Errorf("webhook: at least one signing secret is required")
	}
	var prefixBuf [128]byte
	prefix := append(strconv.AppendInt(append(append(prefixBuf[:0], msgID...), '.'), ts.Unix(), 10), '.')
	var sig [standardWebhookV1SigLen]byte
	if len(s.keys) == 1 {
		s.keys[0].signInto(prefix, payload, &sig)
		return string(sig[:]), nil
	}
	out := make([]byte, 0, len(s.keys)*(standardWebhookV1SigLen+1)-1)
	for i, key := range s.keys {
		if i > 0 {
			out = append(out, ' ')
		}
		key.signInto(prefix, payload, &sig)
		out = append(out, sig[:]...)
	}
	return string(out), nil
}

// ApplyHeaders writes webhook-id, webhook-timestamp, and webhook-signature onto h.
func (s *Signer) ApplyHeaders(h http.Header, msgID string, ts time.Time, payload []byte) error {
	signature, err := s.Sign(msgID, ts, payload)
	if err != nil {
		return err
	}
	h[canonicalHeaderWebhookID], h[canonicalHeaderWebhookTimestamp], h[canonicalHeaderWebhookSignature] = []string{msgID}, []string{strconv.FormatInt(ts.Unix(), 10)}, []string{signature}
	return nil
}

// Verify checks payload against Standard Webhooks v1 headers using the default replay window.
func (s *Signer) Verify(payload []byte, h http.Header, now time.Time) error {
	return s.VerifyWithTolerance(payload, h, now, time.Duration(StandardWebhookToleranceSec)*time.Second)
}

func firstHeader(h http.Header, k string) string {
	if vals := h[k]; len(vals) > 0 {
		return vals[0]
	}
	return ""
}

// VerifyWithTolerance checks payload against Standard Webhooks v1 headers within tolerance.
func (s *Signer) VerifyWithTolerance(payload []byte, h http.Header, now time.Time, tolerance time.Duration) error {
	msgID, msgSignature, msgTimestamp := firstHeader(h, canonicalHeaderWebhookID), firstHeader(h, canonicalHeaderWebhookSignature), firstHeader(h, canonicalHeaderWebhookTimestamp)
	if msgID == "" || msgSignature == "" || msgTimestamp == "" {
		return fmt.Errorf("webhook: %w", errMissingSignatureHeaders)
	}
	tsUnix, err := strconv.ParseInt(msgTimestamp, 10, 64)
	if err != nil {
		return fmt.Errorf("webhook: parse webhook-timestamp: %w", err)
	}
	if tolerance <= 0 {
		tolerance = time.Duration(StandardWebhookToleranceSec) * time.Second
	}
	switch delta := now.Sub(time.Unix(tsUnix, 0)); {
	case delta > tolerance:
		return fmt.Errorf("webhook: %w", errTimestampTooOld)
	case delta < -tolerance:
		return fmt.Errorf("webhook: %w", errTimestampTooNew)
	}
	var prefixBuf [128]byte
	prefix := append(strconv.AppendInt(append(append(prefixBuf[:0], msgID...), '.'), tsUnix, 10), '.')
	var expected, tokBuf [standardWebhookV1SigLen]byte
	for _, key := range s.keys {
		key.signInto(prefix, payload, &expected)
		for token := range strings.FieldsSeq(msgSignature) {
			if len(token) == standardWebhookV1SigLen {
				copy(tokBuf[:], token)
				if subtle.ConstantTimeCompare(tokBuf[:], expected[:]) == 1 {
					return nil
				}
			}
		}
	}
	return fmt.Errorf("webhook: %w", errNoMatchingSignature)
}
