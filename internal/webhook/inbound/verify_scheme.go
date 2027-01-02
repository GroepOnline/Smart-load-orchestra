package inbound

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	standardwebhooks "github.com/standard-webhooks/standard-webhooks/libraries/go"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

// Vendor webhook HTTP header names (Class A protocol constants).

// HeaderLinearSignature carries the HMAC-SHA256 hex digest sent by Linear webhooks.
//
// Class A protocol constant.
// source: https://linear.app/developers/webhooks#securing-webhooks
// checked: 2027-01-01
const HeaderLinearSignature = "Linear-Signature"

// HeaderLinearDelivery carries the unique delivery identifier sent by Linear webhooks.
//
// Class A protocol constant.
// source: https://linear.app/developers/webhooks
// checked: 2027-01-01
const HeaderLinearDelivery = "Linear-Delivery"

// HeaderLinearEvent carries the event entity type header sent by Linear webhooks.
//
// Class A protocol constant.
// source: https://linear.app/developers/webhooks
// checked: 2027-01-01
const HeaderLinearEvent = "Linear-Event"

// HeaderGitHubSignature256 carries the "sha256=<hex>" HMAC-SHA256 digest sent by GitHub webhooks.
//
// Class A protocol constant.
// source: https://docs.github.com/en/webhooks/using-webhooks/validating-webhook-deliveries
// checked: 2027-01-01
const HeaderGitHubSignature256 = "X-Hub-Signature-256"

// HeaderGitHubDelivery carries the unique GUID delivery identifier sent by GitHub webhooks.
//
// Class A protocol constant.
// source: https://docs.github.com/en/webhooks/webhook-events-and-payloads#delivery-headers
// checked: 2027-01-01
const HeaderGitHubDelivery = "X-GitHub-Delivery"

// HeaderGitHubEvent carries the webhook event name sent by GitHub webhooks.
//
// Class A protocol constant.
// source: https://docs.github.com/en/webhooks/webhook-events-and-payloads#delivery-headers
// checked: 2027-01-01
const HeaderGitHubEvent = "X-GitHub-Event"

var (
	errUnsupportedSignatureScheme = errors.New("unsupported webhook signature scheme")
	errMissingSignatureHeaders    = errors.New("missing webhook signature headers")
	errNoMatchingSignature        = errors.New("no matching webhook signature")
	errTimestampTooOld            = errors.New("webhook timestamp is too old")
	errTimestampTooNew            = errors.New("webhook timestamp is too far in the future")
)

// VerifyRequestSignature verifies rawBody and header against secrets using the
// configured signature scheme and replay tolerance. It fails closed on empty
// secrets, unknown schemes, invalid signatures, or expired timestamps.
func VerifyRequestSignature(
	scheme domain.WebhookSignatureScheme,
	secrets []string,
	rawBody []byte,
	header http.Header,
	now time.Time,
	tolerance time.Duration,
) error {
	if len(secrets) == 0 {
		return webhook.ErrNoSecretRefs
	}
	if tolerance <= 0 {
		tolerance = time.Duration(webhook.StandardWebhookToleranceSec) * time.Second
	}
	switch scheme {
	case domain.WebhookSignatureStandardWebhooks:
		signer, err := webhook.NewSigner(secrets)
		if err != nil {
			return err
		}
		return signer.VerifyWithTolerance(rawBody, header, now, tolerance)
	case domain.WebhookSignatureLinear:
		return verifyLinearSignature(secrets, rawBody, header, now, tolerance)
	case domain.WebhookSignatureGitHub:
		return verifyGitHubSignature(secrets, rawBody, header)
	case domain.WebhookSignatureComposio:
		return verifyComposioSignature(secrets, rawBody, header, now, tolerance)
	case domain.WebhookSignatureBearer:
		return verifyBearerSecret(secrets, header)
	default:
		return fmt.Errorf("webhook: %w: %q", errUnsupportedSignatureScheme, scheme)
	}
}

var inboundDeliveryIDHeaders = [4]string{
	"Idempotency-Key",
	HeaderGitHubDelivery,
	standardwebhooks.HeaderWebhookID,
	HeaderLinearDelivery,
}

// DeriveInboundDeliveryID returns a deterministic delivery identifier for an
// inbound webhook request when Idempotency-Key is omitted, inspecting vendor
// delivery headers before falling back to a SHA-256 digest of rawBody.
func DeriveInboundDeliveryID(header http.Header, rawBody []byte) string {
	for _, name := range inboundDeliveryIDHeaders {
		if val := strings.TrimSpace(header.Get(name)); val != "" {
			return val
		}
	}
	sum := sha256.Sum256(rawBody)
	var out [7 + sha256.Size*2]byte
	copy(out[:7], "sha256:")
	hex.Encode(out[7:], sum[:])
	return string(out[:])
}

func verifyLinearSignature(secrets []string, rawBody []byte, header http.Header, now time.Time, tolerance time.Duration) error {
	sigHex := strings.TrimSpace(header.Get(HeaderLinearSignature))
	if sigHex == "" {
		return fmt.Errorf("webhook: %w", errMissingSignatureHeaders)
	}
	var sigBuf [sha256.Size]byte
	if !decodeSHA256Hex(sigHex, &sigBuf) {
		return fmt.Errorf("webhook: %w", errNoMatchingSignature)
	}
	if err := checkOptionalLinearTimestamp(rawBody, now, tolerance); err != nil {
		return err
	}
	var macBuf [sha256.Size]byte
	for _, secret := range secrets {
		computeHMACSHA256Into(secret, nil, rawBody, &macBuf)
		if subtle.ConstantTimeCompare(sigBuf[:], macBuf[:]) == 1 {
			return nil
		}
	}
	return fmt.Errorf("webhook: %w", errNoMatchingSignature)
}

func checkOptionalLinearTimestamp(rawBody []byte, now time.Time, tolerance time.Duration) error {
	rawTS, ok := parseOptionalLinearTimestamp(rawBody)
	if !ok {
		return nil
	}
	var ts time.Time
	// Linear emits Unix milliseconds (>= 1e12); accept Unix seconds too.
	if rawTS >= 1_000_000_000_000 {
		ts = time.UnixMilli(rawTS)
	} else {
		ts = time.Unix(rawTS, 0)
	}
	return checkReplayTolerance(ts, now, tolerance)
}

func parseOptionalLinearTimestamp(rawBody []byte) (int64, bool) {
	var envelope struct {
		WebhookTimestamp *int64 `json:"webhookTimestamp"`
	}
	if json.Unmarshal(rawBody, &envelope) != nil || envelope.WebhookTimestamp == nil {
		return 0, false
	}
	return *envelope.WebhookTimestamp, true
}

func verifyGitHubSignature(secrets []string, rawBody []byte, header http.Header) error {
	rawSig := strings.TrimSpace(header.Get(HeaderGitHubSignature256))
	sigHex, ok := strings.CutPrefix(rawSig, "sha256=")
	if !ok || sigHex == "" {
		return fmt.Errorf("webhook: %w", errMissingSignatureHeaders)
	}
	var sigBuf [sha256.Size]byte
	if !decodeSHA256Hex(sigHex, &sigBuf) {
		return fmt.Errorf("webhook: %w", errNoMatchingSignature)
	}
	var macBuf [sha256.Size]byte
	for _, secret := range secrets {
		computeHMACSHA256Into(secret, nil, rawBody, &macBuf)
		if subtle.ConstantTimeCompare(sigBuf[:], macBuf[:]) == 1 {
			return nil
		}
	}
	return fmt.Errorf("webhook: %w", errNoMatchingSignature)
}

func verifyComposioSignature(secrets []string, rawBody []byte, header http.Header, now time.Time, tolerance time.Duration) error {
	msgSig := strings.TrimSpace(header.Get(standardwebhooks.HeaderWebhookSignature))
	if msgSig == "" {
		return fmt.Errorf("webhook: %w", errMissingSignatureHeaders)
	}
	msgID := strings.TrimSpace(header.Get(standardwebhooks.HeaderWebhookID))
	msgTS := strings.TrimSpace(header.Get(standardwebhooks.HeaderWebhookTimestamp))
	if msgTS != "" {
		tsUnix, err := strconv.ParseInt(msgTS, 10, 64)
		if err != nil {
			return fmt.Errorf("webhook: parse webhook-timestamp: %w", err)
		}
		if err := checkReplayTolerance(time.Unix(tsUnix, 0), now, tolerance); err != nil {
			return err
		}
	}
	// Try Standard Webhooks v1 verification first when webhook-id & webhook-timestamp are present.
	if msgID != "" && msgTS != "" {
		if signer, err := webhook.NewSigner(secrets); err == nil {
			if err := signer.VerifyWithTolerance(rawBody, header, now, tolerance); err == nil {
				return nil
			}
		}
		var prefixBuf [128]byte
		prefix := append(prefixBuf[:0], msgID...)
		prefix = append(prefix, '.')
		prefix = append(prefix, msgTS...)
		prefix = append(prefix, '.')
		if matchComposioTokens(secrets, prefix, rawBody, msgSig) {
			return nil
		}
	}
	if matchComposioTokens(secrets, nil, rawBody, msgSig) {
		return nil
	}
	return fmt.Errorf("webhook: %w", errNoMatchingSignature)
}

func matchComposioTokens(secrets []string, prefix, payload []byte, headerVal string) bool {
	var (
		macBuf          [sha256.Size]byte
		wantB64         [3 + 44]byte
		wantHex         [sha256.Size * 2]byte
		wantPrefixedHex [7 + sha256.Size*2]byte
		tokBuf          [7 + sha256.Size*2]byte
	)
	wantB64[0], wantB64[1], wantB64[2] = 'v', '1', ','
	copy(wantPrefixedHex[:7], "sha256=")
	for _, secret := range secrets {
		computeHMACSHA256Into(secret, prefix, payload, &macBuf)
		base64.StdEncoding.Encode(wantB64[3:], macBuf[:])
		hex.Encode(wantHex[:], macBuf[:])
		copy(wantPrefixedHex[7:], wantHex[:])
		for token := range strings.FieldsSeq(headerVal) {
			switch len(token) {
			case len(wantB64):
				copy(tokBuf[:len(wantB64)], token)
				if subtle.ConstantTimeCompare(tokBuf[:len(wantB64)], wantB64[:]) == 1 {
					return true
				}
			case len(wantHex):
				copy(tokBuf[:len(wantHex)], token)
				if subtle.ConstantTimeCompare(tokBuf[:len(wantHex)], wantHex[:]) == 1 {
					return true
				}
			case len(wantPrefixedHex):
				copy(tokBuf[:len(wantPrefixedHex)], token)
				if subtle.ConstantTimeCompare(tokBuf[:len(wantPrefixedHex)], wantPrefixedHex[:]) == 1 {
					return true
				}
			}
		}
	}
	return false
}

func verifyBearerSecret(secrets []string, header http.Header) error {
	authz := strings.TrimSpace(header.Get("Authorization"))
	prefix, token, ok := strings.Cut(authz, " ")
	if !ok || !strings.EqualFold(prefix, "Bearer") {
		return fmt.Errorf("webhook: %w", errMissingSignatureHeaders)
	}
	token = strings.TrimSpace(token)
	if token == "" {
		return fmt.Errorf("webhook: %w", errMissingSignatureHeaders)
	}
	tokenBytes := []byte(token)
	for _, secret := range secrets {
		if subtle.ConstantTimeCompare(tokenBytes, []byte(secret)) == 1 {
			return nil
		}
	}
	return fmt.Errorf("webhook: %w", errNoMatchingSignature)
}

func decodeSHA256Hex(sigHex string, dst *[sha256.Size]byte) bool {
	if len(sigHex) != sha256.Size*2 {
		return false
	}
	var src [sha256.Size * 2]byte
	copy(src[:], sigHex)
	n, err := hex.Decode(dst[:], src[:])
	return err == nil && n == sha256.Size
}

func computeHMACSHA256Into(key string, prefix, payload []byte, dst *[sha256.Size]byte) {
	mac := hmac.New(sha256.New, []byte(key))
	if len(prefix) > 0 {
		_, _ = mac.Write(prefix)
	}
	_, _ = mac.Write(payload)
	mac.Sum(dst[:0])
}

func checkReplayTolerance(ts, now time.Time, tolerance time.Duration) error {
	switch delta := now.Sub(ts); {
	case delta > tolerance:
		return fmt.Errorf("webhook: %w", errTimestampTooOld)
	case delta < -tolerance:
		return fmt.Errorf("webhook: %w", errTimestampTooNew)
	default:
		return nil
	}
}
