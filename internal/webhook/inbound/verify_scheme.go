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

// HeaderLinearSignature carries the HMAC-SHA256 hex digest sent by Linear webhooks.
//
// Class A protocol constant.
// source: https://linear.app/developers/webhooks
// checked: 2027-01-01
const HeaderLinearSignature = "Linear-Signature"

// HeaderLinearDelivery carries Linear's unique delivery identifier header.
//
// Class A protocol constant.
// source: https://linear.app/developers/webhooks
// checked: 2027-01-01
const HeaderLinearDelivery = "Linear-Delivery"

// HeaderGitHubSignature256 carries GitHub's sha256=<hex> HMAC-SHA256 signature.
//
// Class A protocol constant.
// source: https://docs.github.com/en/webhooks/using-webhooks/validating-webhook-deliveries
// checked: 2027-01-01
const HeaderGitHubSignature256 = "X-Hub-Signature-256"

// HeaderGitHubDelivery carries GitHub's unique delivery UUID header.
//
// Class A protocol constant.
// source: https://docs.github.com/en/webhooks/webhook-events-and-payloads#delivery-headers
// checked: 2027-01-01
const HeaderGitHubDelivery = "X-GitHub-Delivery"

// HeaderGitHubEvent carries GitHub's event name header.
//
// Class A protocol constant.
// source: https://docs.github.com/en/webhooks/webhook-events-and-payloads#delivery-headers
// checked: 2027-01-01
const HeaderGitHubEvent = "X-GitHub-Event"

// githubSignaturePrefix is the required prefix on GitHub X-Hub-Signature-256 values.
//
// Class A protocol constant.
// source: https://docs.github.com/en/webhooks/using-webhooks/validating-webhook-deliveries
// checked: 2027-01-01
const githubSignaturePrefix = "sha256="

// standardWebhookV1Prefix is the version prefix for Standard Webhooks v1 signatures.
//
// Class A protocol constant.
// source: https://github.com/standard-webhooks/standard-webhooks/blob/main/spec/standard-webhooks.md
// checked: 2027-01-01
const standardWebhookV1Prefix = "v1,"

var (
	errMissingSignatureHeaders    = errors.New("missing required webhook signature headers")
	errTimestampTooOld            = errors.New("webhook timestamp outside tolerance (too old)")
	errTimestampTooNew            = errors.New("webhook timestamp outside tolerance (too new)")
	errNoMatchingSignature        = errors.New("no matching webhook signature found")
	errUnsupportedSignatureScheme = errors.New("unsupported webhook signature scheme")
	errInvalidSignatureFormat     = errors.New("malformed webhook signature header")
	errInvalidBearerToken         = errors.New("invalid webhook bearer token")
)

// VerifySourceRequest verifies rawBody and HTTP headers against scheme using
// resolved signing secrets and replay tolerance. Verification fails closed when
// scheme is empty/unknown, secrets are empty, or no active secret matches.
func VerifySourceRequest(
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
	case domain.WebhookSignatureStandardWebhooks, domain.WebhookSignatureChefGroepStatus:
		return verifyStandardWebhooks(secrets, rawBody, header, now, tolerance)
	case domain.WebhookSignatureLinear:
		return verifyLinearSignature(secrets, rawBody, header, now, tolerance)
	case domain.WebhookSignatureGitHub:
		return verifyGitHubSignature(secrets, rawBody, header)
	case domain.WebhookSignatureComposio:
		return verifyComposioSignature(secrets, rawBody, header, now, tolerance)
	case domain.WebhookSignatureBearer:
		return verifyBearerSecret(secrets, header)
	default:
		return fmt.Errorf("webhook: %w", errUnsupportedSignatureScheme)
	}
}

func verifyStandardWebhooks(secrets []string, rawBody []byte, header http.Header, now time.Time, tolerance time.Duration) error {
	signer, err := webhook.NewSigner(secrets)
	if err != nil {
		return err
	}
	return signer.VerifyWithTolerance(rawBody, header, now, tolerance)
}

func verifyLinearSignature(secrets []string, rawBody []byte, header http.Header, now time.Time, tolerance time.Duration) error {
	sigHex := strings.TrimSpace(header.Get(HeaderLinearSignature))
	if sigHex == "" {
		return fmt.Errorf("webhook: %w", errMissingSignatureHeaders)
	}
	sigBytes, err := hex.DecodeString(sigHex)
	if err != nil || len(sigBytes) != sha256.Size {
		return fmt.Errorf("webhook: %w", errInvalidSignatureFormat)
	}
	if !matchesRawHMACSHA256(secrets, rawBody, sigBytes) {
		return fmt.Errorf("webhook: %w", errNoMatchingSignature)
	}
	return verifyLinearTimestamp(rawBody, now, tolerance)
}

func verifyLinearTimestamp(rawBody []byte, now time.Time, tolerance time.Duration) error {
	var envelope struct {
		WebhookTimestamp *int64 `json:"webhookTimestamp"`
	}
	if err := json.Unmarshal(rawBody, &envelope); err != nil || envelope.WebhookTimestamp == nil {
		return nil
	}
	ts := time.UnixMilli(*envelope.WebhookTimestamp)
	switch delta := now.Sub(ts); {
	case delta > tolerance:
		return fmt.Errorf("webhook: %w", errTimestampTooOld)
	case delta < -tolerance:
		return fmt.Errorf("webhook: %w", errTimestampTooNew)
	default:
		return nil
	}
}

func verifyGitHubSignature(secrets []string, rawBody []byte, header http.Header) error {
	rawSig := strings.TrimSpace(header.Get(HeaderGitHubSignature256))
	if rawSig == "" {
		return fmt.Errorf("webhook: %w", errMissingSignatureHeaders)
	}
	hexDigest, ok := strings.CutPrefix(rawSig, githubSignaturePrefix)
	if !ok {
		return fmt.Errorf("webhook: %w", errInvalidSignatureFormat)
	}
	sigBytes, err := hex.DecodeString(hexDigest)
	if err != nil || len(sigBytes) != sha256.Size {
		return fmt.Errorf("webhook: %w", errInvalidSignatureFormat)
	}
	if !matchesRawHMACSHA256(secrets, rawBody, sigBytes) {
		return fmt.Errorf("webhook: %w", errNoMatchingSignature)
	}
	return nil
}

func verifyComposioSignature(secrets []string, rawBody []byte, header http.Header, now time.Time, tolerance time.Duration) error {
	msgID := strings.TrimSpace(header.Get(standardwebhooks.HeaderWebhookID))
	msgTimestamp := strings.TrimSpace(header.Get(standardwebhooks.HeaderWebhookTimestamp))
	msgSignature := strings.TrimSpace(header.Get(standardwebhooks.HeaderWebhookSignature))
	if msgID == "" || msgTimestamp == "" || msgSignature == "" {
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
	signedPayload := make([]byte, 0, len(msgID)+len(msgTimestamp)+len(rawBody)+2)
	signedPayload = append(signedPayload, msgID...)
	signedPayload = append(signedPayload, '.')
	signedPayload = append(signedPayload, msgTimestamp...)
	signedPayload = append(signedPayload, '.')
	signedPayload = append(signedPayload, rawBody...)

	for _, secret := range secrets {
		if matchesComposioSecret(secret, msgID, ts, rawBody, signedPayload, msgSignature) {
			return nil
		}
	}
	return fmt.Errorf("webhook: %w", errNoMatchingSignature)
}

func matchesComposioSecret(secret, msgID string, ts time.Time, rawBody, signedPayload []byte, msgSignature string) bool {
	if wh, err := standardwebhooks.NewWebhook(secret); err == nil {
		if expected, err := wh.Sign(msgID, ts, rawBody); err == nil {
			for token := range strings.FieldsSeq(msgSignature) {
				if hmac.Equal([]byte(token), []byte(expected)) {
					return true
				}
			}
		}
	}
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(signedPayload)
	rawExpected := standardWebhookV1Prefix + base64.StdEncoding.EncodeToString(mac.Sum(nil))
	for token := range strings.FieldsSeq(msgSignature) {
		if hmac.Equal([]byte(token), []byte(rawExpected)) {
			return true
		}
	}
	return false
}

func verifyBearerSecret(secrets []string, header http.Header) error {
	authz := strings.TrimSpace(header.Get("Authorization"))
	prefix, token, ok := strings.Cut(authz, " ")
	if !ok || !strings.EqualFold(prefix, "Bearer") {
		return fmt.Errorf("webhook: %w", errInvalidBearerToken)
	}
	token = strings.TrimSpace(token)
	if token == "" {
		return fmt.Errorf("webhook: %w", errInvalidBearerToken)
	}
	for _, secret := range secrets {
		if subtle.ConstantTimeCompare([]byte(token), []byte(secret)) == 1 {
			return nil
		}
	}
	return fmt.Errorf("webhook: %w", errInvalidBearerToken)
}

func matchesRawHMACSHA256(secrets []string, payload, sigBytes []byte) bool {
	for _, secret := range secrets {
		mac := hmac.New(sha256.New, []byte(secret))
		_, _ = mac.Write(payload)
		if hmac.Equal(mac.Sum(nil), sigBytes) {
			return true
		}
	}
	return false
}

// DeriveWebhookDeliveryID returns a deterministic idempotency key from an
// explicit Idempotency-Key header or vendor delivery headers (X-GitHub-Delivery,
// webhook-id, Linear-Delivery), falling back to a SHA-256 digest of sourceID
// and rawBody.
func DeriveWebhookDeliveryID(sourceID string, header http.Header, rawBody []byte) string {
	for _, key := range []string{
		"Idempotency-Key",
		HeaderGitHubDelivery,
		standardwebhooks.HeaderWebhookID,
		HeaderLinearDelivery,
	} {
		if val := strings.TrimSpace(header.Get(key)); val != "" {
			return val
		}
	}
	h := sha256.New()
	_, _ = h.Write([]byte(sourceID))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write(rawBody)
	return "sha256:" + hex.EncodeToString(h.Sum(nil))
}
