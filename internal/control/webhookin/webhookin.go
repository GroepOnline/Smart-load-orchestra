package webhookin

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook/inbound"
)

// ErrorKind classifies inbound webhook failures for Control Plane HTTP mapping.
type ErrorKind uint8

const (
	ErrBadRequest ErrorKind = iota + 1
	ErrUnauthorized
	ErrForbidden
	ErrUnprocessable
	ErrServiceUnavailable
)

// Error carries a classified inbound webhook failure without exposing secrets.
type Error struct {
	Kind   ErrorKind
	Detail string
	Err    error
}

func (e *Error) Error() string { return e.Detail }
func (e *Error) Unwrap() error { return e.Err }

// Request carries raw HTTP inputs for POST /v1/control/webhooks/in/{sourceId}.
type Request struct {
	SourceID       string
	RawBody        []byte
	Headers        http.Header
	IdempotencyKey string
}

// PreviewInput carries optional sample payload and headers for dry-run preview.
type PreviewInput struct {
	Headers map[string]string
	Payload map[string]any
}

// PreviewResult captures the normalized IngestEvent and outbox metadata for a Source.
type PreviewResult struct {
	SourceID      string
	TenantID      string
	Provider      domain.SourceIngestProvider
	CanonicalType string
	Event         webhook.IngestEvent
	OutboxData    map[string]any
	TriggerReady  bool
}

// PreparedDelivery holds verified, normalized webhook data ready for outbox append.
type PreparedDelivery struct {
	IdempotencyKey string
	TenantID       string
	CanonicalType  string
	Event          webhook.IngestEvent
	OutboxData     map[string]any
}

// VerifyAndNormalize verifies the raw inbound webhook signature against src's
// resolved secret_refs, normalizes vendor payloads, enforces tenant and priority
// invariants, and derives a deterministic delivery idempotency key.
func VerifyAndNormalize(
	ctx context.Context,
	src domain.Source,
	resolver webhook.SecretResolver,
	now time.Time,
	req Request,
) (PreparedDelivery, error) {
	var zero PreparedDelivery
	secretRefs := src.EffectiveSecretRefs()
	if !src.SignatureScheme.Valid() || len(secretRefs) == 0 {
		return zero, &Error{Kind: ErrForbidden, Detail: "source is not configured with a valid signature scheme and secret references"}
	}
	if resolver == nil {
		return zero, &Error{Kind: ErrServiceUnavailable, Detail: "webhook secret resolver is not configured"}
	}
	secrets, err := resolver(ctx, secretRefs)
	if err != nil {
		return zero, &Error{Kind: ErrUnauthorized, Detail: "webhook signing secret resolution failed"}
	}
	tolerance := time.Duration(src.ReplayToleranceSec) * time.Second
	if err := inbound.VerifySourceRequest(src.SignatureScheme, secrets, req.RawBody, req.Headers, now, tolerance); err != nil {
		return zero, &Error{Kind: ErrUnauthorized, Detail: "invalid webhook signature"}
	}
	normalized, err := inbound.NormalizeWebhook(src, req.RawBody, req.Headers)
	if err != nil {
		if errors.Is(err, inbound.ErrCrossTenantPayload) {
			return zero, &Error{Kind: ErrForbidden, Detail: "webhook payload tenant does not match source tenant"}
		}
		return zero, &Error{Kind: ErrBadRequest, Detail: err.Error(), Err: err}
	}
	if err := validatePriorityCap(src, normalized.Priority); err != nil {
		return zero, err
	}
	idemKey := strings.TrimSpace(req.IdempotencyKey)
	if idemKey == "" {
		idemKey = inbound.DeriveWebhookDeliveryID(req.SourceID, req.Headers, req.RawBody)
	}
	return PreparedDelivery{
		IdempotencyKey: idemKey,
		TenantID:       strings.TrimSpace(src.TenantID),
		CanonicalType:  normalized.CanonicalType,
		Event:          normalized.Event,
		OutboxData:     normalized.OutboxData,
	}, nil
}

// AttachTriggerMetadata attaches _chef_webhook_trigger bound solely to src.TenantID.
func AttachTriggerMetadata(src domain.Source, prepared PreparedDelivery) map[string]any {
	data := prepared.OutboxData
	if tenantID := strings.TrimSpace(src.TenantID); tenantID != "" {
		data[webhook.OutboxTriggerMetaKey] = webhook.OutboxTriggerMetadata{
			AuthorizedTenantID: tenantID,
			RawSource:          prepared.Event.Source,
			RawType:            prepared.Event.Type,
			Subject:            prepared.Event.Subject,
			Label:              prepared.Event.Label,
		}
	}
	return data
}

// Preview normalizes a sample payload and headers against src without persisting events.
func Preview(src domain.Source, input PreviewInput) (PreviewResult, error) {
	var zero PreviewResult
	payloadDoc := input.Payload
	if payloadDoc == nil {
		payloadDoc = map[string]any{
			"source": "preview",
			"type":   "webhook.sample",
		}
	}
	rawBody, err := json.Marshal(payloadDoc)
	if err != nil {
		return zero, &Error{Kind: ErrBadRequest, Detail: "invalid preview payload", Err: err}
	}
	header := http.Header{}
	for k, v := range input.Headers {
		if strings.TrimSpace(k) != "" {
			header.Set(k, v)
		}
	}
	preview, err := inbound.PreviewWebhook(src, rawBody, header)
	if err != nil {
		if errors.Is(err, inbound.ErrCrossTenantPayload) {
			return zero, &Error{Kind: ErrForbidden, Detail: "webhook payload tenant does not match source tenant"}
		}
		return zero, &Error{Kind: ErrBadRequest, Detail: err.Error(), Err: err}
	}
	tenantID := strings.TrimSpace(src.TenantID)
	triggerReady := tenantID != "" && src.SignatureScheme.Valid() && len(src.EffectiveSecretRefs()) > 0
	return PreviewResult{
		SourceID:      src.ID,
		TenantID:      tenantID,
		Provider:      preview.Provider,
		CanonicalType: preview.CanonicalType,
		Event:         preview.Event,
		OutboxData:    preview.OutboxData,
		TriggerReady:  triggerReady,
	}, nil
}

func validatePriorityCap(src domain.Source, priority *float64) error {
	if priority == nil {
		return nil
	}
	prio := *priority
	if math.Trunc(prio) != prio || prio >= 9223372036854775808.0 || prio < -9223372036854775808.0 {
		return &Error{Kind: ErrUnprocessable, Detail: fmt.Sprintf("priority %.0f is outside the signed integer range", prio)}
	}
	if int64(prio) > src.CronPriorityCap && src.CronPriorityCap > 0 {
		return &Error{Kind: ErrUnprocessable, Detail: fmt.Sprintf("priority %.0f exceeds source cron_priority_cap %d", prio, src.CronPriorityCap)}
	}
	return nil
}
