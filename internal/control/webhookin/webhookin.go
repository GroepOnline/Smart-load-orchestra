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

// SourceIngestPreviewInput carries optional sample headers and payload for
// dry-run inbound webhook normalization against a Source.
type SourceIngestPreviewInput struct {
	Headers map[string]string
	Payload map[string]any
}

// SourceIngestPreviewResult captures the dry-run normalized output for a Source.
type SourceIngestPreviewResult struct {
	SourceID           string
	TenantID           string
	SignatureScheme    string
	Vendor             domain.WebhookVendor
	CanonicalEventType string
	NormalizedEvent    webhook.IngestEvent
	TriggerMetadata    *webhook.OutboxTriggerMetadata
}

// PreparedDelivery holds the verified, normalized inbound webhook payload ready
// for idempotent outbox persistence.
type PreparedDelivery struct {
	SourceID           string
	TenantID           string
	RawDeliveryID      string
	CanonicalEventType string
	Event              webhook.IngestEvent
	RequestFingerprint map[string]any
}

// ErrKind classifies inbound webhook failures for Control Plane HTTP mapping.
type ErrKind int

const (
	ErrNone ErrKind = iota
	ErrBadRequest
	ErrUnauthorized
	ErrForbidden
	ErrUnprocessable
)

// CheckPriorityCap validates an optional numeric priority against a Source cap.
func CheckPriorityCap(cap int64, prio float64) string {
	if math.Trunc(prio) != prio || prio >= 9223372036854775808.0 || prio < -9223372036854775808.0 {
		return fmt.Sprintf("priority %.0f is outside the signed integer range", prio)
	}
	if int64(prio) > cap && cap > 0 {
		return fmt.Sprintf("priority %.0f exceeds source cron_priority_cap %d", prio, cap)
	}
	return ""
}

// PrepareSignedDelivery verifies the raw webhook signature fail-closed,
// normalizes the vendor payload, enforces tenant isolation and priority cap,
// and derives the deterministic delivery ID.
func PrepareSignedDelivery(
	ctx context.Context,
	resolver webhook.SecretResolver,
	src domain.Source,
	rawBody []byte,
	header http.Header,
	now time.Time,
) (PreparedDelivery, ErrKind, string, error) {
	var zero PreparedDelivery
	if len(rawBody) == 0 {
		return zero, ErrBadRequest, "webhook payload must be a JSON object", nil
	}
	if header == nil {
		header = make(http.Header)
	}
	secretRefs := src.EffectiveSecretRefs()
	if len(secretRefs) == 0 || !src.SignatureScheme.Valid() {
		return zero, ErrForbidden, "source is not configured with a valid inbound signature scheme and secret_refs", nil
	}
	if resolver == nil {
		return zero, ErrForbidden, "inbound webhook secret resolver is not configured", nil
	}
	secrets, err := resolver(ctx, secretRefs)
	if err != nil || len(secrets) == 0 {
		return zero, ErrUnauthorized, "failed to resolve inbound webhook signing secret", nil
	}
	var tolerance time.Duration
	if src.ReplayToleranceSec > 0 {
		tolerance = time.Duration(src.ReplayToleranceSec) * time.Second
	}
	if err := inbound.VerifyRequestSignature(src.SignatureScheme, secrets, rawBody, header, now, tolerance); err != nil {
		return zero, ErrUnauthorized, "invalid webhook signature", nil
	}
	ev, canonicalType, err := inbound.NormalizeInboundWebhook(src, header, rawBody)
	if err != nil {
		if errors.Is(err, inbound.ErrPayloadTenantMismatch) {
			return zero, ErrForbidden, err.Error(), nil
		}
		return zero, ErrBadRequest, err.Error(), err
	}
	if prio, ok, err := inbound.ExtractNumericPriority(rawBody); err == nil && ok {
		if msg := CheckPriorityCap(src.CronPriorityCap, prio); msg != "" {
			return zero, ErrUnprocessable, msg, nil
		}
	}
	rawDeliveryID := inbound.DeriveInboundDeliveryID(header, rawBody)
	return PreparedDelivery{
		SourceID:           src.ID,
		TenantID:           strings.TrimSpace(src.TenantID),
		RawDeliveryID:      rawDeliveryID,
		CanonicalEventType: canonicalType,
		Event:              ev,
		RequestFingerprint: map[string]any{
			"source_id":   src.ID,
			"delivery_id": rawDeliveryID,
			"event_type":  canonicalType,
		},
	}, ErrNone, "", nil
}

// BuildOutboxEvent constructs the domain.Event for a prepared inbound delivery.
func BuildOutboxEvent(prep PreparedDelivery, eventID string, now time.Time, shardFor func(string) int64) domain.Event {
	routingKey := prep.CanonicalEventType
	if prep.Event.Subject != "" {
		routingKey = prep.CanonicalEventType + ":" + prep.Event.Subject
	}
	return domain.Event{
		ID:            eventID,
		SchemaVersion: domain.SchemaV1,
		Revision:      1,
		CreatedAt:     now,
		UpdatedAt:     now,
		Type:          prep.CanonicalEventType,
		Provenance:    domain.EventProvenanceWebhook,
		Shard:         shardFor(routingKey),
		Data:          inbound.BuildInboundOutboxData(prep.SourceID, prep.Event, prep.RawDeliveryID, eventID, prep.TenantID),
	}
}

// PreviewSource runs dry-run inbound normalization for a persisted Source.
func PreviewSource(src domain.Source, input SourceIngestPreviewInput) (SourceIngestPreviewResult, ErrKind, string, error) {
	var zero SourceIngestPreviewResult
	payloadDoc := input.Payload
	if payloadDoc == nil {
		payloadDoc = map[string]any{}
	}
	rawPayload, err := json.Marshal(payloadDoc)
	if err != nil {
		return zero, ErrBadRequest, "invalid preview payload", err
	}
	hdr := make(http.Header, len(input.Headers))
	for k, v := range input.Headers {
		hdr.Set(k, v)
	}
	preview, err := inbound.PreviewInboundWebhook(src, hdr, rawPayload)
	if err != nil {
		if errors.Is(err, inbound.ErrPayloadTenantMismatch) {
			return zero, ErrForbidden, err.Error(), nil
		}
		return zero, ErrUnprocessable, err.Error(), err
	}
	return SourceIngestPreviewResult{
		SourceID:           preview.SourceID,
		TenantID:           preview.TenantID,
		SignatureScheme:    preview.SignatureScheme,
		Vendor:             preview.Vendor,
		CanonicalEventType: preview.CanonicalEventType,
		NormalizedEvent:    preview.NormalizedEvent,
		TriggerMetadata:    preview.TriggerMetadata,
	}, ErrNone, "", nil
}
