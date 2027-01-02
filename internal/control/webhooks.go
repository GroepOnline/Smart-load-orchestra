package control

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/control/webhookin"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// InboundWebhookRequest, SourceIngestPreviewInput, SourceIngestPreviewResult,
// WebhookPreviewInput, and WebhookPreviewResult alias webhookin types.
type (
	InboundWebhookRequest     = webhookin.Request
	SourceIngestPreviewInput  = webhookin.PreviewInput
	SourceIngestPreviewResult = webhookin.PreviewResult
	WebhookPreviewInput       = webhookin.OutboundPreviewInput
	WebhookPreviewResult      = webhookin.OutboundPreviewResult
)

const (
	webhookPingEventType      = "webhook.ping"
	webhookProbeMaxErrorBytes = 512
	webhookProbeMaxSnipBytes  = 512
)

type webhookPingPayload struct {
	EventType      string `json:"event_type"`
	DeliveryID     string `json:"delivery_id"`
	SubscriptionID string `json:"subscription_id"`
	SentAt         string `json:"sent_at"`
}

// TestWebhookDestination sends one synchronous, signed webhook.ping delivery to
// a registered WebhookDestination without retries and without dead-lettering.
func (s *registrationLeaseService) TestWebhookDestination(ctx context.Context, opts MutateOptions, id string) (WebhookProbeResult, error) {
	var zero WebhookProbeResult
	if err := domain.ValidateEntityID(domain.KindWebhookDestination, id); err != nil {
		return zero, badRequest(err.Error(), err)
	}
	res, err := runIdempotent(ctx, s.svc, opts, "webhook:test", id, map[string]string{"id": id}, id, "",
		func(ctx context.Context, _ string, _ bool) (idemOutcome[WebhookProbeResult], error) {
			var out idemOutcome[WebhookProbeResult]
			sub, _, err := getEntity[domain.WebhookDestination](ctx, s.svc, domain.KindWebhookDestination, id)
			if err != nil {
				return out, beforeSideEffects(err)
			}
			if s.svc.deps.WebhookProber == nil {
				return out, beforeSideEffects(serviceUnavailable("webhook prober is not configured", nil))
			}
			deliveryID := sagaEventID(opts, "webhook:test", id)
			payload, err := json.Marshal(webhookPingPayload{
				EventType:      webhookPingEventType,
				DeliveryID:     deliveryID,
				SubscriptionID: sub.ID,
				SentAt:         s.svc.nowUTC().Format(time.RFC3339Nano),
			})
			if err != nil {
				return out, beforeSideEffects(err)
			}
			start := s.svc.nowUTC()
			probeRes, err := s.svc.deps.WebhookProber.ProbeWebhook(ctx, sub, deliveryID, payload)
			if err != nil {
				return out, translateError(err)
			}
			probeRes.DeliveryID = deliveryID
			probeRes.EventType = webhookPingEventType
			if probeRes.LatencyMS <= 0 {
				probeRes.LatencyMS = max(s.svc.nowUTC().Sub(start).Milliseconds(), 0)
			}
			probeRes.Error = webhookin.BoundProbeDiagnostic(probeRes.Error, webhookProbeMaxErrorBytes)
			probeRes.ResponseSnippet = webhookin.BoundProbeDiagnostic(probeRes.ResponseSnippet, webhookProbeMaxSnipBytes)
			return idemOutcome[WebhookProbeResult]{Value: probeRes, Status: 200}, nil
		})
	if err != nil {
		return zero, err
	}
	return res.Value, nil
}

// PreviewWebhookDestination renders the destination's declarative connector
// template envelope and flattened template variables without outbound HTTP.
func (s *registrationLeaseService) PreviewWebhookDestination(ctx context.Context, id string, input WebhookPreviewInput) (WebhookPreviewResult, error) {
	if err := domain.ValidateEntityID(domain.KindWebhookDestination, id); err != nil {
		return WebhookPreviewResult{}, badRequest(err.Error(), err)
	}
	sub, _, err := getEntity[domain.WebhookDestination](ctx, s.svc, domain.KindWebhookDestination, id)
	if err != nil {
		return WebhookPreviewResult{}, err
	}
	res, err := webhookin.RenderOutboundPreview(sub, input)
	if err != nil {
		return WebhookPreviewResult{}, mapWebhookInError(err)
	}
	return res, nil
}

// ReceiveSignedWebhook verifies and ingests a signed inbound webhook delivery.
func (s *registrationLeaseService) ReceiveSignedWebhook(ctx context.Context, req InboundWebhookRequest) (AcceptedResult, error) {
	var zero AcceptedResult
	if err := domain.ValidateEntityID(domain.KindSource, req.SourceID); err != nil {
		return zero, badRequest(err.Error(), err)
	}
	src, _, err := getEntity[domain.Source](ctx, s.svc, domain.KindSource, req.SourceID)
	if err != nil {
		return zero, err
	}
	prepared, err := webhookin.VerifyAndNormalize(ctx, src, s.svc.deps.WebhookSecretResolver, s.svc.nowUTC(), req)
	if err != nil {
		return zero, mapWebhookInError(err)
	}
	candidateEventID, err := s.svc.deps.IDs.NewEntityID(domain.KindEvent)
	if err != nil {
		return zero, err
	}
	opts := MutateOptions{IdempotencyKey: prepared.IdempotencyKey, TenantID: prepared.TenantID}
	res, err := runIdempotent(ctx, s.svc, opts, "webhook:in", req.SourceID, prepared.OutboxData, candidateEventID, "",
		func(ctx context.Context, eventID string, _ bool) (idemOutcome[AcceptedResult], error) {
			var out idemOutcome[AcceptedResult]
			now := s.svc.nowUTC()
			ev := domain.Event{
				ID: eventID, SchemaVersion: domain.SchemaV1, Revision: 1,
				CreatedAt: now, UpdatedAt: now, Type: prepared.CanonicalType,
				Provenance: domain.EventProvenanceWebhook, Shard: s.svc.shardFor(req.SourceID),
				Data: webhookin.AttachTriggerMetadata(src, prepared),
			}
			if err := s.svc.deps.Outbox.Append(ctx, ev); err != nil {
				return out, translateError(err)
			}
			return idemOutcome[AcceptedResult]{Value: AcceptedResult{ID: eventID, State: "accepted"}, Status: 202}, nil
		})
	if err != nil {
		return zero, err
	}
	return res.Value, nil
}

// PreviewSourceIngest previews inbound webhook normalization for a persisted Source.
func (s *registrationLeaseService) PreviewSourceIngest(ctx context.Context, id string, input SourceIngestPreviewInput) (SourceIngestPreviewResult, error) {
	if err := domain.ValidateEntityID(domain.KindSource, id); err != nil {
		return SourceIngestPreviewResult{}, badRequest(err.Error(), err)
	}
	src, _, err := getEntity[domain.Source](ctx, s.svc, domain.KindSource, id)
	if err != nil {
		return SourceIngestPreviewResult{}, err
	}
	res, err := webhookin.Preview(src, input)
	if err != nil {
		return SourceIngestPreviewResult{}, mapWebhookInError(err)
	}
	return res, nil
}

func mapWebhookInError(err error) error {
	var we *webhookin.Error
	if !errors.As(err, &we) {
		return err
	}
	switch we.Kind {
	case webhookin.ErrUnauthorized:
		return unauthorized(we.Detail)
	case webhookin.ErrForbidden:
		return forbidden(we.Detail)
	case webhookin.ErrUnprocessable:
		return unprocessable(ErrCodeUnprocessable, we.Detail, we.Err)
	case webhookin.ErrServiceUnavailable:
		return serviceUnavailable(we.Detail, we.Err)
	default:
		return badRequest(we.Detail, we.Err)
	}
}
