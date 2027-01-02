package control

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/control/webhookin"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

const (
	webhookPingEventType      = "webhook.ping"
	webhookProbeMaxErrorBytes = 512
	webhookProbeMaxSnipBytes  = 512
)

type (
	WebhookPreviewInput  = webhookin.WebhookPreviewInput
	WebhookPreviewResult = webhookin.WebhookPreviewResult
)

type webhookPingPayload struct {
	EventType      string `json:"event_type"`
	DeliveryID     string `json:"delivery_id"`
	SubscriptionID string `json:"subscription_id"`
	SentAt         string `json:"sent_at"`
}

func boundProbeDiagnostic(value string, limit int) string {
	trimmed := strings.TrimSpace(value)
	if len(trimmed) <= limit {
		return trimmed
	}
	return trimmed[:limit] + "..."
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
				if elapsed := s.svc.nowUTC().Sub(start).Milliseconds(); elapsed > 0 {
					probeRes.LatencyMS = elapsed
				} else {
					probeRes.LatencyMS = 0
				}
			}
			probeRes.Error = boundProbeDiagnostic(probeRes.Error, webhookProbeMaxErrorBytes)
			probeRes.ResponseSnippet = boundProbeDiagnostic(probeRes.ResponseSnippet, webhookProbeMaxSnipBytes)
			return idemOutcome[WebhookProbeResult]{Value: probeRes, Status: 200}, nil
		})
	if err != nil {
		return zero, err
	}
	return res.Value, nil
}

// PreviewWebhookDestination renders the destination's declarative connector
// template envelope and flattened template variables for a sample event without
// performing any outbound HTTP call or exposing signing secrets.
func (s *registrationLeaseService) PreviewWebhookDestination(ctx context.Context, id string, input WebhookPreviewInput) (WebhookPreviewResult, error) {
	if err := domain.ValidateEntityID(domain.KindWebhookDestination, id); err != nil {
		return WebhookPreviewResult{}, badRequest(err.Error(), err)
	}
	sub, _, err := getEntity[domain.WebhookDestination](ctx, s.svc, domain.KindWebhookDestination, id)
	if err != nil {
		return WebhookPreviewResult{}, err
	}
	res, kind, msg, cause := webhookin.PreviewDestination(sub, input)
	if kind != webhookin.ErrNone {
		return WebhookPreviewResult{}, mapWebhookInErr(kind, msg, cause)
	}
	return res, cause
}
