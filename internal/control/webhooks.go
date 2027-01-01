package control

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

const (
	webhookPingEventType      = "webhook.ping"
	defaultPreviewEventID     = "evt_preview"
	webhookProbeMaxErrorBytes = 512
	webhookProbeMaxSnipBytes  = 512
)

// WebhookPreviewInput carries optional sample event fields for rendering an
// outbound webhook connector template without making an HTTP request.
type WebhookPreviewInput struct {
	EventID   string
	EventType string
	Payload   map[string]any
}

// WebhookPreviewResult contains the rendered connector envelope and flattened
// template variables produced for a WebhookDestination.
type WebhookPreviewResult struct {
	WebhookID        string
	Endpoint         string
	ConnectorKind    domain.WebhookConnectorKind
	EventID          string
	EventType        string
	EventTypeMatched bool
	Variables        map[string]string
	RenderedPayload  map[string]any
}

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
	var zero WebhookPreviewResult
	if err := domain.ValidateEntityID(domain.KindWebhookDestination, id); err != nil {
		return zero, badRequest(err.Error(), err)
	}
	sub, _, err := getEntity[domain.WebhookDestination](ctx, s.svc, domain.KindWebhookDestination, id)
	if err != nil {
		return zero, err
	}
	eventID := strings.TrimSpace(input.EventID)
	if eventID == "" {
		eventID = defaultPreviewEventID
	}
	eventType := strings.TrimSpace(input.EventType)
	if eventType == "" {
		eventType = defaultPreviewEventType(sub.EventTypes)
	}
	payloadDoc := input.Payload
	if payloadDoc == nil {
		payloadDoc = map[string]any{
			"id":   eventID,
			"type": eventType,
			"data": map[string]any{},
		}
	}
	rawPayload, err := json.Marshal(payloadDoc)
	if err != nil {
		return zero, badRequest("invalid preview payload", err)
	}
	preview, err := webhook.PreviewConnectorPayload(sub.Connector, eventID, eventType, rawPayload)
	if err != nil {
		return zero, err
	}
	var rendered map[string]any
	if err := json.Unmarshal(preview.RenderedPayload, &rendered); err != nil {
		return zero, err
	}
	if rendered == nil {
		rendered = map[string]any{}
	}
	return WebhookPreviewResult{
		WebhookID:        sub.ID,
		Endpoint:         sub.Endpoint,
		ConnectorKind:    preview.ConnectorKind,
		EventID:          eventID,
		EventType:        eventType,
		EventTypeMatched: webhookDestinationMatchesEventType(sub.EventTypes, eventType),
		Variables:        preview.Variables,
		RenderedPayload:  rendered,
	}, nil
}

func defaultPreviewEventType(patterns []string) string {
	for _, p := range patterns {
		trimmed := strings.TrimSpace(p)
		if trimmed == "" || trimmed == "*" || strings.HasSuffix(trimmed, ".*") {
			continue
		}
		return trimmed
	}
	return webhookPingEventType
}

func webhookDestinationMatchesEventType(patterns []string, eventType string) bool {
	if slices.Contains(patterns, "*") || slices.Contains(patterns, eventType) {
		return true
	}
	for _, p := range patterns {
		if prefix, ok := strings.CutSuffix(p, ".*"); ok && prefix != "" {
			if strings.HasPrefix(eventType, prefix+".") {
				return true
			}
		}
	}
	return false
}
