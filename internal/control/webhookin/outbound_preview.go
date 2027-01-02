package webhookin

import (
	"encoding/json"
	"slices"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

const (
	defaultPreviewEventID = "evt_preview"
	webhookPingEventType  = "webhook.ping"
)

// OutboundPreviewInput carries optional sample event fields for rendering an
// outbound webhook connector template without making an HTTP request.
type OutboundPreviewInput struct {
	EventID   string
	EventType string
	Payload   map[string]any
}

// OutboundPreviewResult contains the rendered connector envelope and flattened
// template variables produced for a WebhookDestination.
type OutboundPreviewResult struct {
	WebhookID        string
	Endpoint         string
	ConnectorKind    domain.WebhookConnectorKind
	EventID          string
	EventType        string
	EventTypeMatched bool
	Variables        map[string]string
	RenderedPayload  map[string]any
}

// BoundProbeDiagnostic trims and bounds probe diagnostic strings.
func BoundProbeDiagnostic(value string, limit int) string {
	trimmed := strings.TrimSpace(value)
	if len(trimmed) <= limit {
		return trimmed
	}
	return trimmed[:limit] + "..."
}

// RenderOutboundPreview renders sub's connector template for input without sending HTTP.
func RenderOutboundPreview(sub domain.WebhookDestination, input OutboundPreviewInput) (OutboundPreviewResult, error) {
	var zero OutboundPreviewResult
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
		payloadDoc = map[string]any{"id": eventID, "type": eventType, "data": map[string]any{}}
	}
	rawPayload, err := json.Marshal(payloadDoc)
	if err != nil {
		return zero, &Error{Kind: ErrBadRequest, Detail: "invalid preview payload", Err: err}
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
	return OutboundPreviewResult{
		WebhookID:        sub.ID,
		Endpoint:         sub.Endpoint,
		ConnectorKind:    preview.ConnectorKind,
		EventID:          eventID,
		EventType:        eventType,
		EventTypeMatched: matchesEventType(sub.EventTypes, eventType),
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

func matchesEventType(patterns []string, eventType string) bool {
	if slices.Contains(patterns, "*") || slices.Contains(patterns, eventType) {
		return true
	}
	for _, p := range patterns {
		if prefix, ok := strings.CutSuffix(p, ".*"); ok && prefix != "" && strings.HasPrefix(eventType, prefix+".") {
			return true
		}
	}
	return false
}
