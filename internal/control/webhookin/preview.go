package webhookin

import (
	"encoding/json"
	"slices"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

const (
	webhookPingEventType  = "webhook.ping"
	defaultPreviewEventID = "evt_preview"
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

// PreviewDestination renders an outbound WebhookDestination connector template.
func PreviewDestination(sub domain.WebhookDestination, input WebhookPreviewInput) (WebhookPreviewResult, ErrKind, string, error) {
	var zero WebhookPreviewResult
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
		return zero, ErrBadRequest, "invalid preview payload", err
	}
	preview, err := webhook.PreviewConnectorPayload(sub.Connector, eventID, eventType, rawPayload)
	if err != nil {
		return zero, ErrNone, "", err
	}
	var rendered map[string]any
	if err := json.Unmarshal(preview.RenderedPayload, &rendered); err != nil {
		return zero, ErrNone, "", err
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
	}, ErrNone, "", nil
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
		if prefix, ok := strings.CutSuffix(p, ".*"); ok && prefix != "" && strings.HasPrefix(eventType, prefix+".") {
			return true
		}
	}
	return false
}
