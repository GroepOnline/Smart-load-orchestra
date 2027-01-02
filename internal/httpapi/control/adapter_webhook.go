package control

import (
	"context"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
)

type webhookTestControlService interface {
	TestWebhookDestination(ctx context.Context, opts controlsvc.MutateOptions, id string) (controlsvc.WebhookProbeResult, error)
	PreviewWebhookDestination(ctx context.Context, id string, input controlsvc.WebhookPreviewInput) (controlsvc.WebhookPreviewResult, error)
	PreviewSourceIngest(ctx context.Context, id string, input controlsvc.SourceIngestPreviewInput) (controlsvc.SourceIngestPreviewResult, error)
}

var _ webhookTestControlService = (*controlsvc.Service)(nil)

// WebhookTestTransport adapts outbound webhook test and preview endpoints to the StrictServer boundary.
type WebhookTestTransport struct {
	svc webhookTestControlService
}

// NewWebhookTestTransport constructs the transport adapter for outbound webhook test pings and previews.
func NewWebhookTestTransport(svc webhookTestControlService) *WebhookTestTransport {
	return &WebhookTestTransport{svc: svc}
}

// PreviewWebhookDestination renders a declarative connector template without sending an HTTP request.
func (a *WebhookTestTransport) PreviewWebhookDestination(ctx context.Context, request PreviewWebhookDestinationRequestObject) (PreviewWebhookDestinationResponseObject, error) {
	var input controlsvc.WebhookPreviewInput
	if request.Body != nil {
		if request.Body.EventId != nil {
			input.EventID = *request.Body.EventId
		}
		if request.Body.EventType != nil {
			input.EventType = *request.Body.EventType
		}
		if request.Body.Payload != nil {
			input.Payload = *request.Body.Payload
		}
	}
	result, err := a.svc.PreviewWebhookDestination(ctx, request.Id, input)
	if err != nil {
		return nil, err
	}
	return PreviewWebhookDestination200JSONResponse(WebhookPreviewResponse{
		WebhookId:        result.WebhookID,
		Endpoint:         result.Endpoint,
		ConnectorKind:    WebhookPreviewResponseConnectorKind(result.ConnectorKind),
		EventId:          result.EventID,
		EventType:        result.EventType,
		EventTypeMatched: result.EventTypeMatched,
		Variables:        result.Variables,
		RenderedPayload:  result.RenderedPayload,
	}), nil
}

// PreviewSourceIngest normalizes a sample vendor webhook payload against a Source's
// ingest_mapping without persisting any outbox event.
func (a *WebhookTestTransport) PreviewSourceIngest(ctx context.Context, request PreviewSourceIngestRequestObject) (PreviewSourceIngestResponseObject, error) {
	var input controlsvc.SourceIngestPreviewInput
	if request.Body != nil {
		if request.Body.Headers != nil {
			input.Headers = *request.Body.Headers
		}
		if request.Body.Payload != nil {
			input.Payload = *request.Body.Payload
		}
	}
	result, err := a.svc.PreviewSourceIngest(ctx, request.Id, input)
	if err != nil {
		return nil, err
	}
	evBody := SourceIngestPreviewEvent{
		Source: result.Event.Source,
		Type:   result.Event.Type,
	}
	if result.Event.Subject != "" {
		evBody.Subject = &result.Event.Subject
	}
	if result.Event.Label != "" {
		evBody.Label = &result.Event.Label
	}
	if result.Event.TS != "" {
		evBody.Ts = &result.Event.TS
	}
	if result.Event.Message != "" {
		evBody.Message = &result.Event.Message
	}
	if result.Event.Detail != nil {
		evBody.Detail = &result.Event.Detail
	}
	resp := SourceIngestPreviewResponse{
		SourceId:      result.SourceID,
		Provider:      SourceIngestPreviewResponseProvider(result.Provider),
		CanonicalType: result.CanonicalType,
		Event:         evBody,
		OutboxData:    result.OutboxData,
		TriggerReady:  result.TriggerReady,
	}
	if result.TenantID != "" {
		resp.TenantId = &result.TenantID
	}
	return PreviewSourceIngest200JSONResponse(resp), nil
}

// TestWebhookDestination triggers a synchronous signed webhook.ping probe.
func (a *WebhookTestTransport) TestWebhookDestination(ctx context.Context, request TestWebhookDestinationRequestObject) (TestWebhookDestinationResponseObject, error) {
	result, err := a.svc.TestWebhookDestination(ctx, mutationOptions(ctx, request.Params.IdempotencyKey, nil), request.Id)
	if err != nil {
		return nil, err
	}
	body := WebhookTestResult{
		DeliveryId: result.DeliveryID,
		EventType:  WebhookTestResultEventType(result.EventType),
		LatencyMs:  int(result.LatencyMS),
		Ok:         result.OK,
		Retryable:  result.Retryable,
		StatusCode: result.StatusCode,
	}
	if result.Error != "" {
		errText := result.Error
		body.Error = &errText
	}
	if result.ResponseSnippet != "" {
		snippet := result.ResponseSnippet
		body.ResponseSnippet = &snippet
	}
	return TestWebhookDestination200JSONResponse(body), nil
}
