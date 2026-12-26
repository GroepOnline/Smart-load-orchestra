package control

import (
	"context"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
)

type webhookTestControlService interface {
	TestWebhookDestination(ctx context.Context, opts controlsvc.MutateOptions, id string) (controlsvc.WebhookProbeResult, error)
}

var _ webhookTestControlService = (*controlsvc.Service)(nil)

// WebhookTestTransport adapts POST /v1/control/webhooks/out/{id}/test to the StrictServer boundary.
type WebhookTestTransport struct {
	svc webhookTestControlService
}

// NewWebhookTestTransport constructs the transport adapter for outbound webhook test pings.
func NewWebhookTestTransport(svc webhookTestControlService) *WebhookTestTransport {
	return &WebhookTestTransport{svc: svc}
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
