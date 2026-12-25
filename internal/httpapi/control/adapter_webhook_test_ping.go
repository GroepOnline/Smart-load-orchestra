package control

import (
	"context"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
)

type webhookDestinationTestService interface {
	TestWebhookDestination(ctx context.Context, opts controlsvc.MutateOptions, id string) (controlsvc.WebhookTestResult, error)
}

var _ webhookDestinationTestService = (*controlsvc.Service)(nil)

// WebhookDestinationTestTransport adapts POST /v1/control/webhooks/out/{id}/test.
type WebhookDestinationTestTransport struct {
	svc webhookDestinationTestService
}

// NewWebhookDestinationTestTransport wraps the control service's outbound
// webhook probe method for the StrictServer boundary.
func NewWebhookDestinationTestTransport(svc webhookDestinationTestService) *WebhookDestinationTestTransport {
	return &WebhookDestinationTestTransport{svc: svc}
}

// TestWebhookDestination triggers a synchronous signed webhook.ping probe.
func (a *WebhookDestinationTestTransport) TestWebhookDestination(ctx context.Context, request TestWebhookDestinationRequestObject) (TestWebhookDestinationResponseObject, error) {
	result, err := a.svc.TestWebhookDestination(ctx, mutationOptions(ctx, request.Params.IdempotencyKey, nil), request.Id)
	if err != nil {
		return nil, err
	}
	body := WebhookTestResult{
		DeliveryId: result.DeliveryID,
		EventType:  WebhookTestResultEventType(result.EventType),
		LatencyMs:  result.LatencyMS,
		Ok:         result.OK,
		Retryable:  result.Retryable,
		StatusCode: result.StatusCode,
	}
	if result.Error != "" {
		errStr := result.Error
		body.Error = &errStr
	}
	if result.ResponseSnippet != "" {
		snippet := result.ResponseSnippet
		body.ResponseSnippet = &snippet
	}
	return TestWebhookDestination200JSONResponse(body), nil
}
