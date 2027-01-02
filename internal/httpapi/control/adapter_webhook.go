package control

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"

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

// PreviewSourceIngest performs a dry-run inbound webhook normalization preview for a persisted Source.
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
	body, err := convertJSON[controlsvc.SourceIngestPreviewResult, SourceIngestPreviewResponse](result)
	if err != nil {
		return nil, err
	}
	return PreviewSourceIngest200JSONResponse(body), nil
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

func newInboundWebhookHandler(svc *controlsvc.Service) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sourceID := strings.TrimSpace(r.PathValue("sourceId"))
		if sourceID == "" {
			if rest, ok := strings.CutPrefix(r.URL.Path, "/v1/control/webhooks/in/"); ok && !strings.Contains(rest, "/") {
				sourceID = strings.TrimSpace(rest)
			}
		}
		if r.Body == nil {
			ProblemErrorHandler(w, r, transportBadRequest("webhook body is required"))
			return
		}
		rawBody, err := io.ReadAll(r.Body)
		_ = r.Body.Close()
		if err != nil {
			requestProblemErrorHandler(w, r, err)
			return
		}
		dryRun, err := parseInboundDryRun(r.URL.Query().Get("dry_run"))
		if err != nil {
			ProblemErrorHandler(w, r, err)
			return
		}
		opts := controlsvc.MutateOptions{
			IdempotencyKey: strings.TrimSpace(r.Header.Get("Idempotency-Key")),
			DryRun:         dryRun,
		}
		res, err := svc.ReceiveSignedWebhook(r.Context(), opts, sourceID, rawBody, r.Header)
		if err != nil {
			ProblemErrorHandler(w, r, err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(acceptedBody(res))
	})
}

func parseInboundDryRun(raw string) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "false":
		return false, nil
	case "true":
		return true, nil
	default:
		return false, transportBadRequest("dry_run must be a boolean")
	}
}
