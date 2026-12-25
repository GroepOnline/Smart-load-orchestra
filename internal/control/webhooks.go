package control

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// WebhookPingEventType is the synthetic event type delivered by
// TestWebhookDestination.
const WebhookPingEventType = "webhook.ping"

const (
	maxWebhookProbeErrorBytes   = 512
	maxWebhookProbeSnippetBytes = 512
)

// WebhookTestResult is the structured diagnostic response returned by
// TestWebhookDestination.
type WebhookTestResult struct {
	DeliveryID      string `json:"delivery_id"`
	EventType       string `json:"event_type"`
	OK              bool   `json:"ok"`
	StatusCode      int    `json:"status_code"`
	LatencyMS       int64  `json:"latency_ms"`
	Retryable       bool   `json:"retryable"`
	Error           string `json:"error,omitempty"`
	ResponseSnippet string `json:"response_snippet,omitempty"`
}

// TestWebhookDestination executes a single signed webhook.ping delivery
// against an existing WebhookDestination without writing failures to the
// dead-letter queue.
func (s *Service) TestWebhookDestination(ctx context.Context, opts MutateOptions, id string) (WebhookTestResult, error) {
	var zero WebhookTestResult
	if err := domain.ValidateEntityID(domain.KindWebhookDestination, id); err != nil {
		return zero, badRequest(err.Error(), err)
	}
	res, err := runIdempotent(ctx, s, opts, "webhook:test", id, map[string]string{"id": id}, id, "",
		func(ctx context.Context, _ string, _ bool) (idemOutcome[WebhookTestResult], error) {
			var out idemOutcome[WebhookTestResult]
			sub, _, err := getEntity[domain.WebhookDestination](ctx, s, domain.KindWebhookDestination, id)
			if err != nil {
				return out, beforeSideEffects(err)
			}
			if s.deps.WebhookProber == nil {
				return out, beforeSideEffects(serviceUnavailable("webhook prober is not configured", nil))
			}
			deliveryID := deterministicEventID("webhook-ping-v1", idempotencyTenant(opts), id, opts.IdempotencyKey)
			now := s.nowUTC()
			payload, err := json.Marshal(map[string]any{
				"id":              deliveryID,
				"type":            WebhookPingEventType,
				"subscription_id": sub.ID,
				"timestamp":       now.Format(time.RFC3339Nano),
				"ping":            true,
			})
			if err != nil {
				return out, fmt.Errorf("control: marshal webhook ping payload: %w", err)
			}
			start := s.nowUTC()
			probeRes := s.deps.WebhookProber.ProbeWebhook(ctx, WebhookProbeRequest{
				DeliveryID: deliveryID,
				Endpoint:   sub.Endpoint,
				EventType:  WebhookPingEventType,
				Payload:    payload,
				SecretRefs: sub.SecretRefs,
			})
			latencyMS := max(int64(0), s.nowUTC().Sub(start).Milliseconds())
			outDeliveryID := probeRes.DeliveryID
			if outDeliveryID == "" {
				outDeliveryID = deliveryID
			}
			result := WebhookTestResult{
				DeliveryID:      outDeliveryID,
				EventType:       WebhookPingEventType,
				OK:              probeRes.OK,
				StatusCode:      probeRes.StatusCode,
				LatencyMS:       latencyMS,
				Retryable:       probeRes.Retryable,
				Error:           truncateUTF8(probeRes.Error, maxWebhookProbeErrorBytes),
				ResponseSnippet: truncateUTF8(probeRes.ResponseSnippet, maxWebhookProbeSnippetBytes),
			}
			return idemOutcome[WebhookTestResult]{Value: result, Status: 200}, nil
		})
	if err != nil {
		return zero, err
	}
	return res.Value, nil
}

func truncateUTF8(raw string, maxBytes int) string {
	if raw == "" || maxBytes <= 0 {
		return ""
	}
	s := strings.ToValidUTF8(raw, "")
	if len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}
