package control

import (
	"context"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

func isTriggerableWebhookOutboxEvent(ev domain.Event) bool {
	if ev.ID == "" || ev.Type == "" || ev.Provenance != domain.EventProvenanceWebhook {
		return false
	}
	_, ok := webhook.ParseOutboxTriggerMetadata(ev.Data)
	return ok
}

func (s *eventTriggerService) evaluateWebhookOutboxEvent(ctx context.Context, ev domain.Event) (TriggerEvalResult, error) {
	if ev.Provenance != domain.EventProvenanceWebhook {
		return TriggerEvalResult{}, nil
	}
	meta, ok := webhook.ParseOutboxTriggerMetadata(ev.Data)
	if !ok {
		return TriggerEvalResult{}, nil
	}
	var extra []string
	if meta.RawType != "" && meta.RawType != ev.Type {
		extra = []string{meta.RawType}
	}
	var detail map[string]any
	if rawDetail, ok := ev.Data["detail"].(map[string]any); ok {
		detail = rawDetail
	}
	return s.EvaluateEventTriggers(ctx, TriggerEventInput{
		EventID:         ev.ID,
		Source:          domain.EventTriggerSourceWebhook,
		TenantID:        meta.AuthorizedTenantID,
		EventType:       ev.Type,
		AdditionalTypes: extra,
		RawSource:       meta.RawSource,
		Subject:         meta.Subject,
		Label:           meta.Label,
		Labels:          ExtractWebhookDetailLabels(detail),
	})
}
