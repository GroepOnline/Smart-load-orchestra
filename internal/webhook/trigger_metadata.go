package webhook

import "strings"

// OutboxTriggerMetaKey is the reserved internal metadata key stamped onto
// verified inbound webhook outbox events by IngestHandler. Untrusted client
// payloads are always stripped of this key before stamping so the control
// plane's asynchronous outbox consumer only evaluates triggers for events
// carrying an authenticated tenant binding recorded at ingest time.
//
// Class A protocol constant.
// source: https://www.standardwebhooks.com/
// checked: 2026-12-31
const OutboxTriggerMetaKey = "_chef_webhook_trigger"

// OutboxTriggerMetadata records the verified tenant binding and webhook
// matching metadata persisted in a Valkey outbox event for asynchronous
// control-plane EventTrigger evaluation.
type OutboxTriggerMetadata struct {
	AuthorizedTenantID string `json:"authorized_tenant_id"`
	RawSource          string `json:"raw_source,omitempty"`
	RawType            string `json:"raw_type,omitempty"`
	Subject            string `json:"subject,omitempty"`
	Label              string `json:"label,omitempty"`
}

// ParseOutboxTriggerMetadata extracts verified webhook trigger metadata from a
// domain.Event.Data map, returning ok=false unless an authenticated non-empty
// AuthorizedTenantID is present.
func ParseOutboxTriggerMetadata(data map[string]any) (OutboxTriggerMetadata, bool) {
	if len(data) == 0 {
		return OutboxTriggerMetadata{}, false
	}
	raw, exists := data[OutboxTriggerMetaKey]
	if !exists || raw == nil {
		return OutboxTriggerMetadata{}, false
	}
	switch v := raw.(type) {
	case OutboxTriggerMetadata:
		v.AuthorizedTenantID = strings.TrimSpace(v.AuthorizedTenantID)
		return v, v.AuthorizedTenantID != ""
	case *OutboxTriggerMetadata:
		if v == nil {
			return OutboxTriggerMetadata{}, false
		}
		out := *v
		out.AuthorizedTenantID = strings.TrimSpace(out.AuthorizedTenantID)
		return out, out.AuthorizedTenantID != ""
	case map[string]any:
		out := OutboxTriggerMetadata{
			AuthorizedTenantID: stringField(v, "authorized_tenant_id"),
			RawSource:          stringField(v, "raw_source"),
			RawType:            stringField(v, "raw_type"),
			Subject:            stringField(v, "subject"),
			Label:              stringField(v, "label"),
		}
		return out, out.AuthorizedTenantID != ""
	default:
		return OutboxTriggerMetadata{}, false
	}
}

func stringField(m map[string]any, key string) string {
	s, _ := m[key].(string)
	return strings.TrimSpace(s)
}
