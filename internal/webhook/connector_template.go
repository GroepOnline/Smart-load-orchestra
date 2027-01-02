package webhook

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"strconv"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func cloneWebhookConnector(c *domain.WebhookConnectorTemplate) *domain.WebhookConnectorTemplate {
	if c == nil {
		return nil
	}
	cp := *c
	cp.Target = cloneStringMap(c.Target)
	cp.FieldMap = cloneStringMap(c.FieldMap)
	return &cp
}

type connectorEnvelope struct {
	Connector string            `json:"connector"`
	Action    string            `json:"action,omitempty"`
	DedupeKey string            `json:"dedupe_key,omitempty"`
	Target    map[string]string `json:"target,omitempty"`
	Fields    map[string]string `json:"fields,omitempty"`
	EventID   string            `json:"event_id"`
	EventType string            `json:"event_type"`
	Payload   json.RawMessage   `json:"payload"`
}

// ConnectorPreviewResult captures the rendered connector payload and flattened
// template variables produced for a dry-run webhook preview.
type ConnectorPreviewResult struct {
	ConnectorKind   domain.WebhookConnectorKind
	RenderedPayload []byte
	Variables       map[string]string
}

// PreviewConnectorPayload renders a sample event against connector using the
// exact production renderConnectorPayload and flattenEventPayload logic without
// performing any outbound HTTP request.
func PreviewConnectorPayload(connector *domain.WebhookConnectorTemplate, eventID, eventType string, payload []byte) (ConnectorPreviewResult, error) {
	kind := domain.WebhookConnectorKindGeneric
	if connector != nil && connector.Kind != "" {
		kind = connector.Kind
	}
	normalized := rawOrEmptyObject(payload)
	vars := flattenEventPayload(eventID, eventType, normalized)
	del := Delivery{ID: eventID, EventType: eventType, Payload: normalized, Connector: cloneWebhookConnector(connector)}
	rendered, err := renderConnectorPayloadWithFields(del, vars, normalized)
	if err != nil {
		return ConnectorPreviewResult{}, err
	}
	return ConnectorPreviewResult{ConnectorKind: kind, RenderedPayload: rendered, Variables: vars}, nil
}

// renderConnectorPayload transforms del.Payload into a declarative connector
// routing envelope for non-generic connectors; generic/nil return del.Payload unchanged.
func renderConnectorPayload(del Delivery) ([]byte, error) {
	if del.Connector == nil || del.Connector.Kind == "" || del.Connector.Kind == domain.WebhookConnectorKindGeneric {
		return del.Payload, nil
	}
	return renderConnectorPayloadWithFields(del, flattenEventPayload(del.ID, del.EventType, del.Payload), rawOrEmptyObject(del.Payload))
}

func renderConnectorPayloadWithFields(del Delivery, eventFields map[string]string, rawPayload json.RawMessage) ([]byte, error) {
	if del.Connector == nil || del.Connector.Kind == "" || del.Connector.Kind == domain.WebhookConnectorKindGeneric {
		return del.Payload, nil
	}
	env := connectorEnvelope{
		Connector: string(del.Connector.Kind), Action: del.Connector.Action,
		EventID: del.ID, EventType: del.EventType, Payload: rawPayload,
	}
	if del.Connector.DedupeKey != "" {
		env.DedupeKey = renderTemplateString(del.Connector.DedupeKey, eventFields)
	}
	if len(del.Connector.Target) > 0 {
		env.Target = make(map[string]string, len(del.Connector.Target))
		maps.Copy(env.Target, del.Connector.Target)
	}
	if len(del.Connector.FieldMap) > 0 {
		env.Fields = make(map[string]string, len(del.Connector.FieldMap))
		for k, tmpl := range del.Connector.FieldMap {
			env.Fields[k] = renderTemplateString(tmpl, eventFields)
		}
	}
	encoded, err := json.Marshal(env)
	if err != nil {
		return nil, fmt.Errorf("webhook: render connector payload: %w", err)
	}
	return encoded, nil
}

func flattenEventPayload(eventID, eventType string, raw []byte) map[string]string {
	var doc map[string]any
	if len(raw) > 0 {
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.UseNumber()
		if err := dec.Decode(&doc); err != nil {
			doc = nil
		}
	}
	if len(doc) == 0 {
		return map[string]string{"event.id": eventID, "event.type": eventType}
	}
	maxCapHint := 256
	data, hasData := doc["data"].(map[string]any)
	capHint := maxCapHint
	if len(doc) <= maxCapHint && (!hasData || len(data) <= maxCapHint) {
		capHint = len(doc)
		if hasData {
			capHint += len(data) - 1
		}
	}
	out := make(map[string]string, max(capHint, 2))
	out["event.id"], out["event.type"] = eventID, eventType
	if id, ok := doc["id"].(string); ok && id != "" {
		out["event.id"] = id
	}
	if typ, ok := doc["type"].(string); ok && typ != "" {
		out["event.type"] = typ
	}
	if hasData {
		flattenScalars(out, "data.", data, false)
	}
	flattenScalars(out, "event.", doc, true)
	return out
}

func flattenScalars(out map[string]string, prefix string, src map[string]any, skipReserved bool) {
	for k, v := range src {
		if skipReserved && (k == "data" || k == "id" || k == "type") {
			continue
		}
		if s, ok := stringifyScalar(v); ok {
			out[prefix+k] = s
		}
	}
}

func stringifyScalar(v any) (string, bool) {
	switch val := v.(type) {
	case string:
		return val, true
	case bool:
		if val {
			return "true", true
		}
		return "false", true
	case json.Number:
		return val.String(), true
	case float64:
		return strconv.FormatFloat(val, 'f', -1, 64), true
	default:
		return "", false
	}
}

func renderTemplateString(tmpl string, values map[string]string) string {
	start := strings.Index(tmpl, "{{")
	if start < 0 {
		return tmpl
	}
	var b strings.Builder
	b.Grow(len(tmpl))
	for rest := tmpl; ; {
		b.WriteString(rest[:start])
		rest = rest[start+2:]
		end := strings.Index(rest, "}}")
		if end < 0 {
			b.WriteString("{{")
			b.WriteString(rest)
			return b.String()
		}
		if val, ok := values[strings.TrimSpace(rest[:end])]; ok {
			b.WriteString(val)
		}
		rest = rest[end+2:]
		if start = strings.Index(rest, "{{"); start < 0 {
			b.WriteString(rest)
			return b.String()
		}
	}
}

func rawOrEmptyObject(raw []byte) json.RawMessage {
	if len(raw) == 0 || !json.Valid(raw) {
		return json.RawMessage(`{}`)
	}
	return json.RawMessage(raw)
}
