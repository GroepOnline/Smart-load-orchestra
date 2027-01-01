package webhook

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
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
	rendered, err := renderConnectorPayload(Delivery{
		ID:        eventID,
		EventType: eventType,
		Payload:   normalized,
		Connector: cloneWebhookConnector(connector),
	})
	if err != nil {
		return ConnectorPreviewResult{}, err
	}
	return ConnectorPreviewResult{
		ConnectorKind:   kind,
		RenderedPayload: rendered,
		Variables:       vars,
	}, nil
}

// renderConnectorPayload transforms del.Payload into a declarative connector
// routing envelope when del.Connector targets a non-generic connector. Generic
// or nil connectors return del.Payload unchanged for full backward compatibility.
func renderConnectorPayload(del Delivery) ([]byte, error) {
	if del.Connector == nil || del.Connector.Kind == "" || del.Connector.Kind == domain.WebhookConnectorKindGeneric {
		return del.Payload, nil
	}
	eventFields := flattenEventPayload(del.ID, del.EventType, del.Payload)
	env := connectorEnvelope{
		Connector: string(del.Connector.Kind),
		Action:    del.Connector.Action,
		EventID:   del.ID,
		EventType: del.EventType,
		Payload:   rawOrEmptyObject(del.Payload),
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
		keys := make([]string, 0, len(del.Connector.FieldMap))
		for k := range del.Connector.FieldMap {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			env.Fields[k] = renderTemplateString(del.Connector.FieldMap[k], eventFields)
		}
	}
	encoded, err := json.Marshal(env)
	if err != nil {
		return nil, fmt.Errorf("webhook: render connector payload: %w", err)
	}
	return encoded, nil
}

func flattenEventPayload(eventID, eventType string, raw []byte) map[string]string {
	out := map[string]string{
		"event.id":   eventID,
		"event.type": eventType,
	}
	var doc map[string]any
	if len(raw) == 0 {
		return out
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&doc); err != nil {
		return out
	}
	if id, ok := doc["id"].(string); ok && id != "" {
		out["event.id"] = id
	}
	if typ, ok := doc["type"].(string); ok && typ != "" {
		out["event.type"] = typ
	}
	if data, ok := doc["data"].(map[string]any); ok {
		for k, v := range data {
			if s, ok := stringifyScalar(v); ok {
				out["data."+k] = s
			}
		}
	}
	for k, v := range doc {
		if k == "data" || k == "id" || k == "type" {
			continue
		}
		if s, ok := stringifyScalar(v); ok {
			out["event."+k] = s
		}
	}
	return out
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
	var b strings.Builder
	rest := tmpl
	for {
		start := strings.Index(rest, "{{")
		if start < 0 {
			b.WriteString(rest)
			return b.String()
		}
		b.WriteString(rest[:start])
		rest = rest[start+2:]
		end := strings.Index(rest, "}}")
		if end < 0 {
			b.WriteString("{{")
			b.WriteString(rest)
			return b.String()
		}
		key := strings.TrimSpace(rest[:end])
		if val, ok := values[key]; ok {
			b.WriteString(val)
		}
		rest = rest[end+2:]
	}
}

func rawOrEmptyObject(raw []byte) json.RawMessage {
	if len(raw) == 0 || !json.Valid(raw) {
		return json.RawMessage(`{}`)
	}
	return json.RawMessage(raw)
}
