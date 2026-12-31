package webhook

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// linearWebhookIssueCreateMutation is the Linear GraphQL issueCreate mutation
// envelope for dynamic webhook connector routing.
// source: https://developers.linear.app/docs/graphql/working-with-the-graphql-api
// checked: 2026-12-31
const linearWebhookIssueCreateMutation = `mutation CreateWebhookIssue($input: IssueCreateInput!) {
  issueCreate(input: $input) {
    success
    issue { id identifier }
  }
}`

// RenderConnectorPayload transforms an outbound webhook payload for dynamic
// connector targets (linear or composio) while preserving Standard Webhooks v1
// payloads verbatim when route is nil or targets a generic webhook.
func RenderConnectorPayload(route *domain.WebhookConnectorRoute, eventType string, rawPayload []byte) ([]byte, error) {
	if route == nil || route.Kind == "" || route.Kind == domain.WebhookConnectorKindWebhook {
		return rawPayload, nil
	}
	vars := extractTemplateVars(eventType, rawPayload)
	switch route.Kind {
	case domain.WebhookConnectorKindLinear:
		return renderLinearConnectorPayload(route, vars)
	case domain.WebhookConnectorKindComposio:
		return renderComposioConnectorPayload(route, vars)
	default:
		return nil, fmt.Errorf("webhook connector: unsupported kind %q", route.Kind)
	}
}

func renderLinearConnectorPayload(route *domain.WebhookConnectorRoute, vars map[string]string) ([]byte, error) {
	if strings.TrimSpace(route.TeamID) == "" {
		return nil, fmt.Errorf("webhook connector: linear route requires team_id")
	}
	titleTpl := strings.TrimSpace(route.TitleTemplate)
	if titleTpl == "" {
		titleTpl = "[orchestra] {{event_type}}"
	}
	bodyTpl := strings.TrimSpace(route.BodyTemplate)
	if bodyTpl == "" {
		bodyTpl = "Event `{{event_type}}` ({{event_id}}):\n\n```json\n{{payload}}\n```"
	}
	input := map[string]any{
		"teamId":      strings.TrimSpace(route.TeamID),
		"title":       applyTemplate(titleTpl, vars),
		"description": applyTemplate(bodyTpl, vars),
	}
	if projectID := strings.TrimSpace(route.ProjectID); projectID != "" {
		input["projectId"] = projectID
	}
	return json.Marshal(map[string]any{
		"query":     linearWebhookIssueCreateMutation,
		"variables": map[string]any{"input": input},
	})
}

func renderComposioConnectorPayload(route *domain.WebhookConnectorRoute, vars map[string]string) ([]byte, error) {
	action := strings.TrimSpace(route.Action)
	if action == "" {
		return nil, fmt.Errorf("webhook connector: composio route requires action")
	}
	input := make(map[string]any, len(route.StaticInputs)+3)
	for k, v := range route.StaticInputs {
		lower := strings.ToLower(strings.TrimSpace(k))
		if lower == "event_type" || lower == "event_id" {
			return nil, fmt.Errorf("webhook connector: static_inputs must not override reserved key %q", k)
		}
		input[k] = applyTemplate(v, vars)
	}
	input["event_type"] = vars["event_type"]
	if vars["event_id"] != "" {
		input["event_id"] = vars["event_id"]
	}
	if titleTpl := strings.TrimSpace(route.TitleTemplate); titleTpl != "" {
		input["title"] = applyTemplate(titleTpl, vars)
	}
	if bodyTpl := strings.TrimSpace(route.BodyTemplate); bodyTpl != "" {
		input["body"] = applyTemplate(bodyTpl, vars)
	} else {
		input["payload"] = vars["payload"]
	}
	body := map[string]any{
		"action": action,
		"input":  input,
	}
	if toolkit := strings.TrimSpace(route.Toolkit); toolkit != "" {
		body["toolkit"] = toolkit
	}
	if entityID := strings.TrimSpace(route.EntityID); entityID != "" {
		body["entityId"] = entityID
	}
	return json.Marshal(body)
}

func extractTemplateVars(eventType string, rawPayload []byte) map[string]string {
	vars := map[string]string{
		"event_type": strings.TrimSpace(eventType),
		"event_id":   "",
		"summary":    "",
		"payload":    strings.TrimSpace(string(rawPayload)),
	}
	var parsed map[string]any
	if err := json.Unmarshal(rawPayload, &parsed); err == nil {
		if id, ok := parsed["id"].(string); ok {
			vars["event_id"] = id
		}
		if typ, ok := parsed["type"].(string); ok && vars["event_type"] == "" {
			vars["event_type"] = typ
		}
		if summary, ok := parsed["summary"].(string); ok {
			vars["summary"] = summary
		}
	}
	return vars
}

func applyTemplate(tpl string, vars map[string]string) string {
	if len(vars) == 0 || !strings.Contains(tpl, "{{") {
		return tpl
	}
	keys := make([]string, 0, len(vars))
	for k := range vars {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	pairs := make([]string, 0, len(keys)*2)
	for _, k := range keys {
		pairs = append(pairs, "{{"+k+"}}", vars[k])
	}
	return strings.NewReplacer(pairs...).Replace(tpl)
}
