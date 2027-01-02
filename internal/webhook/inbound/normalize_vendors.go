package inbound

import (
	"maps"
	"net/http"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

func normalizeLinearPayload(doc map[string]any, header http.Header) webhook.IngestEvent {
	entityType := firstNonEmptyPath(doc, "type")
	if entityType == "" {
		entityType = strings.TrimSpace(header.Get(HeaderLinearEvent))
	}
	action := firstNonEmptyPath(doc, "action")
	eventType := joinLowerDot(entityType, action)
	detail := map[string]any{}
	setIfNonEmpty(detail, "action", action)
	setIfNonEmpty(detail, "entity_type", entityType)
	setIfNonEmpty(detail, "identifier", firstNonEmptyPath(doc, "data.identifier"))
	setIfNonEmpty(detail, "team_key", firstNonEmptyPath(doc, "data.team.key"))
	setIfNonEmpty(detail, "state", firstNonEmptyPath(doc, "data.state.name"))
	setIfNonEmpty(detail, "url", firstNonEmptyPath(doc, "url", "data.url"))
	setIfNonEmpty(detail, "actor", firstNonEmptyPath(doc, "actor.name", "actor.id"))
	return webhook.IngestEvent{
		Source:  "linear",
		Type:    eventType,
		Subject: firstNonEmptyPath(doc, "data.identifier", "data.id", "organizationId"),
		Label:   firstNonEmptyPath(doc, "data.team.key", "data.state.name", "data.priorityLabel"),
		Message: firstNonEmptyPath(doc, "data.title", "data.body"),
		TS:      firstNonEmptyPath(doc, "createdAt"),
		Detail:  detail,
	}
}

func normalizeGitHubPayload(doc map[string]any, header http.Header) webhook.IngestEvent {
	ghEvent := strings.TrimSpace(header.Get(HeaderGitHubEvent))
	action := firstNonEmptyPath(doc, "action")
	eventType := joinLowerDot(ghEvent, action)
	detail := map[string]any{}
	setIfNonEmpty(detail, "github_event", ghEvent)
	setIfNonEmpty(detail, "action", action)
	setIfNonEmpty(detail, "repository", firstNonEmptyPath(doc, "repository.full_name"))
	setIfNonEmpty(detail, "sender", firstNonEmptyPath(doc, "sender.login"))
	setIfNonEmpty(detail, "ref", firstNonEmptyPath(doc, "ref", "pull_request.head.ref"))
	setIfNonEmpty(detail, "pull_number", firstNonEmptyPath(doc, "number", "pull_request.number"))
	setIfNonEmpty(detail, "delivery_id", strings.TrimSpace(header.Get(HeaderGitHubDelivery)))
	return webhook.IngestEvent{
		Source:  "github",
		Type:    eventType,
		Subject: firstNonEmptyPath(doc, "repository.full_name", "organization.login"),
		Label:   firstNonEmptyPath(doc, "ref", "pull_request.head.ref", "workflow_run.name"),
		Message: firstNonEmptyPath(doc, "head_commit.message", "pull_request.title", "issue.title"),
		TS:      firstNonEmptyPath(doc, "head_commit.timestamp", "repository.pushed_at"),
		Detail:  detail,
	}
}

func normalizeComposioPayload(doc map[string]any, _ http.Header) webhook.IngestEvent {
	eventType := strings.ToLower(firstNonEmptyPath(doc, "type", "trigger_name", "trigger_slug"))
	detail := map[string]any{}
	setIfNonEmpty(detail, "trigger_name", firstNonEmptyPath(doc, "trigger_name", "trigger_slug"))
	setIfNonEmpty(detail, "log_id", firstNonEmptyPath(doc, "log_id"))
	setIfNonEmpty(detail, "connection_id", firstNonEmptyPath(doc, "data.connection_id", "connection_id"))
	setIfNonEmpty(detail, "app_name", firstNonEmptyPath(doc, "data.app_name", "app_name"))
	if dataObj, ok := doc["data"].(map[string]any); ok {
		for k, v := range dataObj {
			if s, ok := stringifyScalar(v); ok && s != "" {
				if _, exists := detail[k]; !exists {
					detail[k] = s
				}
			}
		}
	}
	return webhook.IngestEvent{
		Source:  "composio",
		Type:    eventType,
		Subject: firstNonEmptyPath(doc, "data.connection_id", "data.entity_id", "connection_id"),
		Label:   firstNonEmptyPath(doc, "data.app_name", "app_name", "trigger_slug"),
		Message: firstNonEmptyPath(doc, "data.message", "data.title"),
		TS:      firstNonEmptyPath(doc, "timestamp", "created_at"),
		Detail:  detail,
	}
}

func normalizeChefGroepStatusPayload(doc map[string]any, _ http.Header) webhook.IngestEvent {
	eventType := strings.ToLower(firstNonEmptyPath(doc, "type", "event_type", "event"))
	detail := map[string]any{}
	setIfNonEmpty(detail, "incident_id", firstNonEmptyPath(doc, "incident.id"))
	setIfNonEmpty(detail, "incident_status", firstNonEmptyPath(doc, "incident.status"))
	setIfNonEmpty(detail, "impact", firstNonEmptyPath(doc, "incident.impact", "severity"))
	setIfNonEmpty(detail, "component_id", firstNonEmptyPath(doc, "component.id"))
	setIfNonEmpty(detail, "component_status", firstNonEmptyPath(doc, "component.status"))
	setIfNonEmpty(detail, "service", firstNonEmptyPath(doc, "service", "component.name"))
	return webhook.IngestEvent{
		Source:  "chefgroep_status",
		Type:    eventType,
		Subject: firstNonEmptyPath(doc, "incident.id", "component.id", "subject", "service"),
		Label:   firstNonEmptyPath(doc, "incident.impact", "component.status", "label", "severity"),
		Message: firstNonEmptyPath(doc, "incident.name", "message"),
		TS:      firstNonEmptyPath(doc, "timestamp", "created_at", "ts"),
		Detail:  detail,
	}
}

func normalizeGenericPayload(doc map[string]any, _ http.Header) webhook.IngestEvent {
	detail := map[string]any{}
	if existing, ok := doc["detail"].(map[string]any); ok {
		maps.Copy(detail, existing)
	}
	return webhook.IngestEvent{
		Source:  firstNonEmptyPath(doc, "source"),
		Type:    firstNonEmptyPath(doc, "type", "event_type", "event"),
		Subject: firstNonEmptyPath(doc, "subject"),
		Label:   firstNonEmptyPath(doc, "label"),
		Message: firstNonEmptyPath(doc, "message"),
		TS:      firstNonEmptyPath(doc, "ts", "timestamp"),
		Detail:  detail,
	}
}

func firstNonEmptyPath(doc map[string]any, paths ...string) string {
	for _, p := range paths {
		if val, ok := lookupJSONPathScalar(doc, p); ok {
			if trimmed := strings.TrimSpace(val); trimmed != "" {
				return trimmed
			}
		}
	}
	return ""
}

func joinLowerDot(a, b string) string {
	a = strings.ToLower(strings.TrimSpace(a))
	b = strings.ToLower(strings.TrimSpace(b))
	if a == "" {
		return b
	}
	if b == "" {
		return a
	}
	return a + "." + b
}

func setIfNonEmpty(dst map[string]any, key, val string) {
	if trimmed := strings.TrimSpace(val); trimmed != "" {
		dst[key] = trimmed
	}
}
