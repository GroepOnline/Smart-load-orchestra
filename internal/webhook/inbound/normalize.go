package inbound

import (
	"errors"
	"net/http"
	"strings"

	standardwebhooks "github.com/standard-webhooks/standard-webhooks/libraries/go"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

// ErrCrossTenantPayload is returned when an inbound webhook payload explicitly
// declares a tenant_id that conflicts with the Source's bound tenant_id.
var ErrCrossTenantPayload = errors.New("webhook: payload tenant_id does not match source tenant")

// PreviewResult captures the normalized IngestEvent, canonical event type,
// and outbox data map produced by NormalizeWebhook or PreviewWebhook.
type PreviewResult struct {
	Provider      domain.SourceIngestProvider
	CanonicalType string
	Event         webhook.IngestEvent
	OutboxData    map[string]any
	Priority      *float64
}

// NormalizeWebhook decodes rawBody with maxIngestJSONDepth enforcement,
// normalizes vendor-native or canonical fields into an IngestEvent, validates
// reserved internal event namespaces, and checks cross-tenant payload conflicts.
func NormalizeWebhook(src domain.Source, rawBody []byte, header http.Header) (PreviewResult, error) {
	doc, errMsg := decodeBoundedJSONObject(rawBody)
	if errMsg != "" {
		return PreviewResult{}, errors.New(errMsg)
	}
	if err := checkPayloadTenantConflict(doc, src.TenantID); err != nil {
		return PreviewResult{}, err
	}
	provider := resolveIngestProvider(src)
	ev := extractProviderEvent(provider, src.IngestMapping, doc, header)
	applyDeclarativeMapping(&ev, src.IngestMapping, doc, header)
	applySourceLabelMapping(&ev, src.LabelMapping)
	ev.TenantID = ""

	ev.Source = strings.TrimSpace(ev.Source)
	ev.Type = strings.TrimSpace(ev.Type)
	ev.Subject = strings.TrimSpace(ev.Subject)
	ev.Label = strings.TrimSpace(ev.Label)
	ev.TS = strings.TrimSpace(ev.TS)
	ev.Message = strings.TrimSpace(ev.Message)

	if ev.Source == "" {
		return PreviewResult{}, errors.New("event source is required")
	}
	if ev.Type == "" {
		return PreviewResult{}, errors.New("event type is required")
	}
	canonicalType := canonicalEventType(ev.Source, ev.Type)
	if isReservedInternalEventNamespace(ev.Source) || isReservedInternalEventNamespace(canonicalType) {
		return PreviewResult{}, errors.New("reserved internal event type is not allowed")
	}

	rawWebhookID := firstNonEmpty(
		strings.TrimSpace(header.Get(HeaderGitHubDelivery)),
		strings.TrimSpace(header.Get(standardwebhooks.HeaderWebhookID)),
		strings.TrimSpace(header.Get(HeaderLinearDelivery)),
	)
	outboxData := buildCanonicalOutboxData(ev, rawWebhookID, src.ID)
	return PreviewResult{
		Provider:      provider,
		CanonicalType: canonicalType,
		Event:         ev,
		OutboxData:    outboxData,
		Priority:      extractOptionalPriority(doc),
	}, nil
}

// PreviewWebhook runs NormalizeWebhook in dry-run mode without mutating state.
func PreviewWebhook(src domain.Source, rawBody []byte, header http.Header) (PreviewResult, error) {
	return NormalizeWebhook(src, rawBody, header)
}

func resolveIngestProvider(src domain.Source) domain.SourceIngestProvider {
	if src.IngestMapping != nil && src.IngestMapping.Provider != "" {
		return src.IngestMapping.Provider
	}
	switch src.SignatureScheme {
	case domain.WebhookSignatureLinear:
		return domain.SourceIngestProviderLinear
	case domain.WebhookSignatureGitHub:
		return domain.SourceIngestProviderGitHub
	case domain.WebhookSignatureComposio:
		return domain.SourceIngestProviderComposio
	case domain.WebhookSignatureChefGroepStatus:
		return domain.SourceIngestProviderChefGroepStatus
	default:
		return domain.SourceIngestProviderCanonical
	}
}

func checkPayloadTenantConflict(doc map[string]any, sourceTenantID string) error {
	bound := strings.TrimSpace(sourceTenantID)
	if raw, ok := doc["tenant_id"].(string); ok {
		if tid := strings.TrimSpace(raw); tid != "" && (bound == "" || tid != bound) {
			return ErrCrossTenantPayload
		}
	}
	if detail, ok := doc["detail"].(map[string]any); ok {
		if raw, ok := detail["tenant_id"].(string); ok {
			if tid := strings.TrimSpace(raw); tid != "" && (bound == "" || tid != bound) {
				return ErrCrossTenantPayload
			}
		}
	}
	return nil
}

func extractProviderEvent(provider domain.SourceIngestProvider, mapping *domain.SourceIngestMapping, doc map[string]any, header http.Header) webhook.IngestEvent {
	defaultSource := ""
	if mapping != nil {
		defaultSource = strings.TrimSpace(mapping.DefaultSource)
	}
	switch provider {
	case domain.SourceIngestProviderLinear:
		return normalizeLinearPayload(defaultSource, doc)
	case domain.SourceIngestProviderGitHub:
		return normalizeGitHubPayload(defaultSource, doc, header)
	case domain.SourceIngestProviderComposio:
		return normalizeComposioPayload(defaultSource, doc)
	case domain.SourceIngestProviderChefGroepStatus:
		return normalizeChefGroepStatusPayload(defaultSource, doc)
	case domain.SourceIngestProviderCustom:
		return webhook.IngestEvent{Source: defaultSource}
	default:
		return normalizeCanonicalPayload(defaultSource, doc)
	}
}

func normalizeCanonicalPayload(defaultSource string, doc map[string]any) webhook.IngestEvent {
	ev := webhook.IngestEvent{
		SchemaVersion: dotString(doc, "schema_version"),
		Source:        firstNonEmpty(dotString(doc, "source"), defaultSource),
		Type:          dotString(doc, "type"),
		Subject:       dotString(doc, "subject"),
		Label:         dotString(doc, "label"),
		TS:            dotString(doc, "ts"),
		Message:       dotString(doc, "message"),
	}
	if detail, ok := doc["detail"].(map[string]any); ok {
		ev.Detail = sanitizeDetailMap(detail)
	}
	return ev
}

func normalizeLinearPayload(defaultSource string, doc map[string]any) webhook.IngestEvent {
	entityType := strings.ToLower(dotString(doc, "type"))
	action := strings.ToLower(dotString(doc, "action"))
	evType := entityType
	if entityType != "" && action != "" {
		evType = entityType + "." + action
	} else if action != "" {
		evType = action
	}
	detail := map[string]any{}
	copyScalarField(detail, "action", doc, "action")
	copyScalarField(detail, "type", doc, "type")
	copyScalarField(detail, "organization_id", doc, "organizationId")
	copyScalarField(detail, "url", doc, "url")
	copyScalarField(detail, "identifier", doc, "data.identifier")
	copyScalarField(detail, "title", doc, "data.title")
	copyScalarField(detail, "state", doc, "data.state.name")
	copyScalarField(detail, "team", doc, "data.team.key")
	copyScalarField(detail, "priority", doc, "data.priority")
	return webhook.IngestEvent{
		Source:  firstNonEmpty(defaultSource, "linear"),
		Type:    evType,
		Subject: firstNonEmpty(dotString(doc, "data.identifier"), dotString(doc, "data.id")),
		Label:   firstNonEmpty(dotString(doc, "data.team.key"), dotString(doc, "data.state.name")),
		TS:      dotString(doc, "createdAt"),
		Message: dotString(doc, "data.title"),
		Detail:  nonEmptyMap(detail),
	}
}

func normalizeGitHubPayload(defaultSource string, doc map[string]any, header http.Header) webhook.IngestEvent {
	ghEvent := strings.ToLower(firstNonEmpty(strings.TrimSpace(header.Get(HeaderGitHubEvent)), dotString(doc, "event")))
	action := strings.ToLower(dotString(doc, "action"))
	evType := ghEvent
	if ghEvent != "" && action != "" {
		evType = ghEvent + "." + action
	}
	detail := map[string]any{}
	if ghEvent != "" {
		detail["event"] = ghEvent
	}
	copyScalarField(detail, "action", doc, "action")
	copyScalarField(detail, "repository", doc, "repository.full_name")
	copyScalarField(detail, "ref", doc, "ref")
	copyScalarField(detail, "sender", doc, "sender.login")
	copyScalarField(detail, "pull_number", doc, "pull_request.number")
	copyScalarField(detail, "issue_number", doc, "issue.number")
	copyScalarField(detail, "workflow", doc, "workflow_run.name")
	copyScalarField(detail, "conclusion", doc, "workflow_run.conclusion")
	return webhook.IngestEvent{
		Source:  firstNonEmpty(defaultSource, "github"),
		Type:    evType,
		Subject: firstNonEmpty(dotString(doc, "repository.full_name"), dotString(doc, "ref")),
		Label:   firstNonEmpty(dotString(doc, "pull_request.base.ref"), dotString(doc, "repository.default_branch"), dotString(doc, "sender.login")),
		Message: firstNonEmpty(dotString(doc, "pull_request.title"), dotString(doc, "issue.title"), dotString(doc, "head_commit.message")),
		Detail:  nonEmptyMap(detail),
	}
}

func normalizeComposioPayload(defaultSource string, doc map[string]any) webhook.IngestEvent {
	evType := firstNonEmpty(dotString(doc, "type"), dotString(doc, "trigger_name"), dotString(doc, "data.trigger_name"))
	detail := map[string]any{}
	copyScalarField(detail, "trigger_name", doc, "trigger_name")
	copyScalarField(detail, "connection_id", doc, "data.connection_id")
	copyScalarField(detail, "entity_id", doc, "data.entity_id")
	copyScalarField(detail, "app_name", doc, "data.app_name")
	copyScalarField(detail, "toolkit", doc, "data.toolkit")
	copyScalarField(detail, "log_id", doc, "log_id")
	return webhook.IngestEvent{
		Source:  firstNonEmpty(defaultSource, "composio"),
		Type:    strings.ToLower(evType),
		Subject: firstNonEmpty(dotString(doc, "data.connection_id"), dotString(doc, "data.entity_id"), dotString(doc, "id")),
		Label:   firstNonEmpty(dotString(doc, "data.toolkit"), dotString(doc, "data.app_name")),
		TS:      firstNonEmpty(dotString(doc, "timestamp"), dotString(doc, "ts")),
		Message: dotString(doc, "message"),
		Detail:  nonEmptyMap(detail),
	}
}

func normalizeChefGroepStatusPayload(defaultSource string, doc map[string]any) webhook.IngestEvent {
	evType := firstNonEmpty(dotString(doc, "event_type"), dotString(doc, "type"))
	detail := map[string]any{}
	copyScalarField(detail, "incident_id", doc, "incident.id")
	copyScalarField(detail, "component_id", doc, "component.id")
	copyScalarField(detail, "status", doc, "component.status")
	copyScalarField(detail, "impact", doc, "incident.impact")
	copyScalarField(detail, "severity", doc, "severity")
	copyScalarField(detail, "service", doc, "service")
	return webhook.IngestEvent{
		Source:  firstNonEmpty(defaultSource, "chefgroep_status"),
		Type:    strings.ToLower(evType),
		Subject: firstNonEmpty(dotString(doc, "incident.id"), dotString(doc, "component.id"), dotString(doc, "service"), dotString(doc, "subject")),
		Label:   firstNonEmpty(dotString(doc, "incident.impact"), dotString(doc, "component.status"), dotString(doc, "severity"), dotString(doc, "label")),
		TS:      firstNonEmpty(dotString(doc, "timestamp"), dotString(doc, "ts")),
		Message: firstNonEmpty(dotString(doc, "incident.title"), dotString(doc, "message")),
		Detail:  nonEmptyMap(detail),
	}
}

func applyDeclarativeMapping(ev *webhook.IngestEvent, m *domain.SourceIngestMapping, doc map[string]any, header http.Header) {
	if m == nil {
		return
	}
	if m.DefaultSource != "" && ev.Source == "" {
		ev.Source = m.DefaultSource
	}
	if m.EventTypeHeader != "" {
		if val := strings.TrimSpace(header.Get(m.EventTypeHeader)); val != "" {
			ev.Type = val
		}
	}
	if m.EventTypePath != "" {
		if val := dotString(doc, m.EventTypePath); val != "" {
			ev.Type = val
		}
	}
	if len(m.EventTypeMap) > 0 && ev.Type != "" {
		if mapped, ok := m.EventTypeMap[ev.Type]; ok && strings.TrimSpace(mapped) != "" {
			ev.Type = strings.TrimSpace(mapped)
		}
	}
	if m.SubjectPath != "" {
		if val := dotString(doc, m.SubjectPath); val != "" {
			ev.Subject = val
		}
	}
	if m.LabelPath != "" {
		if val := dotString(doc, m.LabelPath); val != "" {
			ev.Label = val
		}
	}
	if m.MessagePath != "" {
		if val := dotString(doc, m.MessagePath); val != "" {
			ev.Message = val
		}
	}
	if m.TimestampPath != "" {
		if val := dotString(doc, m.TimestampPath); val != "" {
			ev.TS = val
		}
	}
	if len(m.DetailFields) > 0 {
		if ev.Detail == nil {
			ev.Detail = make(map[string]any, len(m.DetailFields))
		}
		for dstKey, path := range m.DetailFields {
			if val, ok := extractDotPath(doc, path); ok && val != nil {
				ev.Detail[dstKey] = normalizeScalarOrValue(val)
			}
		}
	}
}

func applySourceLabelMapping(ev *webhook.IngestEvent, labelMapping map[string]string) {
	if len(labelMapping) == 0 || ev.Label == "" {
		return
	}
	if mapped, ok := labelMapping[ev.Label]; ok && strings.TrimSpace(mapped) != "" {
		ev.Label = strings.TrimSpace(mapped)
	}
}

func buildCanonicalOutboxData(ev webhook.IngestEvent, rawWebhookID, sourceID string) map[string]any {
	data := map[string]any{
		"source":    ev.Source,
		"type":      ev.Type,
		"source_id": sourceID,
	}
	if ev.SchemaVersion != "" {
		data["schema_version"] = ev.SchemaVersion
	}
	if ev.Subject != "" {
		data["subject"] = ev.Subject
	}
	if ev.Label != "" {
		data["label"] = ev.Label
	}
	if ev.TS != "" {
		data["ts"] = ev.TS
	}
	if ev.Message != "" {
		data["message"] = ev.Message
	}
	if ev.Detail != nil {
		data["detail"] = ev.Detail
	}
	if rawWebhookID != "" {
		data["webhook_id"] = rawWebhookID
	}
	return data
}
