package inbound

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"strconv"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

// maxIngestJSONDepth bounds JSON nesting depth during single-pass webhook
// payload decoding per RFC 8259 section 9.
//
// Class A protocol constant.
// source: https://www.rfc-editor.org/rfc/rfc8259#section-9
// checked: 2027-01-01
const maxIngestJSONDepth = 32

// ErrPayloadTenantMismatch indicates an inbound webhook payload attempted to
// specify a tenant_id that conflicts with the Source's bound tenant_id.
var ErrPayloadTenantMismatch = errors.New("webhook payload tenant_id does not match source tenant")

// InboundPreviewResult captures the dry-run normalized output for an inbound
// webhook Source without persisting to the outbox or dispatching triggers.
type InboundPreviewResult struct {
	SourceID           string                         `json:"source_id"`
	TenantID           string                         `json:"tenant_id,omitempty"`
	SignatureScheme    string                         `json:"signature_scheme,omitempty"`
	Vendor             domain.WebhookVendor           `json:"vendor"`
	CanonicalEventType string                         `json:"canonical_event_type"`
	NormalizedEvent    webhook.IngestEvent            `json:"normalized_event"`
	TriggerMetadata    *webhook.OutboxTriggerMetadata `json:"trigger_metadata,omitempty"`
}

// NormalizeInboundWebhook parses rawBody (enforcing maxIngestJSONDepth),
// normalizes vendor-native fields into canonical IngestEvent fields, applies
// declarative SourceIngestMapping overrides, strips untrusted internal keys,
// and enforces reserved internal event namespace guards.
func NormalizeInboundWebhook(src domain.Source, header http.Header, rawBody []byte) (webhook.IngestEvent, string, error) {
	doc, errMsg := decodeBoundedJSONObject(rawBody)
	if errMsg != "" {
		return webhook.IngestEvent{}, "", errors.New(errMsg)
	}
	if err := checkPayloadTenantConflict(doc, src.TenantID); err != nil {
		return webhook.IngestEvent{}, "", err
	}
	vendor := resolveSourceVendor(src)
	var ev webhook.IngestEvent
	switch vendor {
	case domain.WebhookVendorCanonical:
		ev = normalizeGenericPayload(doc, header)
	case domain.WebhookVendorLinear:
		ev = normalizeLinearPayload(doc, header)
	case domain.WebhookVendorGitHub:
		ev = normalizeGitHubPayload(doc, header)
	case domain.WebhookVendorComposio:
		ev = normalizeComposioPayload(doc, header)
	case domain.WebhookVendorChefGroepStatus:
		ev = normalizeChefGroepStatusPayload(doc, header)
	default:
		ev = normalizeGenericPayload(doc, header)
	}
	applyDeclarativeMapping(&ev, src, doc, header)
	ev.TenantID = ""
	ev.Source = strings.TrimSpace(ev.Source)
	ev.Type = strings.TrimSpace(ev.Type)
	ev.Subject = strings.TrimSpace(ev.Subject)
	ev.Label = strings.TrimSpace(ev.Label)
	ev.Message = strings.TrimSpace(ev.Message)
	ev.TS = strings.TrimSpace(ev.TS)
	if ev.Source == "" {
		ev.Source = defaultSourceNameForVendor(vendor)
	}
	if ev.Type == "" {
		return webhook.IngestEvent{}, "", errors.New("normalized event type is required")
	}
	canonicalType := CanonicalEventType(ev.Source, ev.Type)
	if isReservedInternalEventNamespace(ev.Source) || isReservedInternalEventNamespace(canonicalType) {
		return webhook.IngestEvent{}, "", errors.New("reserved internal event type is not allowed")
	}
	sanitizeNormalizedDetail(ev.Detail)
	return ev, canonicalType, nil
}

// PreviewInboundWebhook performs a dry-run normalization of rawBody and header
// against src using the exact production normalization pipeline without
// persisting to the outbox or evaluating EventTriggers.
func PreviewInboundWebhook(src domain.Source, header http.Header, rawBody []byte) (InboundPreviewResult, error) {
	if header == nil {
		header = make(http.Header)
	}
	ev, canonicalType, err := NormalizeInboundWebhook(src, header, rawBody)
	if err != nil {
		return InboundPreviewResult{}, err
	}
	res := InboundPreviewResult{
		SourceID:           src.ID,
		TenantID:           strings.TrimSpace(src.TenantID),
		SignatureScheme:    string(src.SignatureScheme),
		Vendor:             resolveSourceVendor(src),
		CanonicalEventType: canonicalType,
		NormalizedEvent:    ev,
	}
	if tid := strings.TrimSpace(src.TenantID); tid != "" {
		res.TriggerMetadata = &webhook.OutboxTriggerMetadata{
			AuthorizedTenantID: tid,
			RawSource:          ev.Source,
			RawType:            ev.Type,
			Subject:            ev.Subject,
			Label:              ev.Label,
		}
	}
	return res, nil
}

func resolveSourceVendor(src domain.Source) domain.WebhookVendor {
	if src.IngestMapping != nil && src.IngestMapping.Vendor != "" {
		return src.IngestMapping.Vendor
	}
	switch src.SignatureScheme {
	case domain.WebhookSignatureLinear:
		return domain.WebhookVendorLinear
	case domain.WebhookSignatureGitHub:
		return domain.WebhookVendorGitHub
	case domain.WebhookSignatureComposio:
		return domain.WebhookVendorComposio
	case domain.WebhookSignatureStandardWebhooks:
		return domain.WebhookVendorCanonical
	default:
		return domain.WebhookVendorGeneric
	}
}

func defaultSourceNameForVendor(vendor domain.WebhookVendor) string {
	switch vendor {
	case domain.WebhookVendorLinear:
		return "linear"
	case domain.WebhookVendorGitHub:
		return "github"
	case domain.WebhookVendorComposio:
		return "composio"
	case domain.WebhookVendorChefGroepStatus:
		return "chefgroep_status"
	default:
		return "webhook"
	}
}

func checkPayloadTenantConflict(doc map[string]any, boundTenant string) error {
	bound := strings.TrimSpace(boundTenant)
	if bound == "" {
		return nil
	}
	if raw, ok := doc["tenant_id"].(string); ok {
		if tid := strings.TrimSpace(raw); tid != "" && tid != bound {
			return ErrPayloadTenantMismatch
		}
	}
	if detail, ok := doc["detail"].(map[string]any); ok {
		if raw, ok := detail["tenant_id"].(string); ok {
			if tid := strings.TrimSpace(raw); tid != "" && tid != bound {
				return ErrPayloadTenantMismatch
			}
		}
	}
	return nil
}

func applyDeclarativeMapping(ev *webhook.IngestEvent, src domain.Source, doc map[string]any, header http.Header) {
	if ev.Detail == nil {
		ev.Detail = make(map[string]any)
	}
	for k, v := range src.LabelMapping {
		if _, exists := ev.Detail[k]; !exists {
			ev.Detail[k] = v
		}
	}
	m := src.IngestMapping
	if m == nil {
		return
	}
	applyMappingFields(ev, m, doc, header)
	applyMappingDetails(ev.Detail, m, doc)
}

func applyMappingFields(ev *webhook.IngestEvent, m *domain.SourceIngestMapping, doc map[string]any, header http.Header) {
	if m.SourceName != "" {
		ev.Source = m.SourceName
	}
	if m.EventTypeHeader != "" {
		if val := strings.TrimSpace(header.Get(m.EventTypeHeader)); val != "" {
			ev.Type = val
		}
	}
	if m.EventTypePath != "" {
		if val, ok := lookupJSONPathScalar(doc, m.EventTypePath); ok && val != "" {
			ev.Type = val
		}
	}
	assignPathField(doc, m.SubjectPath, &ev.Subject)
	assignPathField(doc, m.LabelPath, &ev.Label)
	assignPathField(doc, m.MessagePath, &ev.Message)
	assignPathField(doc, m.TimestampPath, &ev.TS)
}

func assignPathField(doc map[string]any, path string, dst *string) {
	if path == "" {
		return
	}
	if val, ok := lookupJSONPathScalar(doc, path); ok {
		*dst = val
	}
}

func applyMappingDetails(detail map[string]any, m *domain.SourceIngestMapping, doc map[string]any) {
	for targetKey, path := range m.DetailFields {
		if val, ok := lookupJSONPathScalar(doc, path); ok && val != "" {
			detail[targetKey] = val
		}
	}
	for k, v := range m.StaticLabels {
		detail[k] = v
	}
}

func sanitizeNormalizedDetail(detail map[string]any) {
	if detail == nil {
		return
	}
	delete(detail, webhook.OutboxTriggerMetaKey)
	delete(detail, "tenant_id")
}

func decodeBoundedJSONObject(rawBody []byte) (map[string]any, string) {
	dec := json.NewDecoder(bytes.NewReader(rawBody))
	dec.UseNumber()
	tok, err := dec.Token()
	if err != nil {
		return nil, "invalid json payload"
	}
	delim, ok := tok.(json.Delim)
	if !ok || delim != '{' {
		return nil, "webhook payload must be a JSON object"
	}
	obj, errMsg := decodeBoundedObjectBody(dec, 1)
	if errMsg != "" {
		return nil, errMsg
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, "invalid json payload"
	}
	return obj, ""
}

func decodeBoundedObjectBody(dec *json.Decoder, depth int) (map[string]any, string) {
	if depth > maxIngestJSONDepth {
		return nil, fmt.Sprintf("json payload exceeds max nesting depth %d", maxIngestJSONDepth)
	}
	out := make(map[string]any)
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return nil, "invalid json payload"
		}
		key, ok := keyTok.(string)
		if !ok {
			return nil, "invalid json payload"
		}
		val, errMsg := decodeBoundedValue(dec, depth+1)
		if errMsg != "" {
			return nil, errMsg
		}
		out[key] = val
	}
	if tok, err := dec.Token(); err != nil || tok != json.Delim('}') {
		return nil, "invalid json payload"
	}
	return out, ""
}

func decodeBoundedValue(dec *json.Decoder, depth int) (any, string) {
	if depth > maxIngestJSONDepth {
		return nil, fmt.Sprintf("json payload exceeds max nesting depth %d", maxIngestJSONDepth)
	}
	tok, err := dec.Token()
	if err != nil {
		return nil, "invalid json payload"
	}
	delim, ok := tok.(json.Delim)
	if !ok {
		return tok, ""
	}
	switch delim {
	case '{':
		return decodeBoundedObjectBody(dec, depth)
	case '[':
		var arr []any
		for dec.More() {
			elem, errMsg := decodeBoundedValue(dec, depth+1)
			if errMsg != "" {
				return nil, errMsg
			}
			arr = append(arr, elem)
		}
		if endTok, err := dec.Token(); err != nil || endTok != json.Delim(']') {
			return nil, "invalid json payload"
		}
		return arr, ""
	default:
		return nil, "invalid json payload"
	}
}

func lookupJSONPathScalar(doc map[string]any, path string) (string, bool) {
	rest := strings.TrimSpace(path)
	var cur any = doc
	for {
		part, next, hasDot := strings.Cut(rest, ".")
		if part == "" {
			return "", false
		}
		m, ok := cur.(map[string]any)
		if !ok {
			return "", false
		}
		cur, ok = m[part]
		if !ok || cur == nil {
			return "", false
		}
		if !hasDot {
			return stringifyScalar(cur)
		}
		rest = next
	}
}

func stringifyScalar(v any) (string, bool) {
	switch x := v.(type) {
	case string:
		return x, true
	case json.Number:
		return x.String(), true
	case bool:
		if x {
			return "true", true
		}
		return "false", true
	case float64:
		return strconv.FormatFloat(x, 'g', -1, 64), true
	default:
		return "", false
	}
}

// BuildInboundOutboxData constructs the canonical Event.Data map for a verified
// inbound Control Plane webhook event, attaching _chef_webhook_trigger metadata
// solely from boundTenantID when non-empty.
func BuildInboundOutboxData(sourceID string, ev webhook.IngestEvent, rawDeliveryID, eventID, boundTenantID string) map[string]any {
	data := map[string]any{
		"source_id":   sourceID,
		"source":      ev.Source,
		"type":        ev.Type,
		"delivery_id": rawDeliveryID,
		"event_id":    eventID,
	}
	if ev.Subject != "" {
		data["subject"] = ev.Subject
	}
	if ev.Label != "" {
		data["label"] = ev.Label
	}
	if ev.Message != "" {
		data["message"] = ev.Message
	}
	if ev.TS != "" {
		data["ts"] = ev.TS
	}
	if len(ev.Detail) > 0 {
		cloned := maps.Clone(ev.Detail)
		sanitizeNormalizedDetail(cloned)
		data["detail"] = cloned
	}
	if tid := strings.TrimSpace(boundTenantID); tid != "" {
		data[webhook.OutboxTriggerMetaKey] = webhook.OutboxTriggerMetadata{
			AuthorizedTenantID: tid,
			RawSource:          ev.Source,
			RawType:            ev.Type,
			Subject:            ev.Subject,
			Label:              ev.Label,
		}
	}
	return data
}

// CanonicalEventType returns the canonical "<source>.<type>" event type string.
func CanonicalEventType(source, eventType string) string {
	src := toLowerASCIIFast(strings.TrimSpace(source))
	typ := toLowerASCIIFast(strings.TrimSpace(eventType))
	if src == "" {
		return typ
	}
	if typ == "" || (len(typ) > len(src) && typ[len(src)] == '.' && typ[:len(src)] == src) {
		return typ
	}
	return src + "." + typ
}

func toLowerASCIIFast(s string) string {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 0x80 || (c >= 'A' && c <= 'Z') {
			return strings.ToLower(s)
		}
	}
	return s
}

func isReservedInternalEventNamespace(name string) bool {
	trimmed := strings.TrimSpace(name)
	if dot := strings.IndexByte(trimmed, '.'); dot >= 0 {
		trimmed = trimmed[:dot]
	}
	switch len(trimmed) {
	case 3:
		return strings.EqualFold(trimmed, "job") || strings.EqualFold(trimmed, "ilb") || strings.EqualFold(trimmed, "dlq")
	case 6:
		return strings.EqualFold(trimmed, "system")
	case 7:
		return strings.EqualFold(trimmed, "attempt")
	case 8:
		return strings.EqualFold(trimmed, "approval") || strings.EqualFold(trimmed, "internal")
	case 12:
		return strings.EqualFold(trimmed, "registration")
	case 13:
		return strings.EqualFold(trimmed, "event_trigger")
	case 15:
		return strings.EqualFold(trimmed, "platform_policy")
	default:
		return false
	}
}

// ExtractNumericPriority returns a top-level numeric priority from rawBody if present.
func ExtractNumericPriority(rawBody []byte) (float64, bool, error) {
	var raw map[string]any
	if err := json.Unmarshal(rawBody, &raw); err != nil {
		return 0, false, fmt.Errorf("invalid json payload: %w", err)
	}
	prio, ok := raw["priority"].(float64)
	if !ok {
		return 0, false, nil
	}
	return prio, true, nil
}
