package webhook

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
)

// maxIngestJSONDepth bounds JSON nesting depth during single-pass webhook
// payload decoding per RFC 8259 section 9.
//
// Class A protocol constant.
// source: https://www.rfc-editor.org/rfc/rfc8259#section-9
// checked: 2026-12-31
const maxIngestJSONDepth = 32

func isReservedInternalEventNamespace(value string) bool {
	seg := strings.TrimSpace(value)
	if dot := strings.IndexByte(seg, '.'); dot >= 0 {
		seg = seg[:dot]
	}
	switch len(seg) {
	case 3:
		return strings.EqualFold(seg, "job") || strings.EqualFold(seg, "ilb") || strings.EqualFold(seg, "dlq")
	case 6:
		return strings.EqualFold(seg, "system")
	case 7:
		return strings.EqualFold(seg, "attempt")
	case 8:
		return strings.EqualFold(seg, "approval") || strings.EqualFold(seg, "internal")
	case 12, 13, 15:
		return strings.EqualFold(seg, "registration") || strings.EqualFold(seg, "event_trigger") || strings.EqualFold(seg, "platform_policy")
	}
	return false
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

func parseIngestEvent(rawBody []byte, header http.Header) (IngestEvent, string) {
	ev, errMsg := decodeCanonicalIngestEvent(rawBody)
	if errMsg != "" {
		return IngestEvent{}, errMsg
	}
	ev.SchemaVersion = strings.TrimSpace(ev.SchemaVersion)
	ev.TenantID = strings.TrimSpace(ev.TenantID)
	ev.Source = strings.TrimSpace(ev.Source)
	ev.Type = strings.TrimSpace(ev.Type)
	ev.Subject = strings.TrimSpace(ev.Subject)
	if ev.Source == "" {
		return IngestEvent{}, "event source is required"
	}
	if ev.Type == "" {
		return IngestEvent{}, "event type is required"
	}
	canonicalType := canonicalEventType(ev.Source, ev.Type)
	if isReservedInternalEventNamespace(ev.Source) || isReservedInternalEventNamespace(canonicalType) {
		return IngestEvent{}, "reserved internal event type is not allowed"
	}
	version := ev.SchemaVersion
	if version == "" {
		version = strings.TrimSpace(header.Get(HeaderSpoorEventVersion))
	}
	if version != "" && version != "1" && version != "1.0" {
		return IngestEvent{}, "unsupported event schema_version"
	}
	return ev, ""
}

func decodeCanonicalIngestEvent(rawBody []byte) (IngestEvent, string) {
	dec := json.NewDecoder(bytes.NewReader(rawBody))
	tok, err := dec.Token()
	if err != nil {
		return IngestEvent{}, "invalid json payload"
	}
	delim, ok := tok.(json.Delim)
	if !ok || delim != '{' {
		return IngestEvent{}, "invalid event payload"
	}

	var ev IngestEvent
	seen := make(map[string]struct{}, 8)
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return IngestEvent{}, "invalid json payload"
		}
		key, ok := keyTok.(string)
		if !ok {
			return IngestEvent{}, "invalid json payload"
		}
		if errMsg := checkIngestObjectKey(key, seen); errMsg != "" {
			return IngestEvent{}, errMsg
		}
		if errMsg := assignIngestTopLevelField(dec, key, &ev); errMsg != "" {
			return IngestEvent{}, errMsg
		}
	}
	endTok, err := dec.Token()
	if err != nil {
		return IngestEvent{}, "invalid json payload"
	}
	if endDelim, ok := endTok.(json.Delim); !ok || endDelim != '}' {
		return IngestEvent{}, "invalid json payload"
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return IngestEvent{}, "invalid json payload"
	}
	return ev, ""
}

func checkIngestObjectKey(key string, seen map[string]struct{}) string {
	folded := toLowerASCIIFast(key)
	if _, dup := seen[folded]; dup {
		return "duplicate or case-colliding json key"
	}
	seen[folded] = struct{}{}
	if folded == "job_id" {
		return "untrusted job_id field is not allowed in webhook payload"
	}
	if folded == "tenant_id" && key != "tenant_id" {
		return "non-canonical tenant_id key is not allowed"
	}
	return ""
}

func assignIngestTopLevelField(dec *json.Decoder, key string, ev *IngestEvent) string {
	switch key {
	case "schema_version":
		return decodeOptionalStringField(dec, &ev.SchemaVersion)
	case "tenant_id":
		return decodeOptionalStringField(dec, &ev.TenantID)
	case "source":
		return decodeOptionalStringField(dec, &ev.Source)
	case "type":
		return decodeOptionalStringField(dec, &ev.Type)
	case "subject":
		return decodeOptionalStringField(dec, &ev.Subject)
	case "label":
		return decodeOptionalStringField(dec, &ev.Label)
	case "ts":
		return decodeOptionalStringField(dec, &ev.TS)
	case "message":
		return decodeOptionalStringField(dec, &ev.Message)
	case "detail":
		detail, errMsg := decodeOptionalDetailObject(dec)
		if errMsg != "" {
			return errMsg
		}
		ev.Detail = detail
		return ""
	default:
		_, errMsg := decodeCanonicalJSONValue(dec, 1, false)
		return errMsg
	}
}

func decodeOptionalStringField(dec *json.Decoder, dst *string) string {
	tok, err := dec.Token()
	if err != nil {
		return "invalid json payload"
	}
	if tok == nil {
		*dst = ""
		return ""
	}
	s, ok := tok.(string)
	if !ok {
		return "invalid event payload"
	}
	*dst = s
	return ""
}

func decodeOptionalDetailObject(dec *json.Decoder) (map[string]any, string) {
	tok, err := dec.Token()
	if err != nil {
		return nil, "invalid json payload"
	}
	if tok == nil {
		return nil, ""
	}
	delim, ok := tok.(json.Delim)
	if !ok || delim != '{' {
		return nil, "invalid event payload"
	}
	return decodeCanonicalJSONObjectBody(dec, 1, true)
}

func decodeCanonicalJSONValue(dec *json.Decoder, depth int, insideDetail bool) (any, string) {
	if depth > maxIngestJSONDepth {
		return nil, "json nesting depth exceeded"
	}
	tok, err := dec.Token()
	if err != nil {
		return nil, "invalid json payload"
	}
	switch v := tok.(type) {
	case json.Delim:
		switch v {
		case '{':
			return decodeCanonicalJSONObjectBody(dec, depth+1, insideDetail)
		case '[':
			return decodeCanonicalJSONArrayBody(dec, depth+1, insideDetail)
		default:
			return nil, "invalid json payload"
		}
	default:
		return v, ""
	}
}

func decodeCanonicalJSONObjectBody(dec *json.Decoder, depth int, insideDetail bool) (map[string]any, string) {
	if depth > maxIngestJSONDepth {
		return nil, "json nesting depth exceeded"
	}
	seen := make(map[string]struct{}, 4)
	out := make(map[string]any, 4)
	for dec.More() {
		key, errMsg := decodeCanonicalJSONObjectKey(dec, seen, insideDetail)
		if errMsg != "" {
			return nil, errMsg
		}
		val, errMsg := decodeCanonicalJSONValue(dec, depth, insideDetail)
		if errMsg != "" {
			return nil, errMsg
		}
		if errMsg := validateDetailEntryValue(key, val, depth, insideDetail); errMsg != "" {
			return nil, errMsg
		}
		out[key] = val
	}
	endTok, err := dec.Token()
	if err != nil {
		return nil, "invalid json payload"
	}
	if endDelim, ok := endTok.(json.Delim); !ok || endDelim != '}' {
		return nil, "invalid json payload"
	}
	return out, ""
}

func decodeCanonicalJSONObjectKey(dec *json.Decoder, seen map[string]struct{}, insideDetail bool) (string, string) {
	keyTok, err := dec.Token()
	if err != nil {
		return "", "invalid json payload"
	}
	key, ok := keyTok.(string)
	if !ok {
		return "", "invalid json payload"
	}
	if insideDetail {
		if errMsg := checkIngestObjectKey(key, seen); errMsg != "" {
			return "", errMsg
		}
		return key, ""
	}
	folded := toLowerASCIIFast(key)
	if _, dup := seen[folded]; dup {
		return "", "duplicate or case-colliding json key"
	}
	seen[folded] = struct{}{}
	return key, ""
}

func validateDetailEntryValue(key string, val any, depth int, insideDetail bool) string {
	if !insideDetail || depth != 1 || key != "tenant_id" || val == nil {
		return ""
	}
	if _, ok := val.(string); !ok {
		return "invalid event detail tenant_id"
	}
	return ""
}

func decodeCanonicalJSONArrayBody(dec *json.Decoder, depth int, insideDetail bool) ([]any, string) {
	if depth > maxIngestJSONDepth {
		return nil, "json nesting depth exceeded"
	}
	out := make([]any, 0)
	for dec.More() {
		val, errMsg := decodeCanonicalJSONValue(dec, depth, insideDetail)
		if errMsg != "" {
			return nil, errMsg
		}
		out = append(out, val)
	}
	endTok, err := dec.Token()
	if err != nil {
		return nil, "invalid json payload"
	}
	if endDelim, ok := endTok.(json.Delim); !ok || endDelim != ']' {
		return nil, "invalid json payload"
	}
	return out, ""
}
