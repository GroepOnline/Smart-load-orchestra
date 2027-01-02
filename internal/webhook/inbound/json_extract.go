package inbound

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

// maxIngestJSONDepth bounds JSON nesting depth during single-pass webhook
// payload decoding per RFC 8259 section 9.
//
// Class A protocol constant.
// source: https://www.rfc-editor.org/rfc/rfc8259#section-9
// checked: 2027-01-01
const maxIngestJSONDepth = 32

var reservedInternalEventNamespaces = []string{
	"job",
	"attempt",
	"system",
	"approval",
	"ilb",
	"dlq",
	"platform_policy",
	"registration",
	"event_trigger",
	"internal",
}

func decodeBoundedJSONObject(rawBody []byte) (map[string]any, string) {
	dec := json.NewDecoder(bytes.NewReader(rawBody))
	dec.UseNumber()
	tok, err := dec.Token()
	if err != nil {
		return nil, "invalid json payload"
	}
	if delim, ok := tok.(json.Delim); !ok || delim != '{' {
		return nil, "webhook payload must be a JSON object"
	}
	obj, errMsg := decodeObjectBody(dec, 1)
	if errMsg != "" {
		return nil, errMsg
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, "invalid json payload"
	}
	return obj, ""
}

func decodeObjectBody(dec *json.Decoder, depth int) (map[string]any, string) {
	if depth > maxIngestJSONDepth {
		return nil, "json nesting depth exceeded"
	}
	seen := make(map[string]struct{})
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
		folded := strings.ToLower(key)
		if _, dup := seen[folded]; dup {
			return nil, "duplicate or case-colliding json key"
		}
		seen[folded] = struct{}{}
		val, errMsg := decodeJSONValue(dec, depth)
		if errMsg != "" {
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

func decodeJSONValue(dec *json.Decoder, depth int) (any, string) {
	if depth > maxIngestJSONDepth {
		return nil, "json nesting depth exceeded"
	}
	tok, err := dec.Token()
	if err != nil {
		return nil, "invalid json payload"
	}
	if delim, ok := tok.(json.Delim); ok {
		switch delim {
		case '{':
			return decodeObjectBody(dec, depth+1)
		case '[':
			return decodeArrayBody(dec, depth+1)
		default:
			return nil, "invalid json payload"
		}
	}
	return tok, ""
}

func decodeArrayBody(dec *json.Decoder, depth int) ([]any, string) {
	if depth > maxIngestJSONDepth {
		return nil, "json nesting depth exceeded"
	}
	out := make([]any, 0)
	for dec.More() {
		val, errMsg := decodeJSONValue(dec, depth)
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

func canonicalEventType(source, eventType string) string {
	prefix := source + "."
	if strings.HasPrefix(eventType, prefix) {
		return eventType
	}
	return prefix + eventType
}

func isReservedInternalEventNamespace(value string) bool {
	lower := strings.ToLower(strings.TrimSpace(value))
	for _, ns := range reservedInternalEventNamespaces {
		if lower == ns || strings.HasPrefix(lower, ns+".") {
			return true
		}
	}
	return false
}

func sanitizeDetailMap(src map[string]any) map[string]any {
	out := make(map[string]any, len(src))
	for k, v := range src {
		folded := strings.ToLower(strings.TrimSpace(k))
		if folded == "job_id" || folded == "tenant_id" || folded == webhook.OutboxTriggerMetaKey {
			continue
		}
		out[k] = normalizeScalarOrValue(v)
	}
	return nonEmptyMap(out)
}

func normalizeScalarOrValue(v any) any {
	if n, ok := v.(json.Number); ok {
		if i, err := n.Int64(); err == nil {
			return i
		}
		if f, err := n.Float64(); err == nil {
			return f
		}
		return n.String()
	}
	return v
}

func extractOptionalPriority(doc map[string]any) *float64 {
	raw, exists := doc["priority"]
	if !exists || raw == nil {
		return nil
	}
	switch v := raw.(type) {
	case float64:
		return &v
	case json.Number:
		if f, err := v.Float64(); err == nil {
			return &f
		}
	}
	return nil
}

func extractDotPath(doc any, path string) (any, bool) {
	cur := doc
	for seg := range strings.SplitSeq(path, ".") {
		switch node := cur.(type) {
		case map[string]any:
			next, ok := node[seg]
			if !ok {
				return nil, false
			}
			cur = next
		case []any:
			idx, err := strconv.Atoi(seg)
			if err != nil || idx < 0 || idx >= len(node) {
				return nil, false
			}
			cur = node[idx]
		default:
			return nil, false
		}
	}
	return cur, true
}

func dotString(doc map[string]any, path string) string {
	val, ok := extractDotPath(doc, path)
	if !ok || val == nil {
		return ""
	}
	if s, ok := stringifyScalar(val); ok {
		return strings.TrimSpace(s)
	}
	return fmt.Sprint(val)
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

func copyScalarField(dst map[string]any, dstKey string, doc map[string]any, path string) {
	val, ok := extractDotPath(doc, path)
	if !ok || val == nil {
		return
	}
	if s, ok := stringifyScalar(val); ok && strings.TrimSpace(s) != "" {
		dst[dstKey] = normalizeScalarOrValue(val)
	}
}

func nonEmptyMap(m map[string]any) map[string]any {
	if len(m) == 0 {
		return nil
	}
	return m
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}
