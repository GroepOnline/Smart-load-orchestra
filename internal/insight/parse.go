package insight

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Parse decodes one payload in the named source format. SourceAuto sniffs the
// payload shape; every other source expects that provider's JSON envelope.
func Parse(source Source, data []byte) ([]Event, error) {
	data = bytes.TrimSpace(data)
	if len(data) == 0 {
		return nil, errors.New("empty error payload")
	}
	switch source {
	case SourceAuto:
		return ParseAuto(data)
	case SourceAlert:
		return parseAlertmanager(data)
	case SourceWorkflow:
		return parseWorkflow(data)
	case SourceSentry:
		return parseSentry(data)
	case SourceLog:
		return parseLogs(data)
	default:
		return nil, fmt.Errorf("unsupported input source %q", source)
	}
}

// ParseAuto detects the payload format from its top-level keys. A JSON array is
// parsed element by element; NDJSON log streams are parsed line by line.
func ParseAuto(data []byte) ([]Event, error) {
	data = bytes.TrimSpace(data)
	if len(data) == 0 {
		return nil, errors.New("empty error payload")
	}
	if data[0] == '[' {
		var items []json.RawMessage
		if err := json.Unmarshal(data, &items); err != nil {
			return nil, fmt.Errorf("decode JSON array: %w", err)
		}
		var events []Event
		for index, item := range items {
			parsed, err := parseAutoObject(item)
			if err != nil {
				return nil, fmt.Errorf("array item %d: %w", index, err)
			}
			events = append(events, parsed...)
		}
		return events, nil
	}
	if data[0] == '{' {
		return parseAutoObject(data)
	}
	return parseLogs(data)
}

func parseAutoObject(data []byte) ([]Event, error) {
	var probe map[string]json.RawMessage
	if err := json.Unmarshal(data, &probe); err != nil {
		return nil, fmt.Errorf("decode JSON object: %w", err)
	}
	if len(probe["client_payload"]) > 0 {
		return ParseAuto(probe["client_payload"])
	}
	parser := detectObjectParser(probe)
	if parser == nil {
		return nil, errors.New("unrecognised error payload; pass an explicit --input source")
	}
	return parser(data)
}

type objectParser func([]byte) ([]Event, error)

func detectObjectParser(probe map[string]json.RawMessage) objectParser {
	switch {
	case hasProbeKey(probe, "alerts"):
		return parseAlertmanager
	case isWorkflowProbe(probe):
		return parseWorkflow
	case isSentryProbe(probe):
		return parseSentry
	case hasAnyProbeKey(probe, "level", "severity", "msg", "message"):
		return parseLogs
	default:
		return nil
	}
}

func hasProbeKey(probe map[string]json.RawMessage, key string) bool {
	return len(probe[key]) > 0
}

func hasAnyProbeKey(probe map[string]json.RawMessage, keys ...string) bool {
	for _, key := range keys {
		if hasProbeKey(probe, key) {
			return true
		}
	}
	return false
}

func isWorkflowProbe(probe map[string]json.RawMessage) bool {
	if hasAnyProbeKey(probe, "workflow_run", "workflow_runs", "head_sha", "head_branch", "run_attempt") {
		return true
	}
	return hasAnyProbeKey(probe, "id", "name", "conclusion") &&
		hasProbeKey(probe, "id") && hasProbeKey(probe, "name") && hasProbeKey(probe, "conclusion")
}

func isSentryProbe(probe map[string]json.RawMessage) bool {
	if hasAnyProbeKey(probe, "issues", "culprit", "permalink") {
		return true
	}
	if !hasProbeKey(probe, "data") {
		return false
	}
	var envelope struct {
		Data struct {
			Issue *sentryIssue `json:"issue"`
		} `json:"data"`
	}
	raw, err := json.Marshal(probe)
	if err != nil {
		return false
	}
	return json.Unmarshal(raw, &envelope) == nil && envelope.Data.Issue != nil
}

type alertmanagerPayload struct {
	Version string              `json:"version"`
	Status  string              `json:"status"`
	Alerts  []alertmanagerAlert `json:"alerts"`
}

type alertmanagerAlert struct {
	Status       string            `json:"status"`
	Labels       map[string]string `json:"labels"`
	Annotations  map[string]string `json:"annotations"`
	StartsAt     string            `json:"startsAt"`
	EndsAt       string            `json:"endsAt"`
	GeneratorURL string            `json:"generatorURL"`
	Fingerprint  string            `json:"fingerprint"`
}

func parseAlertmanager(data []byte) ([]Event, error) {
	var payload alertmanagerPayload
	if err := json.Unmarshal(data, &payload); err != nil {
		return nil, fmt.Errorf("decode Alertmanager payload: %w", err)
	}
	if payload.Alerts == nil {
		return nil, errors.New("alertmanager payload has no alerts array")
	}
	events := make([]Event, 0, len(payload.Alerts))
	for _, alert := range payload.Alerts {
		if strings.EqualFold(alert.Status, "resolved") || strings.EqualFold(payload.Status, "resolved") {
			continue
		}
		alertname := strings.TrimSpace(alert.Labels["alertname"])
		if alertname == "" {
			continue
		}
		message := strings.TrimSpace(alert.Annotations["summary"])
		description := strings.TrimSpace(alert.Annotations["description"])
		if message == "" {
			message = description
		}
		if message == "" {
			message = alertname
		}
		fields := map[string]string{
			"alert":       alertname,
			"description": description,
			"instance":    alert.Labels["instance"],
			"job":         alert.Labels["job"],
			"severity":    alert.Labels["severity"],
			"status":      alert.Status,
		}
		if component := alert.Labels["component"]; component != "" {
			fields["component"] = component
		}
		events = append(events, Event{
			Source:     SourceAlert,
			ID:         alertID(alert),
			Signal:     alertname,
			Component:  alert.Labels["component"],
			Severity:   ParseSeverity(alert.Labels["severity"]),
			Message:    message,
			Link:       alert.GeneratorURL,
			OccurredAt: parseTimestamp(alert.StartsAt),
			Fields:     fields,
		})
	}
	return normalizeParsed(events), nil
}

func alertID(alert alertmanagerAlert) string {
	if alert.Fingerprint == "" {
		return ""
	}
	return "alert:" + alert.Fingerprint + ":" + alert.StartsAt
}

func firstText(fields map[string]any, keys ...string) string {
	for _, key := range keys {
		if value := textValue(fields[key]); value != "" {
			return value
		}
	}
	return ""
}

func textValue(value any) string {
	switch typed := value.(type) {
	case nil:
		return ""
	case string:
		return strings.TrimSpace(typed)
	case json.Number:
		return typed.String()
	case bool:
		return strconv.FormatBool(typed)
	case float64:
		return strconv.FormatFloat(typed, 'f', -1, 64)
	default:
		encoded, err := json.Marshal(typed)
		if err != nil {
			return ""
		}
		return string(encoded)
	}
}

var sensitiveFragments = []string{
	"token", "secret", "password", "authorization", "apikey", "dsn",
	"privatekey", "jwt", "cookie", "credential",
}

func isSensitiveKey(key string) bool {
	normalized := strings.NewReplacer("_", "", "-", "", ".", "").Replace(strings.ToLower(key))
	for _, fragment := range sensitiveFragments {
		if strings.Contains(normalized, fragment) {
			return true
		}
	}
	return false
}

func parseTimestamp(raw string) time.Time {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return time.Time{}
	}
	for _, layout := range []string{time.RFC3339Nano, time.RFC3339, "2006-01-02T15:04:05Z0700"} {
		if parsed, err := time.Parse(layout, raw); err == nil {
			return parsed.UTC()
		}
	}
	return time.Time{}
}

func parseTimestampValue(value any) time.Time {
	switch typed := value.(type) {
	case string:
		return parseTimestamp(typed)
	case json.Number:
		return unixTimestamp(typed.String())
	case float64:
		return unixTimestamp(strconv.FormatFloat(typed, 'f', -1, 64))
	default:
		return time.Time{}
	}
}

func unixTimestamp(raw string) time.Time {
	number, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return time.Time{}
	}
	if number > 1e12 {
		return time.UnixMilli(int64(number)).UTC()
	}
	return time.Unix(int64(number), 0).UTC()
}

func firstTime(values ...string) time.Time {
	for _, value := range values {
		if parsed := parseTimestamp(value); !parsed.IsZero() {
			return parsed
		}
	}
	return time.Time{}
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
	}
	return ""
}

func shortSHA(sha string) string {
	sha = strings.TrimSpace(sha)
	if len(sha) > 7 {
		return sha[:7]
	}
	return sha
}

func copyFields(fields map[string]string) map[string]string {
	copied := make(map[string]string, len(fields)+2)
	for key, value := range fields {
		copied[key] = value
	}
	return copied
}

func hashText(text string) string {
	sum := sha256.Sum256([]byte(text))
	return hex.EncodeToString(sum[:])
}
