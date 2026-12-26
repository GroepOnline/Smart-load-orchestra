package insight

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"
)

type sentryEnvelope struct {
	Action string `json:"action"`
	Data   struct {
		Issue *sentryIssue `json:"issue"`
	} `json:"data"`
	Issues []sentryIssue `json:"issues"`
}

type sentryIssue struct {
	ID        string          `json:"id"`
	Title     string          `json:"title"`
	Culprit   string          `json:"culprit"`
	Level     string          `json:"level"`
	Status    string          `json:"status"`
	Permalink string          `json:"permalink"`
	Count     json.RawMessage `json:"count"`
	FirstSeen string          `json:"firstSeen"`
	LastSeen  string          `json:"lastSeen"`
	Metadata  struct {
		Type  string `json:"type"`
		Value string `json:"value"`
	} `json:"metadata"`
	Project struct {
		Slug string `json:"slug"`
	} `json:"project"`
}

func parseSentry(data []byte) ([]Event, error) {
	var envelope sentryEnvelope
	if err := json.Unmarshal(data, &envelope); err != nil {
		var issues []sentryIssue
		if arrayErr := json.Unmarshal(data, &issues); arrayErr != nil {
			return nil, fmt.Errorf("decode Sentry payload: %w", err)
		}
		envelope.Issues = issues
	}
	if envelope.Action == "resolved" || envelope.Action == "ignored" || envelope.Action == "assigned" {
		return nil, nil
	}
	issues := envelope.Issues
	if envelope.Data.Issue != nil {
		issues = append(issues, *envelope.Data.Issue)
	}
	if len(issues) == 0 {
		var single sentryIssue
		if err := json.Unmarshal(data, &single); err != nil {
			return nil, fmt.Errorf("decode Sentry issue: %w", err)
		}
		issues = []sentryIssue{single}
	}
	var events []Event
	for _, issue := range issues {
		if sentryClosed(issue.Status) {
			continue
		}
		message := issue.Title
		if issue.Metadata.Value != "" && !strings.Contains(message, issue.Metadata.Value) {
			message = strings.TrimSpace(message + ": " + issue.Metadata.Value)
		}
		if message == "" {
			continue
		}
		fields := map[string]string{
			"issue_id":   issue.ID,
			"culprit":    issue.Culprit,
			"level":      issue.Level,
			"status":     issue.Status,
			"first_seen": issue.FirstSeen,
			"project":    issue.Project.Slug,
			"count":      rawCount(issue.Count),
		}
		events = append(events, Event{
			Source:     SourceSentry,
			ID:         "sentry:" + issue.ID,
			Signal:     firstNonEmpty(issue.Culprit, issue.Title),
			Severity:   ParseSeverity(issue.Level),
			Message:    message,
			Link:       issue.Permalink,
			OccurredAt: firstTime(issue.LastSeen, issue.FirstSeen),
			Count:      parseCount(issue.Count),
			Fields:     fields,
		})
	}
	return normalizeParsed(events), nil
}

func sentryClosed(status string) bool {
	switch strings.ToLower(status) {
	case "resolved", "ignored", "muted":
		return true
	default:
		return false
	}
}

func rawCount(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var text string
	if err := json.Unmarshal(raw, &text); err == nil {
		return text
	}
	return string(raw)
}

func parseCount(raw json.RawMessage) int {
	text := rawCount(raw)
	value, err := strconv.Atoi(strings.TrimSpace(text))
	if err != nil || value < 1 {
		return 1
	}
	return value
}

func parseLogs(data []byte) ([]Event, error) {
	scanner := bufio.NewScanner(bytes.NewReader(data))
	scanner.Buffer(make([]byte, 0, 64*1024), 1<<20)
	var events []Event
	line := 0
	for scanner.Scan() {
		line++
		raw := bytes.TrimSpace(scanner.Bytes())
		if len(raw) == 0 {
			continue
		}
		var object map[string]any
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.UseNumber()
		if err := decoder.Decode(&object); err != nil {
			return nil, fmt.Errorf("log line %d: %w", line, err)
		}
		event, ok := logEvent(object, string(raw))
		if ok {
			events = append(events, event)
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("read error logs: %w", err)
	}
	return normalizeParsed(events), nil
}

func normalizeParsed(events []Event) []Event {
	for index := range events {
		if component := normalizeComponent(events[index].Component); component != "" {
			events[index].Component = component
		} else {
			events[index].Component = inferComponent(events[index])
		}
		if events[index].Count < 1 {
			events[index].Count = 1
		}
	}
	return events
}

func logEvent(object map[string]any, raw string) (Event, bool) {
	fields := lowerKeys(object)
	level := textValue(fields["level"])
	if level == "" {
		level = textValue(fields["severity"])
	}
	if level == "" {
		level = textValue(fields["lvl"])
	}
	severity := ParseSeverity(level)
	if severity < SeverityError {
		return Event{}, false
	}
	message := firstText(fields, "msg", "message", "error")
	signal := firstText(fields, "logger", "component", "service", "scope", "subsystem")
	if signal == "" {
		signal = "runtime-log"
	}
	message = firstNonEmpty(message, signal+" emitted an error without a message")
	event := Event{
		Source:     SourceLog,
		ID:         "log:" + hashText(raw)[:16],
		Signal:     signal,
		Component:  firstText(fields, "component", "service"),
		Severity:   severity,
		Message:    message,
		Link:       firstText(fields, "url", "request_url"),
		TraceID:    traceID(fields),
		OccurredAt: parseTimestampValue(fields["time"]),
		Fields:     logFields(fields),
	}
	if event.OccurredAt.IsZero() {
		event.OccurredAt = parseTimestampValue(fields["ts"])
	}
	return event, true
}

func logFields(fields map[string]any) map[string]string {
	skip := map[string]bool{
		"level": true, "lvl": true, "severity": true, "msg": true, "message": true,
		"time": true, "ts": true, "timestamp": true, "@timestamp": true,
		"trace_id": true, "traceid": true, "traceparent": true,
		"logger": true, "component": true, "service": true, "scope": true, "subsystem": true,
		"error": true, "url": true, "request_url": true,
	}
	result := map[string]string{}
	for key, value := range fields {
		if skip[key] || isSensitiveKey(key) {
			if isSensitiveKey(key) {
				result[key] = "[REDACTED]"
			}
			continue
		}
		text := textValue(value)
		if text != "" {
			result[key] = truncateRunes(text, fieldLimit)
		}
	}
	return result
}

func traceID(fields map[string]any) string {
	for _, key := range []string{"trace_id", "traceid", "traceparent"} {
		value := textValue(fields[key])
		if value == "" {
			continue
		}
		parts := strings.Split(value, "-")
		if key == "traceparent" && len(parts) == 4 {
			return parts[1]
		}
		return value
	}
	return ""
}

func lowerKeys(object map[string]any) map[string]any {
	result := make(map[string]any, len(object))
	for key, value := range object {
		result[strings.ToLower(key)] = value
	}
	return result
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
