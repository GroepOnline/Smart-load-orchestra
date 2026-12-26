package insight

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
)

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
