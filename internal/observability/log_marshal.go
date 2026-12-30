package observability

import (
	"encoding/json"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"log/slog"
	"slices"
	"strconv"
)

type datadogLogEntry struct {
	DDSource   string         `json:"ddsource"`
	DDTags     string         `json:"ddtags,omitempty"`
	Hostname   string         `json:"hostname,omitempty"`
	Service    string         `json:"service"`
	Status     string         `json:"status"`
	Message    string         `json:"message"`
	Timestamp  int64          `json:"timestamp"`
	TraceID    string         `json:"dd.trace_id,omitempty"`
	SpanID     string         `json:"dd.span_id,omitempty"`
	RequestID  string         `json:"request_id,omitempty"`
	Attributes map[string]any `json:"attributes,omitempty"`
}

func marshalDatadogLog(rec LogRecord, service, source, tags, hostname string) ([]byte, error) {
	ts := rec.Time
	if ts.IsZero() {
		ts = clock.NowUTC()
	}
	entry := datadogLogEntry{
		DDSource:   source,
		DDTags:     tags,
		Hostname:   hostname,
		Service:    service,
		Status:     datadogStatusForLevel(rec.Level),
		Message:    rec.Message,
		Timestamp:  ts.UnixMilli(),
		TraceID:    rec.TraceID,
		SpanID:     rec.SpanID,
		RequestID:  rec.RequestID,
		Attributes: rec.Attrs,
	}
	return json.Marshal([]datadogLogEntry{entry})
}

func datadogStatusForLevel(level slog.Level) string {
	switch {
	case level >= slog.LevelError:
		return "error"
	case level >= slog.LevelWarn:
		return "warn"
	case level <= slog.LevelDebug:
		return "debug"
	default:
		return "info"
	}
}

type otlpLogRecord struct {
	TimeUnixNano   string          `json:"timeUnixNano"`
	SeverityNumber int             `json:"severityNumber"`
	SeverityText   string          `json:"severityText"`
	Body           otlpAnyValue    `json:"body"`
	Attributes     []otlpAttribute `json:"attributes,omitempty"`
	TraceID        string          `json:"traceId,omitempty"`
	SpanID         string          `json:"spanId,omitempty"`
}

type otlpScopeLogs struct {
	Scope struct {
		Name string `json:"name"`
	} `json:"scope"`
	LogRecords []otlpLogRecord `json:"logRecords"`
}

type otlpResourceLogs struct {
	Resource  otlpResource    `json:"resource"`
	ScopeLogs []otlpScopeLogs `json:"scopeLogs"`
}

type otlpLogsPayload struct {
	ResourceLogs []otlpResourceLogs `json:"resourceLogs"`
}

func marshalOTLPLog(rec LogRecord, serviceName, serviceVersion, environment string) ([]byte, error) {
	ts := rec.Time
	if ts.IsZero() {
		ts = clock.NowUTC()
	}
	sevNum, sevText := otlpSeverityForLevel(rec.Level)
	attrs := otlpAttrsFromMap(rec.Attrs)
	if rec.RequestID != "" {
		attrs = append(attrs, stringAttr("request_id", rec.RequestID))
	}
	if rec.TraceID != "" {
		attrs = append(attrs, stringAttr("dd.trace_id", rec.TraceID))
	}
	if rec.SpanID != "" {
		attrs = append(attrs, stringAttr("dd.span_id", rec.SpanID))
	}
	logRec := otlpLogRecord{
		TimeUnixNano:   strconv.FormatInt(ts.UnixNano(), 10),
		SeverityNumber: sevNum,
		SeverityText:   sevText,
		Body:           otlpAnyValue{StringValue: rec.Message},
		Attributes:     attrs,
		TraceID:        rec.TraceID,
		SpanID:         rec.SpanID,
	}
	resAttrs := []otlpAttribute{stringAttr("service.name", serviceName)}
	if serviceVersion != "" {
		resAttrs = append(resAttrs, stringAttr("service.version", serviceVersion))
	}
	if environment != "" {
		resAttrs = append(resAttrs, stringAttr("deployment.environment.name", environment))
	}
	payload := otlpLogsPayload{ResourceLogs: []otlpResourceLogs{{
		Resource:  otlpResource{Attributes: resAttrs},
		ScopeLogs: []otlpScopeLogs{{LogRecords: []otlpLogRecord{logRec}}},
	}}}
	payload.ResourceLogs[0].ScopeLogs[0].Scope.Name = "chefgroep-orchestrator"
	return json.Marshal(payload)
}

func otlpSeverityForLevel(level slog.Level) (int, string) {
	switch {
	case level >= slog.LevelError:
		return 17, "ERROR"
	case level >= slog.LevelWarn:
		return 13, "WARN"
	case level <= slog.LevelDebug:
		return 5, "DEBUG"
	default:
		return 9, "INFO"
	}
}

func otlpAttrsFromMap(m map[string]any) []otlpAttribute {
	if len(m) == 0 {
		return nil
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	out := make([]otlpAttribute, 0, len(keys))
	for _, k := range keys {
		switch v := m[k].(type) {
		case string:
			out = append(out, stringAttr(k, v))
		case int:
			out = append(out, intAttr(k, v))
		case int64:
			out = append(out, otlpAttribute{Key: k, Value: otlpAnyValue{IntValue: strconv.FormatInt(v, 10)}})
		default:
			out = append(out, stringAttr(k, fmt.Sprint(v)))
		}
	}
	return out
}
