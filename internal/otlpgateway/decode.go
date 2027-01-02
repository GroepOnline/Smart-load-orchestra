package otlpgateway

import (
	"encoding/json"
	"strconv"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
)

// OTLP JSON wire structures (subset needed for fan-out).
type otlpKeyValue struct {
	Key   string `json:"key"`
	Value struct {
		StringValue string  `json:"stringValue"`
		IntValue    any     `json:"intValue"`
		DoubleValue float64 `json:"doubleValue"`
		BoolValue   *bool   `json:"boolValue"`
	} `json:"value"`
}

type otlpLogsRequest struct {
	ResourceLogs []struct {
		Resource struct {
			Attributes []otlpKeyValue `json:"attributes"`
		} `json:"resource"`
		ScopeLogs []struct {
			LogRecords []struct {
				TimeUnixNano   string `json:"timeUnixNano"`
				SeverityNumber int    `json:"severityNumber"`
				SeverityText   string `json:"severityText"`
				Body           struct {
					StringValue string `json:"stringValue"`
				} `json:"body"`
				TraceID    string         `json:"traceId"`
				SpanID     string         `json:"spanId"`
				Attributes []otlpKeyValue `json:"attributes"`
			} `json:"logRecords"`
		} `json:"scopeLogs"`
	} `json:"resourceLogs"`
}

type otlpTracesRequest struct {
	ResourceSpans []json.RawMessage `json:"resourceSpans"`
}

type rawEventInput struct {
	Service     string         `json:"service"`
	Environment string         `json:"environment"`
	Event       string         `json:"event"`
	DistinctID  string         `json:"distinct_id"`
	Timestamp   string         `json:"timestamp"`
	TraceID     string         `json:"trace_id"`
	SpanID      string         `json:"span_id"`
	Properties  map[string]any `json:"properties"`
}

type eventBatchInput struct {
	Events []rawEventInput `json:"events"`
	rawEventInput
}

func decodeEventBatch(body []byte) ([]normalizedEvent, error) {
	var in eventBatchInput
	if err := json.Unmarshal(body, &in); err != nil {
		return nil, err
	}
	rawList := in.Events
	if len(rawList) == 0 && strings.TrimSpace(in.Event) != "" {
		rawList = []rawEventInput{in.rawEventInput}
	}
	out := make([]normalizedEvent, 0, len(rawList))
	for _, raw := range rawList {
		evName := ScrubText(strings.TrimSpace(raw.Event))
		if evName == "" {
			continue
		}
		ts := clock.NowUTC()
		if parsed, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(raw.Timestamp)); err == nil {
			ts = parsed.UTC()
		}
		svc := NormalizeServiceName(raw.Service)
		env := NormalizeEnvironment(raw.Environment)
		traceID := strings.TrimSpace(raw.TraceID)
		spanID := strings.TrimSpace(raw.SpanID)
		props := StampCanonicalFields(ScrubMap(raw.Properties), svc, env, traceID, spanID)
		out = append(out, normalizedEvent{
			Service:     svc,
			Environment: env,
			Event:       evName,
			DistinctID:  ScrubText(strings.TrimSpace(raw.DistinctID)),
			Timestamp:   ts,
			TraceID:     traceID,
			SpanID:      spanID,
			Properties:  props,
			Synthetic:   IsSyntheticProbe(evName, props),
		})
	}
	return out, nil
}

func extractNormalizedLogs(req otlpLogsRequest) []normalizedLog {
	var out []normalizedLog
	for _, rl := range req.ResourceLogs {
		resMap := kvSliceToMap(rl.Resource.Attributes)
		svc := NormalizeServiceName(firstString(resMap, "service.name", "service"))
		env := NormalizeEnvironment(firstString(resMap, "deployment.environment.name", "env", "environment"))
		ver := ScrubText(firstString(resMap, "service.version"))
		for _, sl := range rl.ScopeLogs {
			for _, lr := range sl.LogRecords {
				attrs := kvSliceToMap(lr.Attributes)
				if svc == "unknown" {
					svc = NormalizeServiceName(firstString(attrs, "service.name", "service"))
				}
				traceID := firstNonEmpty(lr.TraceID, firstString(attrs, "trace_id", "dd.trace_id"))
				spanID := firstNonEmpty(lr.SpanID, firstString(attrs, "span_id", "dd.span_id"))
				msg := ScrubText(lr.Body.StringValue)
				eventName := ScrubText(firstString(attrs, "event.name"))
				scrubbed := StampCanonicalFields(ScrubMap(attrs), svc, env, traceID, spanID)
				ts := parseUnixNano(lr.TimeUnixNano)
				out = append(out, normalizedLog{
					Service:        svc,
					Environment:    env,
					Version:        ver,
					Timestamp:      ts,
					SeverityNumber: lr.SeverityNumber,
					SeverityText:   lr.SeverityText,
					Message:        msg,
					EventName:      eventName,
					TraceID:        traceID,
					SpanID:         spanID,
					Attributes:     scrubbed,
					Synthetic:      IsSyntheticProbe(msg+" "+eventName, scrubbed),
				})
			}
		}
	}
	return out
}

func kvSliceToMap(kvs []otlpKeyValue) map[string]any {
	out := make(map[string]any, len(kvs))
	for _, kv := range kvs {
		if kv.Key == "" {
			continue
		}
		switch {
		case kv.Value.StringValue != "":
			out[kv.Key] = kv.Value.StringValue
		case kv.Value.BoolValue != nil:
			out[kv.Key] = *kv.Value.BoolValue
		case kv.Value.IntValue != nil:
			out[kv.Key] = kv.Value.IntValue
		case kv.Value.DoubleValue != 0:
			out[kv.Key] = kv.Value.DoubleValue
		}
	}
	return out
}

func firstString(m map[string]any, keys ...string) string {
	for _, k := range keys {
		if s, ok := m[k].(string); ok && strings.TrimSpace(s) != "" {
			return strings.TrimSpace(s)
		}
	}
	return ""
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func parseUnixNano(raw string) time.Time {
	if ns, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64); err == nil && ns > 0 {
		return time.Unix(0, ns).UTC()
	}
	return clock.NowUTC()
}

func scrubRawOTLPJSON(raw []byte) json.RawMessage {
	var parsed any
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil
	}
	scrubbed := scrubAnyValue(parsed)
	out, err := json.Marshal(scrubbed)
	if err != nil {
		return nil
	}
	return out
}
