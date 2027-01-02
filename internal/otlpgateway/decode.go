package otlpgateway

import (
	"encoding/json"
	"strconv"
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
	if len(rawList) == 0 && trimSpaceFast(in.Event) != "" {
		rawList = []rawEventInput{in.rawEventInput}
	}
	out := make([]normalizedEvent, 0, len(rawList))
	for _, raw := range rawList {
		evName := ScrubText(trimSpaceFast(raw.Event))
		if evName == "" {
			continue
		}
		ts := clock.NowUTC()
		if tsRaw := trimSpaceFast(raw.Timestamp); tsRaw != "" {
			if parsed, err := time.Parse(time.RFC3339Nano, tsRaw); err == nil {
				ts = parsed.UTC()
			}
		}
		svc := NormalizeServiceName(raw.Service)
		env := NormalizeEnvironment(raw.Environment)
		traceID := trimSpaceFast(raw.TraceID)
		spanID := trimSpaceFast(raw.SpanID)
		props := stampCanonicalFieldsInPlace(scrubMapInPlace(raw.Properties), svc, env, traceID, spanID)
		out = append(out, normalizedEvent{
			Service:     svc,
			Environment: env,
			Event:       evName,
			DistinctID:  ScrubText(trimSpaceFast(raw.DistinctID)),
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
	total := 0
	for i := range req.ResourceLogs {
		for j := range req.ResourceLogs[i].ScopeLogs {
			total += len(req.ResourceLogs[i].ScopeLogs[j].LogRecords)
		}
	}
	if total == 0 {
		return nil
	}
	out := make([]normalizedLog, 0, total)
	for i := range req.ResourceLogs {
		rl := &req.ResourceLogs[i]
		svc := NormalizeServiceName(firstKVString(rl.Resource.Attributes, "service.name", "service"))
		env := NormalizeEnvironment(firstKVString(rl.Resource.Attributes, "deployment.environment.name", "env", "environment"))
		ver := ScrubText(firstKVString(rl.Resource.Attributes, "service.version"))
		for j := range rl.ScopeLogs {
			sl := &rl.ScopeLogs[j]
			for k := range sl.LogRecords {
				lr := &sl.LogRecords[k]
				recSvc, traceID, spanID, eventName, scrubbed := scrubAndStampLogAttrs(lr.Attributes, svc, env, lr.TraceID, lr.SpanID)
				svc = recSvc
				msg := ScrubText(lr.Body.StringValue)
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
					Synthetic:      containsSyntheticTag(msg) || IsSyntheticProbe(eventName, scrubbed),
				})
			}
		}
	}
	return out
}

type logAttrMeta struct {
	svcName string
	svc     string
	trace   string
	ddTrace string
	span    string
	ddSpan  string
	event   string
}

func (m *logAttrMeta) record(key, val string) {
	switch key {
	case "service.name":
		m.svcName = val
	case "service":
		m.svc = val
	case "trace_id":
		m.trace = val
	case "dd.trace_id":
		m.ddTrace = val
	case "span_id":
		m.span = val
	case "dd.span_id":
		m.ddSpan = val
	case "event.name":
		m.event = val
	}
}

type kvKind uint8

const (
	kvNone kvKind = iota
	kvString
	kvOther
)

func selectKVValue(kv otlpKeyValue) (string, any, kvKind) {
	switch {
	case kv.Value.StringValue != "":
		return kv.Value.StringValue, nil, kvString
	case kv.Value.BoolValue != nil:
		return "", *kv.Value.BoolValue, kvOther
	case kv.Value.IntValue != nil:
		if s, ok := kv.Value.IntValue.(string); ok {
			return s, nil, kvString
		}
		return "", kv.Value.IntValue, kvOther
	case kv.Value.DoubleValue != 0:
		return "", kv.Value.DoubleValue, kvOther
	default:
		return "", nil, kvNone
	}
}

func scrubAndStampLogAttrs(kvs []otlpKeyValue, svc, env, rawTraceID, rawSpanID string) (string, string, string, string, map[string]any) {
	scrubbed := make(map[string]any, len(kvs)+6)
	var meta logAttrMeta
	for _, kv := range kvs {
		if kv.Key == "" {
			continue
		}
		s, val, kind := selectKVValue(kv)
		switch kind {
		case kvNone:
			continue
		case kvString:
			meta.record(kv.Key, s)
			if IsForbiddenKey(kv.Key) {
				scrubbed[kv.Key] = redactedToken
			} else {
				scrubbed[kv.Key] = ScrubText(s)
			}
		case kvOther:
			meta.record(kv.Key, "")
			if IsForbiddenKey(kv.Key) {
				scrubbed[kv.Key] = redactedToken
			} else {
				scrubbed[kv.Key] = scrubAnyValue(val)
			}
		}
	}
	if svc == "unknown" {
		svc = NormalizeServiceName(firstNonEmpty(meta.svcName, meta.svc))
	}
	traceID := firstNonEmpty(rawTraceID, meta.trace, meta.ddTrace)
	spanID := firstNonEmpty(rawSpanID, meta.span, meta.ddSpan)
	eventName := ScrubText(trimSpaceFast(meta.event))
	stampCanonicalFieldsInPlace(scrubbed, svc, env, traceID, spanID)
	return svc, traceID, spanID, eventName, scrubbed
}

func firstKVString(kvs []otlpKeyValue, keys ...string) string {
	for _, key := range keys {
		found := ""
		for _, kv := range kvs {
			if kv.Key != key {
				continue
			}
			s, _, kind := selectKVValue(kv)
			switch kind {
			case kvNone:
			case kvString:
				found = s
			case kvOther:
				found = ""
			}
		}
		if trimmed := trimSpaceFast(found); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if trimmed := trimSpaceFast(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func parseUnixNano(raw string) time.Time {
	if ns, err := strconv.ParseInt(trimSpaceFast(raw), 10, 64); err == nil && ns > 0 {
		return time.Unix(0, ns).UTC()
	}
	return clock.NowUTC()
}

func scrubRawOTLPJSON(raw []byte) json.RawMessage {
	var parsed any
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil
	}
	scrubbed := scrubAnyValueInPlace(parsed)
	out, err := json.Marshal(scrubbed)
	if err != nil {
		return nil
	}
	return out
}
