package otlpgateway

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
)

type workKind string

const (
	workKindLog   workKind = "log"
	workKindTrace workKind = "trace"
	workKindEvent workKind = "event"
)

type normalizedLog struct {
	Service        string         `json:"service"`
	Environment    string         `json:"environment"`
	Version        string         `json:"version,omitempty"`
	Timestamp      time.Time      `json:"timestamp"`
	SeverityNumber int            `json:"severity_number"`
	SeverityText   string         `json:"severity_text"`
	Message        string         `json:"message"`
	EventName      string         `json:"event_name,omitempty"`
	TraceID        string         `json:"trace_id,omitempty"`
	SpanID         string         `json:"span_id,omitempty"`
	Attributes     map[string]any `json:"attributes,omitempty"`
	Synthetic      bool           `json:"synthetic,omitempty"`
}

type normalizedEvent struct {
	Service     string         `json:"service"`
	Environment string         `json:"environment"`
	Event       string         `json:"event"`
	DistinctID  string         `json:"distinct_id,omitempty"`
	Timestamp   time.Time      `json:"timestamp"`
	TraceID     string         `json:"trace_id,omitempty"`
	SpanID      string         `json:"span_id,omitempty"`
	Properties  map[string]any `json:"properties,omitempty"`
	Synthetic   bool           `json:"synthetic,omitempty"`
}

type workItem struct {
	Kind    workKind         `json:"kind"`
	Log     *normalizedLog   `json:"log,omitempty"`
	Event   *normalizedEvent `json:"event,omitempty"`
	RawOTLP json.RawMessage  `json:"raw_otlp,omitempty"`
	Service string           `json:"service,omitempty"`
}

type fanoutExporters struct {
	client             observability.Doer
	timeout            time.Duration
	ddAPIKey           string
	ddIntakeURL        string
	posthogProdKey     string
	posthogDevKey      string
	posthogCaptureURL  string
	otlpBaseEndpoint   string
	otlpForwardHeaders map[string]string
	sentry             *sentryRouter
	metrics            *Metrics
}

func newFanoutExporters(cfg Config, metrics *Metrics) (*fanoutExporters, error) {
	sentry, err := newSentryRouter(cfg.Sentry, cfg.Client, cfg.ExportTimeout)
	if err != nil {
		return nil, err
	}
	ddIntake := cfg.Datadog.IntakeURL
	if ddIntake == "" && cfg.Datadog.APIKey != "" {
		ddIntake = "https://http-intake.logs." + cfg.Datadog.Site + "/api/v2/logs"
	}
	return &fanoutExporters{
		client:             cfg.Client,
		timeout:            cfg.ExportTimeout,
		ddAPIKey:           cfg.Datadog.APIKey,
		ddIntakeURL:        ddIntake,
		posthogProdKey:     cfg.PostHog.ProdAPIKey,
		posthogDevKey:      cfg.PostHog.DevAPIKey,
		posthogCaptureURL:  cfg.PostHog.Host + "/capture/",
		otlpBaseEndpoint:   cfg.OTLPForward.Endpoint,
		otlpForwardHeaders: cfg.OTLPForward.Headers,
		sentry:             sentry,
		metrics:            metrics,
	}, nil
}

func (f *fanoutExporters) process(ctx context.Context, item workItem) {
	switch item.Kind {
	case workKindLog:
		if item.Log != nil {
			f.fanoutLog(ctx, *item.Log)
		}
		if len(item.RawOTLP) > 0 {
			f.forwardOTLP(ctx, "/v1/logs", item.RawOTLP)
		}
	case workKindTrace:
		if len(item.RawOTLP) > 0 {
			f.forwardOTLP(ctx, "/v1/traces", item.RawOTLP)
		}
	case workKindEvent:
		if item.Event != nil {
			f.fanoutEvent(ctx, *item.Event)
		}
	}
}

func (f *fanoutExporters) fanoutLog(ctx context.Context, rec normalizedLog) {
	if f.ddAPIKey != "" && f.ddIntakeURL != "" {
		if f.sendDatadogLog(ctx, rec) {
			f.metrics.recordExported(rec.Service, PlatformDatadogEU, rec.Synthetic)
		}
	}
	if isErrorLog(rec) && f.sentry != nil {
		if f.sentry.send(ctx, rec) {
			f.metrics.recordExported(rec.Service, PlatformSentry, rec.Synthetic)
		}
	}
	if rec.EventName != "" {
		f.fanoutEvent(ctx, normalizedEvent{
			Service:     rec.Service,
			Environment: rec.Environment,
			Event:       rec.EventName,
			Timestamp:   rec.Timestamp,
			TraceID:     rec.TraceID,
			SpanID:      rec.SpanID,
			Properties:  rec.Attributes,
			Synthetic:   rec.Synthetic,
		})
	}
}

func (f *fanoutExporters) fanoutEvent(ctx context.Context, ev normalizedEvent) {
	apiKey := f.posthogKeyForEnv(ev.Environment)
	if apiKey == "" {
		return
	}
	if f.sendPostHogEvent(ctx, apiKey, ev) {
		f.metrics.recordExported(ev.Service, PlatformPostHogEU, ev.Synthetic)
	}
}

func (f *fanoutExporters) posthogKeyForEnv(env string) string {
	if IsProductionEnvironment(env) {
		return f.posthogProdKey
	}
	return f.posthogDevKey
}

func (f *fanoutExporters) sendDatadogLog(ctx context.Context, rec normalizedLog) bool {
	tags := "env:" + rec.Environment
	if rec.Version != "" {
		tags += ",version:" + rec.Version
	}
	entry := map[string]any{
		"ddsource":   "otlp-gateway",
		"service":    rec.Service,
		"ddtags":     tags,
		"status":     datadogStatus(rec),
		"message":    rec.Message,
		"timestamp":  rec.Timestamp.UnixMilli(),
		"attributes": rec.Attributes,
	}
	if rec.TraceID != "" {
		entry["trace_id"] = rec.TraceID
		entry["dd.trace_id"] = rec.TraceID
	}
	if rec.SpanID != "" {
		entry["span_id"] = rec.SpanID
		entry["dd.span_id"] = rec.SpanID
	}
	payload, err := json.Marshal([]map[string]any{entry})
	if err != nil {
		return false
	}
	headers := map[string]string{"DD-API-KEY": f.ddAPIKey}
	return f.postJSON(ctx, f.ddIntakeURL, headers, payload)
}

func (f *fanoutExporters) sendPostHogEvent(ctx context.Context, apiKey string, ev normalizedEvent) bool {
	props := ScrubMap(ev.Properties)
	props["service.name"] = ev.Service
	props["deployment.environment.name"] = ev.Environment
	props["$process_person_profile"] = false
	props["$geoip_disable"] = true
	if ev.TraceID != "" {
		props["trace_id"] = ev.TraceID
	}
	if ev.SpanID != "" {
		props["span_id"] = ev.SpanID
	}
	distinctID := strings.TrimSpace(ev.DistinctID)
	if distinctID == "" {
		distinctID = strings.ToLower(ev.Service)
	}
	payload, err := json.Marshal(map[string]any{
		"api_key":     apiKey,
		"event":       ev.Event,
		"distinct_id": distinctID,
		"timestamp":   ev.Timestamp.UTC().Format(time.RFC3339Nano),
		"properties":  props,
	})
	if err != nil {
		return false
	}
	return f.postJSON(ctx, f.posthogCaptureURL, nil, payload)
}

func (f *fanoutExporters) forwardOTLP(ctx context.Context, path string, payload []byte) {
	if f.otlpBaseEndpoint == "" {
		return
	}
	_ = f.postJSON(ctx, f.otlpBaseEndpoint+path, f.otlpForwardHeaders, payload)
}

func (f *fanoutExporters) postJSON(ctx context.Context, endpoint string, headers map[string]string, payload []byte) bool {
	reqCtx, cancel := context.WithTimeout(ctx, f.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return false
	}
	req.Header.Set("Content-Type", "application/json")
	if len(headers) > 0 {
		keys := make([]string, 0, len(headers))
		for k := range headers {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			req.Header.Set(k, headers[k])
		}
	}
	res, err := f.client.Do(req)
	if err != nil {
		return false
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 4096))
	_ = res.Body.Close()
	return res.StatusCode >= 200 && res.StatusCode < 300
}

func isErrorLog(rec normalizedLog) bool {
	if rec.SeverityNumber >= 17 {
		return true
	}
	sev := strings.ToUpper(strings.TrimSpace(rec.SeverityText))
	return sev == "ERROR" || sev == "FATAL" || sev == "CRITICAL"
}

func datadogStatus(rec normalizedLog) string {
	if isErrorLog(rec) {
		return "error"
	}
	if rec.SeverityNumber >= 13 || strings.EqualFold(rec.SeverityText, "WARN") {
		return "warn"
	}
	if rec.SeverityNumber > 0 && rec.SeverityNumber <= 8 {
		return "debug"
	}
	return "info"
}
