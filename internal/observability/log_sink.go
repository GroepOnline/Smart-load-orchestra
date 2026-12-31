package observability

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultLogServiceName = "smart-load-orchestra"
	defaultDatadogSite    = "datadoghq.eu"
	defaultDatadogSource  = "go"
)

var allowedDatadogSites = map[string]struct{}{
	"datadoghq.eu":      {},
	"datadoghq.com":     {},
	"us3.datadoghq.com": {},
	"us5.datadoghq.com": {},
	"ap1.datadoghq.com": {},
	"ddog-gov.com":      {},
}

// LogRecord is a structured log event queued for asynchronous external export.
type LogRecord struct {
	Time      time.Time
	Level     slog.Level
	Message   string
	TraceID   string
	SpanID    string
	RequestID string
	Attrs     map[string]any
}

// LogSink is the asynchronous structured log delivery contract implemented by
// LogExporter.
type LogSink interface {
	Emit(record LogRecord)
	Dropped() int64
	Shutdown(ctx context.Context) error
}

// DatadogLogsConfig configures the opt-in Datadog Logs HTTP intake exporter.
// Leaving APIKey empty disables the sink cleanly (returns nil, nil).
type DatadogLogsConfig struct {
	APIKey        string
	Site          string
	IntakeURL     string
	Service       string
	Source        string
	Tags          string
	Hostname      string
	Client        Doer
	Buffer        int
	ExportTimeout time.Duration
}

// OTLPLogsConfig configures the opt-in OTLP/HTTP JSON /v1/logs exporter.
// Leaving both Endpoint and LogsEndpoint empty disables the sink (returns nil, nil).
type OTLPLogsConfig struct {
	Endpoint       string
	LogsEndpoint   string
	RawHeaders     string
	Headers        map[string]string
	ServiceName    string
	ServiceVersion string
	Environment    string
	Client         Doer
	Buffer         int
	ExportTimeout  time.Duration
}

// LogExporter asynchronously delivers scrubbed structured log records to a
// configured HTTP intake (Datadog Logs or OTLP /v1/logs). A nil receiver is a
// safe zero-cost no-op.
type LogExporter struct {
	client   Doer
	endpoint string
	headers  map[string]string
	timeout  time.Duration
	marshal  func(LogRecord) ([]byte, error)
	queue    chan LogRecord
	ctx      context.Context
	cancel   context.CancelFunc
	worker   sync.WaitGroup
	exporterCloseState
	dropped atomic.Int64
}

// NewDatadogLogExporter validates cfg and starts a bounded async Datadog Logs
// exporter. When cfg.APIKey is empty it returns (nil, nil).
func NewDatadogLogExporter(cfg DatadogLogsConfig) (*LogExporter, error) {
	apiKey := strings.TrimSpace(cfg.APIKey)
	if apiKey == "" {
		return nil, nil
	}
	if !isValidHeaderValue(apiKey) {
		return nil, fmt.Errorf("observability: invalid Datadog API key")
	}
	if cfg.Client == nil {
		return nil, fmt.Errorf("observability: Datadog log exporter requires an HTTP client")
	}
	if cfg.ExportTimeout <= 0 {
		return nil, fmt.Errorf("observability: Datadog log exporter requires a positive ExportTimeout")
	}
	endpoint, err := resolveDatadogLogsEndpoint(cfg.Site, cfg.IntakeURL)
	if err != nil {
		return nil, err
	}
	service := strings.TrimSpace(cfg.Service)
	if service == "" {
		service = defaultLogServiceName
	}
	source := strings.TrimSpace(cfg.Source)
	if source == "" {
		source = defaultDatadogSource
	}
	tags := strings.TrimSpace(cfg.Tags)
	hostname := strings.TrimSpace(cfg.Hostname)
	headers := map[string]string{"DD-API-KEY": apiKey}
	marshal := func(rec LogRecord) ([]byte, error) {
		return marshalDatadogLog(rec, service, source, tags, hostname)
	}
	return newLogExporter(cfg.Client, endpoint, headers, cfg.Buffer, cfg.ExportTimeout, marshal), nil
}

// NewOTLPLogExporter validates cfg and starts a bounded async OTLP/HTTP JSON
// /v1/logs exporter. When both Endpoint and LogsEndpoint are empty it returns
// (nil, nil).
func NewOTLPLogExporter(cfg OTLPLogsConfig) (*LogExporter, error) {
	if strings.TrimSpace(cfg.Endpoint) == "" && strings.TrimSpace(cfg.LogsEndpoint) == "" {
		return nil, nil
	}
	if cfg.Client == nil {
		return nil, fmt.Errorf("observability: OTLP log exporter requires an HTTP client")
	}
	if cfg.ExportTimeout <= 0 {
		return nil, fmt.Errorf("observability: OTLP log exporter requires a positive ExportTimeout")
	}
	endpoint, err := ResolveOTLPEndpoint(cfg.LogsEndpoint, cfg.Endpoint, "/v1/logs")
	if err != nil {
		return nil, err
	}
	headers, err := mergeAndValidateHeaders(cfg.RawHeaders, cfg.Headers)
	if err != nil {
		return nil, err
	}
	service := strings.TrimSpace(cfg.ServiceName)
	if service == "" {
		service = defaultLogServiceName
	}
	version := strings.TrimSpace(cfg.ServiceVersion)
	environment := strings.TrimSpace(cfg.Environment)
	marshal := func(rec LogRecord) ([]byte, error) {
		return marshalOTLPLog(rec, service, version, environment)
	}
	return newLogExporter(cfg.Client, endpoint, headers, cfg.Buffer, cfg.ExportTimeout, marshal), nil
}

func resolveDatadogLogsEndpoint(site, intakeURL string) (string, error) {
	if custom := strings.TrimSpace(intakeURL); custom != "" {
		if _, err := validateHTTPURL(custom); err != nil {
			return "", fmt.Errorf("observability: invalid Datadog intake URL %q", intakeURL)
		}
		return custom, nil
	}
	normalized := strings.ToLower(strings.TrimSpace(site))
	if normalized == "" {
		normalized = defaultDatadogSite
	}
	if _, ok := allowedDatadogSites[normalized]; !ok {
		return "", fmt.Errorf("observability: unsupported Datadog site %q", site)
	}
	return "https://http-intake.logs." + normalized + "/api/v2/logs", nil
}

func newLogExporter(
	client Doer,
	endpoint string,
	headers map[string]string,
	buffer int,
	timeout time.Duration,
	marshal func(LogRecord) ([]byte, error),
) *LogExporter {
	if buffer <= 0 {
		buffer = defaultExportBuffer
	}
	ctx, cancel := context.WithCancel(context.Background())
	e := &LogExporter{
		client:   client,
		endpoint: endpoint,
		headers:  headers,
		timeout:  timeout,
		marshal:  marshal,
		queue:    make(chan LogRecord, buffer),
		ctx:      ctx,
		cancel:   cancel,
	}
	e.worker.Add(1)
	go e.run()
	return e
}

// Emit enqueues a scrubbed copy of record for asynchronous delivery. Full
// queues or post-shutdown calls drop the record without blocking.
func (e *LogExporter) Emit(record LogRecord) {
	if e == nil {
		return
	}
	scrubbed := LogRecord{
		Time:      record.Time,
		Level:     record.Level,
		Message:   ScrubString(record.Message),
		TraceID:   record.TraceID,
		SpanID:    record.SpanID,
		RequestID: record.RequestID,
	}
	if len(record.Attrs) > 0 {
		scrubbed.Attrs = scrubAnyMap(record.Attrs)
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.closed {
		e.dropped.Add(1)
		return
	}
	select {
	case e.queue <- scrubbed:
	default:
		e.dropped.Add(1)
	}
}

// Dropped reports how many log records were discarded because the queue was
// full or the exporter had already shut down.
func (e *LogExporter) Dropped() int64 {
	if e == nil {
		return 0
	}
	return e.dropped.Load()
}

// Shutdown stops accepting new log records, drains queued records, and waits
// until ctx expires.
func (e *LogExporter) Shutdown(ctx context.Context) error {
	if e == nil {
		return nil
	}
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil
	}
	e.closed = true
	close(e.queue)
	e.mu.Unlock()

	done := make(chan struct{})
	go func() {
		e.worker.Wait()
		close(done)
	}()
	select {
	case <-done:
		e.cancel()
		return nil
	case <-ctx.Done():
		e.cancel()
		return ctx.Err()
	}
}

func (e *LogExporter) run() {
	defer e.worker.Done()
	for record := range e.queue {
		payload, err := e.marshal(record)
		if err != nil {
			continue
		}
		_, _ = postJSON(e.ctx, e.timeout, e.client, e.endpoint, e.headers, payload)
	}
}

// NewTeeHandler returns an slog.Handler that writes to primary and mirrors
// scrubbed records into each non-nil LogSink. When no non-nil sinks are
// provided, primary is returned unchanged.
func NewTeeHandler(primary slog.Handler, sinks ...LogSink) slog.Handler {
	active := make([]LogSink, 0, len(sinks))
	for _, s := range sinks {
		if !isNilLogSink(s) {
			active = append(active, s)
		}
	}
	if len(active) == 0 {
		return primary
	}
	return &teeLogHandler{primary: primary, sinks: active}
}

func isNilLogSink(s LogSink) bool {
	if s == nil {
		return true
	}
	if exp, ok := s.(*LogExporter); ok {
		return exp == nil
	}
	return false
}

type teeLogHandler struct {
	primary slog.Handler
	sinks   []LogSink
	attrs   map[string]any
	group   string
}

func (h *teeLogHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.primary.Enabled(ctx, level)
}

func (h *teeLogHandler) Handle(ctx context.Context, r slog.Record) error {
	attrs := make(map[string]any, len(h.attrs)+r.NumAttrs())
	maps.Copy(attrs, h.attrs)
	r.Attrs(func(a slog.Attr) bool {
		key := a.Key
		if h.group != "" {
			key = h.group + "." + key
		}
		attrs[key] = slogValueToAny(a.Value)
		return true
	})
	rec := LogRecord{
		Time:    r.Time,
		Level:   r.Level,
		Message: r.Message,
		Attrs:   attrs,
	}
	if span := SpanFromContext(ctx); span != nil {
		rec.TraceID = span.TraceID()
		rec.SpanID = span.Context().SpanIDHex()
	}
	if reqID := RequestIDFromContext(ctx); reqID != "" {
		rec.RequestID = reqID
	}
	for _, sink := range h.sinks {
		sink.Emit(rec)
	}
	return h.primary.Handle(ctx, r)
}

func (h *teeLogHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	merged := make(map[string]any, len(h.attrs)+len(attrs))
	maps.Copy(merged, h.attrs)
	for _, a := range attrs {
		key := a.Key
		if h.group != "" {
			key = h.group + "." + key
		}
		merged[key] = slogValueToAny(a.Value)
	}
	return &teeLogHandler{
		primary: h.primary.WithAttrs(attrs),
		sinks:   h.sinks,
		attrs:   merged,
		group:   h.group,
	}
}

func (h *teeLogHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	nextGroup := name
	if h.group != "" {
		nextGroup = h.group + "." + name
	}
	return &teeLogHandler{
		primary: h.primary.WithGroup(name),
		sinks:   h.sinks,
		attrs:   h.attrs,
		group:   nextGroup,
	}
}
