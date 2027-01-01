package otlpgateway

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
)

// Gateway is the stdlib Go OTLP/HTTP fan-out gateway.
type Gateway struct {
	cfg       Config
	metrics   *Metrics
	exporters *fanoutExporters
	spillover *spilloverBuffer
	queue     chan workItem
	ctx       context.Context
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	mu        sync.RWMutex
	closed    bool
	handler   http.Handler
}

// New validates cfg, initializes downstream exporters and optional spillover
// buffer, and starts background fan-out workers.
func New(cfg Config) (*Gateway, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	metrics := NewMetrics()
	exporters, err := newFanoutExporters(cfg, metrics)
	if err != nil {
		return nil, err
	}
	var spillover *spilloverBuffer
	if cfg.SpilloverDir != "" {
		spillover, err = newSpilloverBuffer(cfg.SpilloverDir, cfg.SpilloverMaxBytes)
		if err != nil {
			return nil, err
		}
		metrics.setSpilloverBytes(spillover.Bytes())
	}
	ctx, cancel := context.WithCancel(context.Background())
	g := &Gateway{
		cfg:       cfg,
		metrics:   metrics,
		exporters: exporters,
		spillover: spillover,
		queue:     make(chan workItem, cfg.QueueSize),
		ctx:       ctx,
		cancel:    cancel,
	}
	g.handler = g.buildHandler()
	g.wg.Add(1)
	go g.runWorker()
	return g, nil
}

// Handler returns the HTTP handler for the gateway.
func (g *Gateway) Handler() http.Handler {
	return g.handler
}

// Metrics returns the gateway metrics collector.
func (g *Gateway) Metrics() *Metrics {
	return g.metrics
}

// Shutdown stops accepting new work and drains queued items until ctx expires.
func (g *Gateway) Shutdown(ctx context.Context) error {
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return nil
	}
	g.closed = true
	close(g.queue)
	g.mu.Unlock()

	done := make(chan struct{})
	go func() {
		g.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		g.cancel()
		return nil
	case <-ctx.Done():
		g.cancel()
		return ctx.Err()
	}
}

func (g *Gateway) buildHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", g.handleHealthz)
	mux.HandleFunc("GET /readyz", g.handleReadyz)
	mux.HandleFunc("GET /metrics", g.handleMetrics)

	authed := g.cfg.Auth.middleware
	mux.Handle("POST /v1/logs", authed(http.HandlerFunc(g.handleLogs)))
	mux.Handle("POST /v1/traces", authed(http.HandlerFunc(g.handleTraces)))
	mux.Handle("POST /v1/events", authed(http.HandlerFunc(g.handleEvents)))
	mux.Handle("GET /v1/parity", authed(http.HandlerFunc(g.handleParity)))
	return mux
}

func (g *Gateway) enqueue(item workItem) bool {
	g.mu.RLock()
	defer g.mu.RUnlock()
	if g.closed {
		g.metrics.recordDropped(1)
		return false
	}
	select {
	case g.queue <- item:
		g.metrics.recordIngested(1)
		return true
	default:
		if g.spillover != nil && g.spillover.Append(item) {
			g.metrics.recordIngested(1)
			g.metrics.setSpilloverBytes(g.spillover.Bytes())
			return true
		}
		g.metrics.recordDropped(1)
		return false
	}
}

func (g *Gateway) runWorker() {
	defer g.wg.Done()
	for item := range g.queue {
		g.exporters.process(g.ctx, item)
		g.drainSpilloverBatch(16)
	}
	for g.spillover != nil && g.spillover.Bytes() > 0 {
		items := g.spillover.Drain(64)
		g.metrics.setSpilloverBytes(g.spillover.Bytes())
		if len(items) == 0 {
			break
		}
		for _, item := range items {
			g.exporters.process(g.ctx, item)
		}
	}
}

func (g *Gateway) drainSpilloverBatch(limit int) {
	if g.spillover == nil || g.spillover.Bytes() == 0 {
		return
	}
	items := g.spillover.Drain(limit)
	g.metrics.setSpilloverBytes(g.spillover.Bytes())
	for _, item := range items {
		g.exporters.process(g.ctx, item)
	}
}

func (g *Gateway) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (g *Gateway) handleReadyz(w http.ResponseWriter, _ *http.Request) {
	snap := g.metrics.Snapshot(len(g.queue))
	writeJSON(w, http.StatusOK, map[string]any{
		"status":       "ready",
		"queue_depth":  snap.QueueDepth,
		"drop_rate":    snap.DropRate,
		"active_pairs": snap.ActivePairs,
		"total_pairs":  snap.TotalPairs,
	})
}

func (g *Gateway) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	var out strings.Builder
	g.metrics.WritePrometheus(&out, len(g.queue))
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, out.String())
}

func (g *Gateway) handleParity(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, g.metrics.Snapshot(len(g.queue)))
}

func (g *Gateway) handleLogs(w http.ResponseWriter, r *http.Request) {
	body, err := readLimitedBody(r, g.cfg.MaxBodyBytes)
	if err != nil {
		writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "payload too large"})
		return
	}
	var payload otlpLogsRequest
	if err := json.Unmarshal(body, &payload); err != nil || len(payload.ResourceLogs) == 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid OTLP logs payload"})
		return
	}
	records := extractNormalizedLogs(payload)
	if len(records) == 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "no log records in payload"})
		return
	}
	for i, rec := range records {
		item := workItem{Kind: workKindLog, Log: &records[i], Service: rec.Service}
		if i == 0 && g.cfg.OTLPForward.Endpoint != "" {
			item.RawOTLP = scrubRawOTLPJSON(body)
		}
		g.enqueue(item)
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"accepted": len(records)})
}

func (g *Gateway) handleTraces(w http.ResponseWriter, r *http.Request) {
	body, err := readLimitedBody(r, g.cfg.MaxBodyBytes)
	if err != nil {
		writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "payload too large"})
		return
	}
	var payload otlpTracesRequest
	if err := json.Unmarshal(body, &payload); err != nil || len(payload.ResourceSpans) == 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid OTLP traces payload"})
		return
	}
	scrubbed := scrubRawOTLPJSON(body)
	g.enqueue(workItem{
		Kind:    workKindTrace,
		RawOTLP: scrubbed,
	})
	writeJSON(w, http.StatusAccepted, map[string]any{"accepted": len(payload.ResourceSpans)})
}

func (g *Gateway) handleEvents(w http.ResponseWriter, r *http.Request) {
	body, err := readLimitedBody(r, g.cfg.MaxBodyBytes)
	if err != nil {
		writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "payload too large"})
		return
	}
	events, err := decodeEventBatch(body)
	if err != nil || len(events) == 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid events payload"})
		return
	}
	for i := range events {
		ev := events[i]
		g.enqueue(workItem{Kind: workKindEvent, Event: &ev, Service: ev.Service})
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"accepted": len(events)})
}

func readLimitedBody(r *http.Request, limit int64) ([]byte, error) {
	defer func() { _ = r.Body.Close() }()
	data, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("body exceeds %d bytes", limit)
	}
	return data, nil
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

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
