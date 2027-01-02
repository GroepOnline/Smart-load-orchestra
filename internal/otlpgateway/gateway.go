package otlpgateway

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
)

const retryAfterHeaderSeconds = "1"

type enqueueStatus int

const (
	enqueueAccepted enqueueStatus = iota
	enqueueDropped
	enqueueShuttingDown
)

// Gateway is the stdlib Go OTLP/HTTP fan-out gateway.
type Gateway struct {
	cfg       Config
	metrics   *Metrics
	exporters *fanoutExporters
	spillover *spilloverBuffer
	drainer   *spilloverDrainer
	queue     chan workItem
	ctx       context.Context
	cancel    context.CancelFunc
	workerWG  sync.WaitGroup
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
		spillover, err = newSegmentedSpilloverBuffer(
			cfg.SpilloverDir,
			cfg.SpilloverMaxBytes,
			cfg.SpilloverSegmentMaxBytes,
			func() {
				metrics.recordSpilloverCorrupt(1)
				metrics.recordDropped(1)
			},
		)
		if err != nil {
			return nil, err
		}
		metrics.setSpilloverBytes(spillover.Bytes())
	}
	ctx, cancel := context.WithCancel(context.Background())
	queue := make(chan workItem, cfg.QueueSize)
	var drainer *spilloverDrainer
	if spillover != nil {
		drainer = newSpilloverDrainer(spillover, metrics, queue)
	}
	g := &Gateway{
		cfg:       cfg,
		metrics:   metrics,
		exporters: exporters,
		spillover: spillover,
		drainer:   drainer,
		queue:     queue,
		ctx:       ctx,
		cancel:    cancel,
	}
	g.handler = g.buildHandler()
	for range cfg.Workers {
		g.workerWG.Add(1)
		go g.runWorker()
	}
	g.drainer.Start(ctx)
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
	g.drainer.Stop()
	g.mu.Unlock()

	done := make(chan struct{})
	go func() {
		g.drainer.Wait()
		close(g.queue)
		g.workerWG.Wait()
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

func (g *Gateway) enqueue(item workItem) enqueueStatus {
	g.mu.RLock()
	defer g.mu.RUnlock()
	if g.closed {
		g.metrics.recordDropped(1)
		return enqueueShuttingDown
	}
	select {
	case g.queue <- item:
		g.metrics.recordIngested(1)
		return enqueueAccepted
	default:
		if g.spillover != nil && g.spillover.Append(item) {
			g.metrics.recordIngested(1)
			g.metrics.setSpilloverBytes(g.spillover.Bytes())
			g.drainer.Notify()
			return enqueueAccepted
		}
		g.metrics.recordDropped(1)
		return enqueueDropped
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
	var accepted, dropped int
	var shuttingDown bool
	for i, rec := range records {
		item := workItem{Kind: workKindLog, Log: &records[i], Service: rec.Service}
		if i == 0 && g.cfg.OTLPForward.Endpoint != "" {
			item.RawOTLP = scrubRawOTLPJSON(body)
		}
		switch g.enqueue(item) {
		case enqueueAccepted:
			accepted++
		case enqueueShuttingDown:
			dropped++
			shuttingDown = true
		case enqueueDropped:
			dropped++
		}
	}
	writeIngestResponse(w, accepted, dropped, shuttingDown)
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
	spanCount := len(payload.ResourceSpans)
	switch g.enqueue(workItem{
		Kind:    workKindTrace,
		RawOTLP: scrubbed,
	}) {
	case enqueueAccepted:
		writeIngestResponse(w, spanCount, 0, false)
	case enqueueShuttingDown:
		writeIngestResponse(w, 0, spanCount, true)
	case enqueueDropped:
		writeIngestResponse(w, 0, spanCount, false)
	}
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
	var accepted, dropped int
	var shuttingDown bool
	for i := range events {
		ev := events[i]
		switch g.enqueue(workItem{Kind: workKindEvent, Event: &ev, Service: ev.Service}) {
		case enqueueAccepted:
			accepted++
		case enqueueShuttingDown:
			dropped++
			shuttingDown = true
		case enqueueDropped:
			dropped++
		}
	}
	writeIngestResponse(w, accepted, dropped, shuttingDown)
}

func writeIngestResponse(w http.ResponseWriter, accepted, dropped int, shuttingDown bool) {
	if shuttingDown {
		w.Header().Set("Retry-After", retryAfterHeaderSeconds)
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"error":    "gateway shutting down",
			"accepted": accepted,
			"dropped":  dropped,
		})
		return
	}
	if dropped > 0 {
		w.Header().Set("Retry-After", retryAfterHeaderSeconds)
		writeJSON(w, http.StatusTooManyRequests, map[string]any{
			"error":    "gateway queue saturated",
			"accepted": accepted,
			"dropped":  dropped,
		})
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{
		"accepted": accepted,
		"dropped":  0,
	})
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
