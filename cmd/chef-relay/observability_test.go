package main

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
	"github.com/GroepOnline/Smart-load-orchestra/internal/relay"
	"github.com/GroepOnline/Smart-load-orchestra/internal/valkeyboot"
)

func TestServeRelayMetricsExposesOTLPCountersAndTracing(t *testing.T) {
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer collector.Close()

	var logBuf bytes.Buffer
	obs, err := observability.NewRuntime(observability.RuntimeConfig{
		Component:     "relay",
		ServiceName:   "chef-relay",
		Version:       "1.0.0",
		LogLevel:      slog.LevelInfo,
		LogWriter:     &logBuf,
		OTLPEndpoint:  collector.URL,
		OTLPTimeout:   2 * time.Second,
		OTLPBatchSize: 1,
		Sentry:        observability.ErrorTrackingConfig{},
	})
	if err != nil {
		t.Fatalf("NewRuntime: %v", err)
	}
	defer func() { _ = obs.Shutdown(context.Background()) }()

	fc, err := relay.LoadFileConfig("../../configs/relay.json")
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := fc.RuntimeConfig("relay-test-otlp")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Shards = []int{0}
	worker, authRes, err := buildWorker(cfg, noopSlotProvider{}, obs.Logger)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = authRes.Close() }()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- serveRelay(ctx, ln, valkeyboot.ReadinessCheck(fakeValkeyConn{pin: noopSlotProvider{}}, time.Second), cfg, worker, obs.Logger, obs)
	}()

	res, err := http.Get("http://" + ln.Addr().String() + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	body, err := io.ReadAll(res.Body)
	_ = res.Body.Close()
	if err != nil {
		t.Fatalf("read /metrics: %v", err)
	}
	if res.Header.Get("traceparent") == "" {
		t.Fatal("expected traceparent header on chef-relay response")
	}
	text := string(body)
	if !strings.Contains(text, "chef_orchestrator_otlp_spans_dropped_total ") {
		t.Fatalf("missing OTLP dropped counter on chef-relay /metrics:\n%s", text)
	}
	if !strings.Contains(text, "chef_orchestrator_otlp_spans_export_failed_total ") {
		t.Fatalf("missing OTLP export failed counter on chef-relay /metrics:\n%s", text)
	}

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("serveRelay shutdown: %v", err)
	}
}
