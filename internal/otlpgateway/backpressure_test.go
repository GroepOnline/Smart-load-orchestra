package otlpgateway

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestConfigWorkersAndSpilloverBounds(t *testing.T) {
	t.Setenv("CHEF_OTLP_GATEWAY_BEARER_TOKEN", "tok")
	t.Setenv("CHEF_OTLP_GATEWAY_WORKERS", "8")
	t.Setenv("CHEF_OTLP_GATEWAY_SPILLOVER_SEGMENT_MAX_BYTES", "65536")

	cfg, err := ConfigFromEnv(http.DefaultClient)
	if err != nil {
		t.Fatalf("ConfigFromEnv: %v", err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if cfg.Workers != 8 {
		t.Fatalf("Workers = %d; want 8", cfg.Workers)
	}
	if cfg.SpilloverSegmentMaxBytes != 65536 {
		t.Fatalf("SpilloverSegmentMaxBytes = %d; want 65536", cfg.SpilloverSegmentMaxBytes)
	}

	cfg.Workers = maxWorkers + 1
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected error when Workers exceeds maxWorkers")
	}

	t.Setenv("CHEF_OTLP_GATEWAY_WORKERS", "-2")
	if _, err := ConfigFromEnv(http.DefaultClient); err == nil {
		t.Fatal("expected error for negative CHEF_OTLP_GATEWAY_WORKERS")
	}
}

func TestWorkerPoolProcessesExportsConcurrently(t *testing.T) {
	t.Parallel()
	const workers = 4
	var inFlight atomic.Int32
	var maxInFlight atomic.Int32
	allArrived := make(chan struct{})
	var closeOnce sync.Once

	phSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		cur := inFlight.Add(1)
		defer inFlight.Add(-1)
		for {
			prev := maxInFlight.Load()
			if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
				break
			}
		}
		if cur >= workers {
			closeOnce.Do(func() { close(allArrived) })
		}
		select {
		case <-allArrived:
		case <-time.After(2 * time.Second):
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer phSrv.Close()

	gw, err := New(Config{
		Client:        http.DefaultClient,
		Auth:          AuthConfig{BearerTokens: []string{"tok"}},
		PostHog:       PostHogConfig{ProdAPIKey: "ph-prod", Host: phSrv.URL},
		Workers:       workers,
		QueueSize:     32,
		ExportTimeout: 3 * time.Second,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	srv := httptest.NewServer(gw.Handler())
	defer srv.Close()

	body := `{"events":[{"service":"spoor","environment":"production","event":"e1"},{"service":"spoor","environment":"production","event":"e2"},{"service":"spoor","environment":"production","event":"e3"},{"service":"spoor","environment":"production","event":"e4"}]}`
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, srv.URL+"/v1/events", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer tok")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST /v1/events: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("status = %d; want 202", resp.StatusCode)
	}

	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := gw.Shutdown(shutCtx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if maxInFlight.Load() < workers {
		t.Fatalf("max concurrent exports = %d; want >= %d", maxInFlight.Load(), workers)
	}
}

func TestGatewayBackpressureReturns429WithRetryAfterAndCounts(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	started := make(chan struct{}, 1)
	slowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		select {
		case started <- struct{}{}:
		default:
		}
		<-release
		w.WriteHeader(http.StatusOK)
	}))
	defer slowSrv.Close()

	gw, err := New(Config{
		Client:        http.DefaultClient,
		Auth:          AuthConfig{BearerTokens: []string{"tok"}},
		PostHog:       PostHogConfig{ProdAPIKey: "ph-prod", Host: slowSrv.URL},
		Datadog:       DatadogConfig{APIKey: "dd-key", IntakeURL: slowSrv.URL},
		OTLPForward:   OTLPForwardConfig{Endpoint: slowSrv.URL},
		Workers:       1,
		QueueSize:     1,
		ExportTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() {
		close(release)
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = gw.Shutdown(shutCtx)
	}()

	srv := httptest.NewServer(gw.Handler())
	defer srv.Close()

	// Occupy the single worker so the queue stays full.
	post := func(path, payload string) (*http.Response, map[string]any) {
		t.Helper()
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, srv.URL+path, strings.NewReader(payload))
		req.Header.Set("Authorization", "Bearer tok")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("POST %s: %v", path, err)
		}
		raw, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		var decoded map[string]any
		if err := json.Unmarshal(raw, &decoded); err != nil {
			t.Fatalf("decode %s body %q: %v", path, string(raw), err)
		}
		return resp, decoded
	}

	resp, _ := post("/v1/events", `{"service":"spoor","environment":"production","event":"blocker"}`)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("blocker status = %d; want 202", resp.StatusCode)
	}
	<-started

	// Fill the 1-slot queue and overflow in a single batch of 3 events: 1 accepted, 2 dropped.
	evResp, evBody := post("/v1/events", `{"events":[{"service":"spoor","environment":"production","event":"q1"},{"service":"spoor","environment":"production","event":"d1"},{"service":"spoor","environment":"production","event":"d2"}]}`)
	if evResp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("events saturated status = %d; want 429 (body=%v)", evResp.StatusCode, evBody)
	}
	if evResp.Header.Get("Retry-After") == "" {
		t.Fatal("events 429 missing Retry-After header")
	}
	if evBody["accepted"] != float64(1) || evBody["dropped"] != float64(2) {
		t.Fatalf("events 429 counts = %v; want accepted=1 dropped=2", evBody)
	}

	// Queue is now full: logs and traces must also return 429 with Retry-After and dropped counts.
	logPayload := `{"resourceLogs":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"spoor"}}]},"scopeLogs":[{"logRecords":[{"severityNumber":17,"body":{"stringValue":"err1"}},{"severityNumber":17,"body":{"stringValue":"err2"}}]}]}]}`
	logResp, logBody := post("/v1/logs", logPayload)
	if logResp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("logs saturated status = %d; want 429 (body=%v)", logResp.StatusCode, logBody)
	}
	if logResp.Header.Get("Retry-After") == "" {
		t.Fatal("logs 429 missing Retry-After header")
	}
	if logBody["accepted"] != float64(0) || logBody["dropped"] != float64(2) {
		t.Fatalf("logs 429 counts = %v; want accepted=0 dropped=2", logBody)
	}

	traceResp, traceBody := post("/v1/traces", `{"resourceSpans":[{"scopeSpans":[]},{"scopeSpans":[]}]}`)
	if traceResp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("traces saturated status = %d; want 429 (body=%v)", traceResp.StatusCode, traceBody)
	}
	if traceResp.Header.Get("Retry-After") == "" {
		t.Fatal("traces 429 missing Retry-After header")
	}
	if traceBody["accepted"] != float64(0) || traceBody["dropped"] != float64(2) {
		t.Fatalf("traces 429 counts = %v; want accepted=0 dropped=2", traceBody)
	}
}

func TestGatewayShutdownReturns503WithCounts(t *testing.T) {
	t.Parallel()
	gw, err := New(Config{
		Client: http.DefaultClient,
		Auth:   AuthConfig{BearerTokens: []string{"tok"}},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := gw.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	srv := httptest.NewServer(gw.Handler())
	defer srv.Close()

	cases := []struct {
		path    string
		body    string
		dropped float64
	}{
		{"/v1/events", `{"events":[{"service":"spoor","environment":"production","event":"a"},{"service":"spoor","environment":"production","event":"b"}]}`, 2},
		{"/v1/logs", `{"resourceLogs":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"spoor"}}]},"scopeLogs":[{"logRecords":[{"severityNumber":9,"body":{"stringValue":"hi"}}]}]}]}`, 1},
		{"/v1/traces", `{"resourceSpans":[{"scopeSpans":[]}]}`, 1},
	}
	for _, tc := range cases {
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, srv.URL+tc.path, strings.NewReader(tc.body))
		req.Header.Set("Authorization", "Bearer tok")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("POST %s: %v", tc.path, err)
		}
		raw, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("POST %s after shutdown status = %d; want 503", tc.path, resp.StatusCode)
		}
		var decoded map[string]any
		if err := json.Unmarshal(raw, &decoded); err != nil {
			t.Fatalf("decode %s: %v", tc.path, err)
		}
		if decoded["accepted"] != float64(0) || decoded["dropped"] != tc.dropped {
			t.Fatalf("POST %s shutdown body = %v; want accepted=0 dropped=%v", tc.path, decoded, tc.dropped)
		}
	}
}

func TestSpilloverDrainerReplaysAndExposesCorruptMetrics(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	validLine, _ := json.Marshal(sampleEventWorkItem("replayed_event"))
	seed := "{corrupt-json\n" + string(validLine) + "\n"
	if err := os.WriteFile(filepath.Join(dir, formatSegmentName(1)), []byte(seed), 0o600); err != nil {
		t.Fatalf("seed segment: %v", err)
	}

	var received atomic.Int64
	phSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		received.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer phSrv.Close()

	gw, err := New(Config{
		Client:            http.DefaultClient,
		Auth:              AuthConfig{BearerTokens: []string{"tok"}},
		PostHog:           PostHogConfig{ProdAPIKey: "ph-prod", Host: phSrv.URL},
		Workers:           2,
		QueueSize:         16,
		SpilloverDir:      dir,
		SpilloverMaxBytes: 1 << 20,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := gw.Shutdown(shutCtx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	if received.Load() != 1 {
		t.Fatalf("replayed events received = %d; want 1", received.Load())
	}
	snap := gw.Metrics().Snapshot(0)
	if snap.SpilloverCorruptTotal != 1 {
		t.Fatalf("SpilloverCorruptTotal = %d; want 1", snap.SpilloverCorruptTotal)
	}
	if snap.SpilloverBytes != 0 {
		t.Fatalf("SpilloverBytes = %d; want 0", snap.SpilloverBytes)
	}
	var prom strings.Builder
	gw.Metrics().WritePrometheus(&prom, 0)
	if !strings.Contains(prom.String(), "otlp_gateway_spillover_corrupt_total 1") {
		t.Fatalf("prometheus output missing corrupt counter:\n%s", prom.String())
	}
}
