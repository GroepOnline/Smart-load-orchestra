package observability

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestNewRuntimeFromEnvWiresDatadogOTLPLogsAndPostHogWithGracefulDrain(t *testing.T) {
	var mu sync.Mutex
	var ddBodies []string
	var ddKey string
	var otlpBodies []string
	var otlpAuth string
	var posthogBodies []string

	ddServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		ddKey = r.Header.Get("DD-API-KEY")
		ddBodies = append(ddBodies, string(body))
		mu.Unlock()
		w.WriteHeader(http.StatusAccepted)
	}))
	defer ddServer.Close()

	otlpServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		otlpAuth = r.Header.Get("Authorization")
		otlpBodies = append(otlpBodies, string(body))
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer otlpServer.Close()

	phServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		posthogBodies = append(posthogBodies, string(body))
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer phServer.Close()

	ddFixture := strings.Repeat("x", 20)
	posthogFixture := strings.Repeat("y", 23)

	t.Setenv("DD_API_KEY", ddFixture)
	t.Setenv("DD_SITE", "")
	t.Setenv("DD_LOGS_INTAKE_URL", ddServer.URL)
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT", otlpServer.URL+"/v1/logs")
	t.Setenv("OTEL_EXPORTER_OTLP_HEADERS", "Authorization=Bearer%20tok-123")
	t.Setenv("CHEF_OTLP_EXPORT_TIMEOUT_MS", "2000")
	t.Setenv("POSTHOG_API_KEY", posthogFixture)
	t.Setenv("POSTHOG_HOST", phServer.URL)
	t.Setenv("SENTRY_DSN", "")

	var logBuf bytes.Buffer
	cfg, err := RuntimeConfigFromEnv("server", "1.4.0", "info", &logBuf)
	if err != nil {
		t.Fatalf("RuntimeConfigFromEnv: %v", err)
	}
	if cfg.Datadog.Site != "datadoghq.eu" {
		t.Fatalf("default DD_SITE = %q; want datadoghq.eu", cfg.Datadog.Site)
	}

	rt, err := NewRuntime(cfg)
	if err != nil {
		t.Fatalf("NewRuntime: %v", err)
	}
	if rt.DatadogLogs == nil || rt.OTLPLogs == nil || rt.PostHog == nil {
		t.Fatalf("expected all sinks initialized: dd=%v otlp=%v ph=%v", rt.DatadogLogs != nil, rt.OTLPLogs != nil, rt.PostHog != nil)
	}

	rt.Logger.Info("server booted", "token", "secret-val", "plane", "control")
	rt.PostHog.Capture(EventOrchestraStarted, map[string]any{
		"planes": "control,node,telemetry",
		"email":  "should-be-scrubbed@example.com",
	})

	shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := rt.Shutdown(shutCtx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if ddKey != ddFixture || len(ddBodies) == 0 {
		t.Fatalf("Datadog logs not delivered: key=%q bodies=%d", ddKey, len(ddBodies))
	}
	if strings.Contains(ddBodies[0], "secret-val") {
		t.Fatalf("Datadog log leaked secret value: %s", ddBodies[0])
	}
	if otlpAuth != "Bearer tok-123" || len(otlpBodies) == 0 {
		t.Fatalf("OTLP logs not delivered: auth=%q bodies=%d", otlpAuth, len(otlpBodies))
	}
	if len(posthogBodies) == 0 {
		t.Fatal("PostHog event not delivered on graceful drain")
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(posthogBodies[0]), &payload); err != nil {
		t.Fatalf("decode PostHog payload: %v", err)
	}
	if payload["event"] != EventOrchestraStarted {
		t.Fatalf("PostHog event = %v; want %s", payload["event"], EventOrchestraStarted)
	}
	props, _ := payload["properties"].(map[string]any)
	if props["$process_person_profile"] != false {
		t.Fatalf("expected $process_person_profile=false, got %v", props["$process_person_profile"])
	}
	if props["email"] != redactedValue || strings.Contains(posthogBodies[0], "should-be-scrubbed@example.com") {
		t.Fatalf("PostHog payload leaked PII email value: %v", props)
	}
}

func TestRuntimeConfigFromEnvRejectsInvalidOTLPLogHeaders(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT", "https://collector.example.com/v1/logs")
	t.Setenv("OTEL_EXPORTER_OTLP_HEADERS", "bad-header-without-equals")
	t.Setenv("DD_API_KEY", "")
	t.Setenv("POSTHOG_API_KEY", "")
	t.Setenv("SENTRY_DSN", "")

	cfg, err := RuntimeConfigFromEnv("server", "1.0.0", "info", &bytes.Buffer{})
	if err != nil {
		t.Fatalf("RuntimeConfigFromEnv: %v", err)
	}
	if _, err := NewRuntime(cfg); err == nil {
		t.Fatal("expected error for malformed OTEL_EXPORTER_OTLP_HEADERS")
	}
}

func TestRuntimeConfigFromEnvWiresOTLPGatewayEndpoint(t *testing.T) {
	var mu sync.Mutex
	paths := map[string]int{}
	var authHeader string
	gwSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		mu.Lock()
		paths[r.URL.Path]++
		authHeader = r.Header.Get("Authorization")
		mu.Unlock()
		w.WriteHeader(http.StatusAccepted)
	}))
	defer gwSrv.Close()

	t.Setenv("CHEF_OTLP_GATEWAY_ENDPOINT", gwSrv.URL)
	t.Setenv("CHEF_OTLP_GATEWAY_HEADERS", "Authorization=Bearer%20gw-tok")
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_HEADERS", "")
	t.Setenv("DD_API_KEY", "")
	t.Setenv("POSTHOG_API_KEY", "")
	t.Setenv("SENTRY_DSN", "")

	cfg, err := RuntimeConfigFromEnv("server", "1.5.0", "info", &bytes.Buffer{})
	if err != nil {
		t.Fatalf("RuntimeConfigFromEnv: %v", err)
	}
	rt, err := NewRuntime(cfg)
	if err != nil {
		t.Fatalf("NewRuntime: %v", err)
	}
	if rt.Exporter == nil || rt.OTLPLogs == nil {
		t.Fatalf("expected both trace exporter and OTLP logs wired from gateway endpoint: trace=%v logs=%v", rt.Exporter != nil, rt.OTLPLogs != nil)
	}
	rt.Logger.Info("gateway log test")
	_, finish := rt.StartSpan(context.Background(), "gateway.span")
	finish(http.StatusOK)

	shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := rt.Shutdown(shutCtx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if paths["/v1/logs"] == 0 || paths["/v1/traces"] == 0 {
		t.Fatalf("expected both /v1/logs and /v1/traces delivered, got %v", paths)
	}
	if authHeader != "Bearer gw-tok" {
		t.Fatalf("Authorization header = %q; want Bearer gw-tok", authHeader)
	}
}
