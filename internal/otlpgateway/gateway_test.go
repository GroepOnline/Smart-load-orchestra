package otlpgateway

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

func TestConfigValidationAndEUDefaults(t *testing.T) {
	cfg := Config{Client: http.DefaultClient}
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected error when no auth credentials are configured")
	}

	usCfg := Config{
		Client:  http.DefaultClient,
		Auth:    AuthConfig{BearerTokens: []string{"tok-1"}},
		Datadog: DatadogConfig{Site: "datadoghq.com"},
	}
	if err := usCfg.Validate(); err == nil {
		t.Fatal("expected error when US datadoghq.com site is configured")
	}

	validCfg := Config{
		Client: http.DefaultClient,
		Auth:   AuthConfig{BearerTokens: []string{"tok-1"}},
	}
	if err := validCfg.Validate(); err != nil {
		t.Fatalf("unexpected validation error: %v", err)
	}
	if validCfg.Datadog.Site != "datadoghq.eu" {
		t.Fatalf("default Datadog site = %q; want datadoghq.eu", validCfg.Datadog.Site)
	}
	if validCfg.PostHog.Host != "https://eu.i.posthog.com" {
		t.Fatalf("default PostHog host = %q; want https://eu.i.posthog.com", validCfg.PostHog.Host)
	}

	t.Setenv("CHEF_OTLP_GATEWAY_EXPORT_TIMEOUT_MS", "9223372036854775")
	if _, err := parseOptionalMillis("CHEF_OTLP_GATEWAY_EXPORT_TIMEOUT_MS"); err == nil {
		t.Fatal("expected overflow error for excessive CHEF_OTLP_GATEWAY_EXPORT_TIMEOUT_MS")
	}
}

type fanOutCapture struct {
	mu           sync.Mutex
	ddPayloads   []string
	ddKeys       []string
	phPayloads   []map[string]any
	otlpPaths    []string
	otlpAuths    []string
	sentryPaths  []string
	sentryBodies []string
	ddURL        string
	phURL        string
	otlpURL      string
	sentryURL    string
}

func startFanOutBackends(t *testing.T) *fanOutCapture {
	t.Helper()
	capture := &fanOutCapture{}
	ddSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		capture.mu.Lock()
		capture.ddKeys = append(capture.ddKeys, r.Header.Get("DD-API-KEY"))
		capture.ddPayloads = append(capture.ddPayloads, string(body))
		capture.mu.Unlock()
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(ddSrv.Close)

	phSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var decoded map[string]any
		_ = json.Unmarshal(body, &decoded)
		capture.mu.Lock()
		capture.phPayloads = append(capture.phPayloads, decoded)
		capture.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(phSrv.Close)

	otlpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		capture.mu.Lock()
		capture.otlpPaths = append(capture.otlpPaths, r.URL.Path)
		capture.otlpAuths = append(capture.otlpAuths, r.Header.Get("Authorization"))
		capture.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(otlpSrv.Close)

	sentrySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		capture.mu.Lock()
		capture.sentryPaths = append(capture.sentryPaths, r.URL.Path)
		capture.sentryBodies = append(capture.sentryBodies, string(body))
		capture.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(sentrySrv.Close)

	capture.ddURL = ddSrv.URL
	capture.phURL = phSrv.URL
	capture.otlpURL = otlpSrv.URL
	capture.sentryURL = sentrySrv.URL
	return capture
}

func assertFanOutDelivery(t *testing.T, capture *fanOutCapture) {
	t.Helper()
	capture.mu.Lock()
	defer capture.mu.Unlock()
	if len(capture.ddPayloads) != 5 {
		t.Fatalf("Datadog payloads = %d; want 5", len(capture.ddPayloads))
	}
	for _, body := range capture.ddPayloads {
		if strings.Contains(body, "aa:bb:cc:dd:ee:ff") || strings.Contains(body, "192.168.1.42") || strings.Contains(body, "alice@example.com") || strings.Contains(body, "secret-host.lan") {
			t.Fatalf("Datadog payload leaked PII: %s", body)
		}
	}
	if len(capture.sentryPaths) != 5 {
		t.Fatalf("Sentry envelopes = %d; want 5 (%v)", len(capture.sentryPaths), capture.sentryPaths)
	}
	var sawProdKey, sawDevKey bool
	for _, p := range capture.phPayloads {
		props, _ := p["properties"].(map[string]any)
		if props["$process_person_profile"] != false {
			t.Fatalf("PostHog missing $process_person_profile=false: %+v", p)
		}
		if p["api_key"] == "ph-prod-key" {
			sawProdKey = true
		}
		if p["api_key"] == "ph-dev-key" {
			sawDevKey = true
		}
	}
	if !sawProdKey || !sawDevKey {
		t.Fatalf("expected isolated prod and dev PostHog keys; sawProd=%v sawDev=%v", sawProdKey, sawDevKey)
	}
	if len(capture.otlpPaths) < 2 || capture.otlpAuths[0] != "Bearer downstream-tok" {
		t.Fatalf("unexpected downstream OTLP forward: paths=%v auths=%v", capture.otlpPaths, capture.otlpAuths)
	}
}

func TestGatewayAuthAndFanOutEndToEnd(t *testing.T) {
	capture := startFanOutBackends(t)
	sentryHost := strings.TrimPrefix(capture.sentryURL, "http://")
	gw, err := New(Config{
		Client: http.DefaultClient,
		Auth: AuthConfig{
			BearerTokens:         []string{"gw-bearer-secret"},
			CFAccessClientID:     "cf-id-123",
			CFAccessClientSecret: "cf-secret-456",
		},
		Datadog: DatadogConfig{
			APIKey:    "dd-eu-key-123456",
			IntakeURL: capture.ddURL,
		},
		PostHog: PostHogConfig{
			ProdAPIKey: "ph-prod-key",
			DevAPIKey:  "ph-dev-key",
			Host:       capture.phURL,
		},
		OTLPForward: OTLPForwardConfig{
			Endpoint:   capture.otlpURL,
			RawHeaders: "Authorization=Bearer%20downstream-tok",
		},
		Sentry: SentryConfig{
			ProjectDSNs: map[string]string{
				"cg-status":    "http://k1@" + sentryHost + "/101",
				"cg-orchestra": "http://k2@" + sentryHost + "/102",
				"cg-spoor":     "http://k3@" + sentryHost + "/103",
				"cg-chef-hub":  "http://k4@" + sentryHost + "/104",
				"cg-api-auth":  "http://k5@" + sentryHost + "/105",
			},
		},
		ExportTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatalf("New gateway: %v", err)
	}

	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	// 1. Unauthenticated request must be rejected with 401.
	res, err := http.Post(gwSrv.URL+"/v1/logs", "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatalf("post unauthed: %v", err)
	}
	_ = res.Body.Close()
	if res.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthenticated status = %d; want 401", res.StatusCode)
	}

	// 2. Send error logs with PII from all 5 core services using Bearer and CF Access auth.
	services := []struct {
		name      string
		env       string
		useCFAuth bool
	}{
		{"chefgroep-status", "production", false},
		{"chef-server", "production", false},
		{"spoor", "production", false},
		{"chef-hub", "production", true},
		{"chefgroep-auth", "development", true},
	}

	for _, tc := range services {
		logBody := map[string]any{
			"resourceLogs": []map[string]any{{
				"resource": map[string]any{
					"attributes": []map[string]any{
						{"key": "service.name", "value": map[string]any{"stringValue": tc.name}},
						{"key": "deployment.environment.name", "value": map[string]any{"stringValue": tc.env}},
					},
				},
				"scopeLogs": []map[string]any{{
					"logRecords": []map[string]any{{
						"timeUnixNano":   "1735680000000000000",
						"severityNumber": 17,
						"severityText":   "ERROR",
						"traceId":        "0123456789abcdef0123456789abcdef",
						"spanId":         "0123456789abcdef",
						"body":           map[string]any{"stringValue": "failure for aa:bb:cc:dd:ee:ff at 192.168.1.42 alice@example.com"},
						"attributes": []map[string]any{
							{"key": "event.name", "value": map[string]any{"stringValue": "service_error"}},
							{"key": "mac", "value": map[string]any{"stringValue": "aa:bb:cc:dd:ee:ff"}},
							{"key": "hostname", "value": map[string]any{"stringValue": "secret-host.lan"}},
						},
					}},
				}},
			}},
		}
		raw, _ := json.Marshal(logBody)
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, gwSrv.URL+"/v1/logs", bytes.NewReader(raw))
		req.Header.Set("Content-Type", "application/json")
		if tc.useCFAuth {
			req.Header.Set("CF-Access-Client-Id", "cf-id-123")
			req.Header.Set("CF-Access-Client-Secret", "cf-secret-456")
		} else {
			req.Header.Set("Authorization", "Bearer gw-bearer-secret")
		}
		start := time.Now()
		resp, err := http.DefaultClient.Do(req)
		elapsed := time.Since(start)
		if err != nil {
			t.Fatalf("post logs for %s: %v", tc.name, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusAccepted {
			t.Fatalf("logs status for %s = %d; want 202", tc.name, resp.StatusCode)
		}
		if elapsed > 50*time.Millisecond {
			t.Errorf("ingest ack for %s took %v; want < 50ms", tc.name, elapsed)
		}
	}

	// 3. Send a trace payload.
	traceReq, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, gwSrv.URL+"/v1/traces", strings.NewReader(`{"resourceSpans":[{"scopeSpans":[]}]}`))
	traceReq.Header.Set("Authorization", "Bearer gw-bearer-secret")
	traceResp, err := http.DefaultClient.Do(traceReq)
	if err != nil {
		t.Fatalf("post traces: %v", err)
	}
	_ = traceResp.Body.Close()
	if traceResp.StatusCode != http.StatusAccepted {
		t.Fatalf("traces status = %d; want 202", traceResp.StatusCode)
	}

	// 4. Send a synthetic 1GR-2931 probe to /v1/events (should NOT count toward parity if parity were empty).
	evReq, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, gwSrv.URL+"/v1/events", strings.NewReader(`{"service":"spoor","environment":"production","event":"probe_1GR-2931"}`))
	evReq.Header.Set("Authorization", "Bearer gw-bearer-secret")
	evResp, err := http.DefaultClient.Do(evReq)
	if err != nil {
		t.Fatalf("post synthetic event: %v", err)
	}
	_ = evResp.Body.Close()
	if evResp.StatusCode != http.StatusAccepted {
		t.Fatalf("events status = %d; want 202", evResp.StatusCode)
	}

	// Drain all workers.
	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := gw.Shutdown(shutCtx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	// Verify 15/15 live parity achieved.
	snap := gw.Metrics().Snapshot(0)
	if snap.ActivePairs != 15 || snap.TotalPairs != 15 {
		t.Fatalf("parity = %d/%d; want 15/15 (pairs=%+v)", snap.ActivePairs, snap.TotalPairs, snap.Pairs)
	}
	assertFanOutDelivery(t, capture)
}

func TestSynthetic1GR2931ExcludedFromParity(t *testing.T) {
	phSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer phSrv.Close()

	gw, err := New(Config{
		Client:  http.DefaultClient,
		Auth:    AuthConfig{BearerTokens: []string{"tok"}},
		PostHog: PostHogConfig{ProdAPIKey: "ph-prod", Host: phSrv.URL},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	srv := httptest.NewServer(gw.Handler())
	defer srv.Close()

	req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, srv.URL+"/v1/events", strings.NewReader(`{"service":"chefgroep-status","environment":"production","event":"synthetic_1GR-2931_probe"}`))
	req.Header.Set("Authorization", "Bearer tok")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	_ = resp.Body.Close()

	shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = gw.Shutdown(shutCtx)

	snap := gw.Metrics().Snapshot(0)
	if snap.ActivePairs != 0 {
		t.Fatalf("synthetic 1GR-2931 probe should not increment active pairs, got %d", snap.ActivePairs)
	}
}

func TestSpilloverBufferPersistsAndDrains(t *testing.T) {
	dir := t.TempDir()
	buf, err := newSegmentedSpilloverBuffer(dir, 64*1024, defaultSpilloverSegmentBytes, nil)
	if err != nil {
		t.Fatalf("newSegmentedSpilloverBuffer: %v", err)
	}
	for i := range 3 {
		ok := buf.Append(workItem{
			Kind:    workKindEvent,
			Service: "spoor",
			Event:   &normalizedEvent{Service: "spoor", Environment: "production", Event: "pod_connection_confirmed", Timestamp: time.Now().UTC()},
		})
		if !ok {
			t.Fatalf("Append %d failed", i)
		}
	}
	if buf.Bytes() == 0 {
		t.Fatal("expected non-zero spillover bytes")
	}
	first := buf.Drain(2)
	if len(first) != 2 {
		t.Fatalf("first drain = %d; want 2", len(first))
	}
	second := buf.Drain(10)
	if len(second) != 1 {
		t.Fatalf("second drain = %d; want 1", len(second))
	}
	if buf.Bytes() != 0 {
		t.Fatalf("expected 0 spillover bytes after full drain, got %d", buf.Bytes())
	}
}

func TestGatewayEndpointsAndErrorHandling(t *testing.T) {
	t.Setenv("CHEF_OTLP_GATEWAY_BEARER_TOKEN", "env-tok-1, env-tok-2")
	t.Setenv("CHEF_OTLP_GATEWAY_CF_ACCESS_CLIENT_ID", "cf-id")
	t.Setenv("CHEF_OTLP_GATEWAY_CF_ACCESS_CLIENT_SECRET", "cf-sec")
	t.Setenv("DD_API_KEY", "dd-env-key")
	t.Setenv("DD_SITE", "datadoghq.eu")
	t.Setenv("POSTHOG_PROD_API_KEY", "ph-prod")
	t.Setenv("POSTHOG_DEV_API_KEY", "ph-dev")
	t.Setenv("POSTHOG_HOST", "https://eu.i.posthog.com")
	t.Setenv("DOWNSTREAM_OTLP_ENDPOINT", "https://otlp.example.test")
	t.Setenv("DOWNSTREAM_OTLP_HEADERS", "Authorization=Bearer%20tok")
	t.Setenv("CHEF_OTLP_GATEWAY_QUEUE_SIZE", "64")
	t.Setenv("CHEF_OTLP_GATEWAY_EXPORT_TIMEOUT_MS", "1500")
	t.Setenv("CHEF_OTLP_GATEWAY_SPILLOVER_DIR", t.TempDir())
	t.Setenv("CHEF_OTLP_GATEWAY_SPILLOVER_MAX_BYTES", "16384")

	cfg, err := ConfigFromEnv(http.DefaultClient)
	if err != nil {
		t.Fatalf("ConfigFromEnv: %v", err)
	}
	cfg.MaxBodyBytes = 128
	gw, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() { _ = gw.Shutdown(context.Background()) }()

	srv := httptest.NewServer(gw.Handler())
	defer srv.Close()

	// Health, readiness, metrics, and parity endpoints.
	for _, path := range []string{"/healthz", "/readyz", "/metrics"} {
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s status = %d; want 200", path, resp.StatusCode)
		}
		if path == "/metrics" && !strings.Contains(string(body), "otlp_gateway_live_parity_pair") {
			t.Fatalf("metrics missing parity gauge: %s", string(body))
		}
	}

	parityReq, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL+"/v1/parity", nil)
	parityReq.Header.Set("Authorization", "Bearer env-tok-2")
	parityResp, err := http.DefaultClient.Do(parityReq)
	if err != nil {
		t.Fatalf("GET /v1/parity: %v", err)
	}
	_ = parityResp.Body.Close()
	if parityResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/parity status = %d; want 200", parityResp.StatusCode)
	}

	// Invalid payloads return 400; oversized payloads return 413.
	for _, path := range []string{"/v1/logs", "/v1/traces", "/v1/events"} {
		badReq, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, srv.URL+path, strings.NewReader(`{}`))
		badReq.Header.Set("Authorization", "Bearer env-tok-1")
		badResp, err := http.DefaultClient.Do(badReq)
		if err != nil {
			t.Fatalf("POST invalid %s: %v", path, err)
		}
		_ = badResp.Body.Close()
		if badResp.StatusCode != http.StatusBadRequest {
			t.Fatalf("POST invalid %s status = %d; want 400", path, badResp.StatusCode)
		}

		bigReq, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, srv.URL+path, strings.NewReader(strings.Repeat("x", 256)))
		bigReq.Header.Set("Authorization", "Bearer env-tok-1")
		bigResp, err := http.DefaultClient.Do(bigReq)
		if err != nil {
			t.Fatalf("POST oversized %s: %v", path, err)
		}
		_ = bigResp.Body.Close()
		if bigResp.StatusCode != http.StatusRequestEntityTooLarge {
			t.Fatalf("POST oversized %s status = %d; want 413", path, bigResp.StatusCode)
		}
	}
}
