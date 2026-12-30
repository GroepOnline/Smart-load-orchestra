package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/bootstrap"
	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
)

func setServingEnv(t *testing.T) {
	t.Helper()
	t.Setenv("CHEF_BOOTSTRAP_CONFIG_DIR", filepath.Join("..", "..", "configs", "bootstrap"))
	t.Setenv("CHEF_REDIS_ADDR", "127.0.0.1:1")
	t.Setenv("CHEF_CONTROL_CONFIG", filepath.Join("..", "..", "configs", "control-plane.json"))
	t.Setenv("CHEF_SCHEMA_DIR", filepath.Join("..", "..", "schemas"))
	t.Setenv("CHEF_BOOTSTRAP_OIDC_ISSUER", "https://issuer.example.test")
	t.Setenv("CHEF_BOOTSTRAP_OIDC_JWKS_URL", "https://issuer.example.test/jwks.json")
}

func validTestContract() offlineContract {
	return offlineContract{
		HeartbeatIntervalMS: 5000,
		AcceptTTLMS:         20000,
		RunningLeaseTTLMS:   45000,
		ReaperIntervalMS:    5000,
		FailoverBudgetMS:    15000,
		SelfFenceMarginMS:   5000,
		NodeJWTMaxTTLSec:    600,
	}
}

func TestMainAcceptsConfiguredPlanes(t *testing.T) {
	args := os.Args
	t.Cleanup(func() { os.Args = args })
	os.Args = []string{"chef-server", "--planes=node,telemetry"}
	main()
}

func TestRun(t *testing.T) {
	for _, tt := range []struct {
		args      []string
		wantError bool
	}{
		{nil, false},
		{[]string{"--planes=node"}, false},
		{[]string{"--planes=node,node"}, true},
		{[]string{"--planes="}, true},
		{[]string{"--planes=unknown"}, true},
		{[]string{"--unknown"}, true},
		{[]string{"node"}, true},
	} {
		if err := run(context.Background(), tt.args); (err != nil) != tt.wantError {
			t.Errorf("run(%v) = %v; want error %v", tt.args, err, tt.wantError)
		}
	}
}

func freePort(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	return addr
}

func waitForHTTP(t *testing.T, url string) *http.Response {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		res, err := http.Get(url)
		if err == nil {
			return res
		}
		if time.Now().After(deadline) {
			t.Fatalf("server never came up at %s: %v", url, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestRunKeepsObservabilityUpWhileLegacyConcurrencyMigrationPending(t *testing.T) {
	addr := freePort(t)
	setServingEnv(t)
	t.Setenv("CHEF_REDIS_TLS_ENABLED", "false")
	t.Setenv("CHEF_REDIS_ACL_USER", "")
	t.Setenv("CHEF_REDIS_ACL_PASSWORD", "")
	t.Setenv("CHEF_LOG_LEVEL", "error")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- run(ctx, []string{"--planes=control,node,telemetry", "--listen", addr}) }()
	res := waitForHTTP(t, "http://"+addr+"/healthz")
	_ = res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("healthz status=%d, want 200", res.StatusCode)
	}

	res, err := http.Get("http://" + addr + "/v1/control/pools")
	if err != nil {
		t.Fatal(err)
	}
	body, readErr := io.ReadAll(res.Body)
	_ = res.Body.Close()
	if readErr != nil {
		t.Fatal(readErr)
	}
	if res.StatusCode != http.StatusServiceUnavailable || !strings.Contains(string(body), "workflow_concurrency_migration_incomplete") {
		t.Fatalf("control gate status=%d body=%s, want 503 migration incomplete", res.StatusCode, body)
	}
	res, err = http.Get("http://" + addr + "/readyz")
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	if res.StatusCode == http.StatusOK {
		t.Fatal("readyz is ready while legacy workflow concurrency migration is incomplete")
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("run returned %v; want nil", err)
	}
}

func TestRunGatesNodeOnlyPlaneUntilLegacyConcurrencyMigrationCompletes(t *testing.T) {
	addr := freePort(t)
	setServingEnv(t)
	t.Setenv("CHEF_REDIS_TLS_ENABLED", "false")
	t.Setenv("CHEF_REDIS_ACL_USER", "")
	t.Setenv("CHEF_REDIS_ACL_PASSWORD", "")
	t.Setenv("CHEF_LOG_LEVEL", "error")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- run(ctx, []string{"--planes=node", "--listen", addr}) }()
	res := waitForHTTP(t, "http://"+addr+"/healthz")
	_ = res.Body.Close()
	res, err := http.Get("http://" + addr + "/v1/node/systems")
	if err != nil {
		t.Fatal(err)
	}
	body, readErr := io.ReadAll(res.Body)
	_ = res.Body.Close()
	if readErr != nil {
		t.Fatal(readErr)
	}
	if res.StatusCode != http.StatusServiceUnavailable || !strings.Contains(string(body), "workflow_concurrency_migration_incomplete") {
		t.Fatalf("node-only gate status=%d body=%s, want 503 migration incomplete", res.StatusCode, body)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("run returned %v; want nil", err)
	}
}

func TestServeLifecycle(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	metricsLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = ln.Close()
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		done <- serve(ctx, ln, serverConfig{
			planes:    []string{"control", "node", "telemetry"},
			level:     slog.LevelInfo,
			contract:  validTestContract(),
			metricsLn: metricsLn,
		})
	}()

	base := "http://" + ln.Addr().String()
	metricsBase := "http://" + metricsLn.Addr().String()

	res := waitForHTTP(t, base+"/healthz")
	body := decodeBody(t, res)
	if body["status"] != "ok" {
		t.Errorf("healthz body = %v", body)
	}
	planes, ok := body["planes"].([]any)
	if !ok || len(planes) != 3 {
		t.Errorf("healthz planes = %v; want 3", body["planes"])
	}
	if tp := res.Header.Get("traceparent"); tp == "" {
		t.Error("healthz response missing traceparent header")
	} else {
		parts := strings.Split(tp, "-")
		if len(parts) != 4 || parts[0] != "00" {
			t.Errorf("traceparent %q malformed", tp)
		}
	}
	_ = res.Body.Close()

	res = waitForHTTP(t, base+"/readyz")
	body = decodeBody(t, res)
	if res.StatusCode != http.StatusOK || body["status"] != "ok" {
		t.Errorf("readyz = %d %v; want 200 ok", res.StatusCode, body)
	}
	checks, ok := body["checks"].(map[string]any)
	if !ok || checks["planes"] != "ok" {
		t.Errorf("readyz checks = %v", body["checks"])
	}
	_ = res.Body.Close()

	// The public API listener must never expose /metrics.
	res, err = http.Get(base + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	if res.StatusCode != http.StatusNotFound {
		t.Errorf("public /metrics = %d; want 404", res.StatusCode)
	}

	res = waitForHTTP(t, metricsBase+"/metrics")
	data, err := io.ReadAll(res.Body)
	_ = res.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		`chef_orchestrator_build_info{version="dev"} 1`,
		`chef_orchestrator_plane_active{plane="control"} 1`,
		`chef_orchestrator_readiness{check="planes"} 1`,
		`chef_orchestrator_http_requests_total{code="200",method="GET",path="/healthz"}`,
		`chef_orchestrator_http_request_duration_seconds_count`,
	} {
		if !strings.Contains(string(data), want) {
			t.Errorf("metrics missing %q", want)
		}
	}

	// Unknown paths still get traced and counted under the bounded _unmatched label.
	res, err = http.Get(base + "/nope")
	if err != nil {
		t.Fatal(err)
	}
	if res.StatusCode != http.StatusNotFound {
		t.Errorf("unknown path = %d; want 404", res.StatusCode)
	}
	_ = res.Body.Close()

	res = waitForHTTP(t, metricsBase+"/metrics")
	data, err = io.ReadAll(res.Body)
	_ = res.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), `path="/nope"`) {
		t.Errorf("unmatched path leaked into /metrics:\n%s", string(data))
	}
	if !strings.Contains(string(data), `chef_orchestrator_http_requests_total{code="404",method="GET",path="_unmatched"} 2`) {
		t.Errorf("expected _unmatched counter in /metrics:\n%s", string(data))
	}

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("serve returned %v; want nil", err)
	}
	// Both ports must be released after graceful shutdown.
	for _, addr := range []string{ln.Addr().String(), metricsLn.Addr().String()} {
		probe, err := net.Listen("tcp", addr)
		if err != nil {
			t.Fatalf("port %s still bound after shutdown: %v", addr, err)
		}
		_ = probe.Close()
	}
}

func decodeBody(t *testing.T, res *http.Response) map[string]any {
	t.Helper()
	var body map[string]any
	if err := json.NewDecoder(res.Body).Decode(&body); err != nil {
		t.Fatalf("invalid JSON body: %v", err)
	}
	return body
}

func TestRunListenEnv(t *testing.T) {
	addr := freePort(t)
	setServingEnv(t)
	t.Setenv("CHEF_LISTEN_ADDR", addr)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- run(ctx, nil) }()
	res := waitForHTTP(t, "http://"+addr+"/healthz")
	_ = res.Body.Close()
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("run returned %v; want nil", err)
	}
}

func TestRunListenFlagBeatsEnv(t *testing.T) {
	addr := freePort(t)
	setServingEnv(t)
	t.Setenv("CHEF_LISTEN_ADDR", "127.0.0.1:1")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- run(ctx, []string{"--listen=" + addr}) }()
	res := waitForHTTP(t, "http://"+addr+"/healthz")
	_ = res.Body.Close()
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("run returned %v; want nil", err)
	}
}

func TestRunBadListenAddr(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	if err := run(context.Background(), []string{"--listen=" + ln.Addr().String()}); err == nil {
		t.Error("run on occupied port = nil; want error")
	}
}

func TestRunInvalidEnvSingle(t *testing.T) {
	overflowMillis := strconv.FormatInt(math.MaxInt64/int64(time.Millisecond)+1, 10)
	for _, tc := range []struct{ name, value string }{
		{"CHEF_LOG_LEVEL", "bogus"},
		{"CHEF_METRICS_DURATION_BUCKETS", "abc"},
		{"CHEF_METRICS_DURATION_BUCKETS", "NaN"},
		{"CHEF_METRICS_DURATION_BUCKETS", "+Inf"},
		{"CHEF_METRICS_DURATION_BUCKETS", "-Inf"},
		{"CHEF_METRICS_DURATION_BUCKETS", "0.1,NaN"},
		{"CHEF_HTTP_IDLE_TIMEOUT_MS", "-1"},
		{"CHEF_HTTP_IDLE_TIMEOUT_MS", overflowMillis},
		{"CHEF_HTTP_READ_TIMEOUT_MS", "x"},
		{"CHEF_HTTP_SHUTDOWN_TIMEOUT_MS", "nope"},
		{"CHEF_OTLP_EXPORT_TIMEOUT_MS", "-5"},
		{"CHEF_OTLP_EXPORT_TIMEOUT_MS", overflowMillis},
		{"OTEL_EXPORTER_OTLP_ENDPOINT", "notaurl"},
	} {
		t.Run(tc.name+"="+tc.value, func(t *testing.T) {
			setServingEnv(t)
			t.Setenv("CHEF_LISTEN_ADDR", freePort(t))
			if tc.name == "OTEL_EXPORTER_OTLP_ENDPOINT" {
				t.Setenv("CHEF_OTLP_EXPORT_TIMEOUT_MS", "2000")
			}
			t.Setenv(tc.name, tc.value)
			if err := run(context.Background(), nil); err == nil {
				t.Errorf("run with %s=%q = nil; want error", tc.name, tc.value)
			}
		})
	}
}

func TestServingDependenciesUsesValkeyboot(t *testing.T) {
	setServingEnv(t)
	t.Setenv("CHEF_REDIS_ADDR", "")
	t.Setenv("CHEF_REDIS_CLUSTER_ADDRS", "127.0.0.1:7000")
	t.Setenv("CHEF_REDIS_TLS_ENABLED", "true")
	t.Setenv("CHEF_REDIS_CLUSTER_ADDR_MAP", "bad-entry")
	if _, _, _, err := servingDependencies(""); err == nil {
		t.Fatal("expected malformed CHEF_REDIS_CLUSTER_ADDR_MAP error from servingDependencies")
	}
	t.Setenv("CHEF_REDIS_CLUSTER_ADDR_MAP", "node1.internal:6379=127.0.0.1:7000")
	t.Setenv("CHEF_REDIS_READINESS_TIMEOUT_MS", " 250 ")
	_, check, conn, err := servingDependencies("")
	if err != nil {
		t.Fatalf("servingDependencies with valid cluster addr map: %v", err)
	}
	defer func() { _ = conn.Close() }()
	if check.Name != "valkey" || conn.DurabilityPin() == nil {
		t.Fatalf("unexpected readiness check %q or nil durability pin", check.Name)
	}
}

func TestEnvBucketsRejectsNonFinite(t *testing.T) {
	for _, bad := range []string{"NaN", "+Inf", "-Inf", "Inf", "0", "-1", "0.5,NaN", "0.5,+Inf"} {
		t.Setenv("TEST_BUCKETS_BAD", bad)
		if got, err := envBuckets("TEST_BUCKETS_BAD"); err == nil {
			t.Errorf("envBuckets(%q) = %v, nil; want error", bad, got)
		}
	}
	t.Setenv("TEST_BUCKETS_OK", "0.01, 0.5, 2")
	got, err := envBuckets("TEST_BUCKETS_OK")
	if err != nil || len(got) != 3 {
		t.Fatalf("envBuckets(valid) = %v, %v", got, err)
	}
}

func TestRunOTLPRequiresPositiveExportTimeout(t *testing.T) {
	for _, tc := range []struct {
		name    string
		timeout string
	}{
		{"unset", ""},
		{"zero", "0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setServingEnv(t)
			t.Setenv("CHEF_LISTEN_ADDR", freePort(t))
			t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:4318")
			if tc.timeout != "" {
				t.Setenv("CHEF_OTLP_EXPORT_TIMEOUT_MS", tc.timeout)
			}
			if err := run(context.Background(), nil); err == nil {
				t.Fatalf("run with OTLP enabled and timeout %q = nil; want error", tc.timeout)
			}
		})
	}

	// Direct serve() with OTLP enabled and zero timeout is also rejected by NewExporter.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	if err := serve(context.Background(), ln, serverConfig{
		planes: []string{"control"},
		level:  slog.LevelInfo,
		otlp:   "http://127.0.0.1:4318",
	}); err == nil {
		t.Fatal("serve with OTLP enabled and zero otlpTimeout = nil; want error")
	}

	// Disabled OTLP with zero/unset CHEF_OTLP_EXPORT_TIMEOUT_MS remains valid.
	addr := freePort(t)
	setServingEnv(t)
	t.Setenv("CHEF_LISTEN_ADDR", addr)
	t.Setenv("CHEF_OTLP_EXPORT_TIMEOUT_MS", "0")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- run(ctx, nil) }()
	res := waitForHTTP(t, "http://"+addr+"/healthz")
	_ = res.Body.Close()
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("run with OTLP disabled and zero timeout returned %v; want nil", err)
	}
}

func TestRunOTLPExport(t *testing.T) {
	var spans atomic.Int64
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/traces" {
			t.Errorf("OTLP path = %q; want /v1/traces", r.URL.Path)
		}
		if ua := r.Header.Get("User-Agent"); !strings.HasPrefix(ua, "chefgroep-exec-server/") {
			t.Errorf("OTLP User-Agent = %q", ua)
		}
		_, _ = io.Copy(io.Discard, r.Body)
		spans.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer collector.Close()

	addr := freePort(t)
	setServingEnv(t)
	t.Setenv("CHEF_LISTEN_ADDR", addr)
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", collector.URL)
	t.Setenv("CHEF_OTLP_EXPORT_TIMEOUT_MS", "2000")
	t.Setenv("CHEF_HTTP_SHUTDOWN_TIMEOUT_MS", "2000")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- run(ctx, nil) }()
	res := waitForHTTP(t, "http://"+addr+"/healthz")
	_ = res.Body.Close()
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("run returned %v; want nil", err)
	}
	if spans.Load() == 0 {
		t.Error("OTLP collector received no spans")
	}
}

func assertIsolatedAdminListener(t *testing.T, envVar, path, wantSubstr string) {
	t.Helper()
	apiAddr := freePort(t)
	adminAddr := freePort(t)
	setServingEnv(t)
	t.Setenv("CHEF_LISTEN_ADDR", apiAddr)
	t.Setenv(envVar, adminAddr)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- run(ctx, nil) }()

	res := waitForHTTP(t, "http://"+apiAddr+"/healthz")
	_ = res.Body.Close()

	res = waitForHTTP(t, "http://"+adminAddr+path)
	body, err := io.ReadAll(res.Body)
	_ = res.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	if res.StatusCode != http.StatusOK || !strings.Contains(string(body), wantSubstr) {
		t.Errorf("admin %s = %d %q; want 200 containing %q", path, res.StatusCode, body, wantSubstr)
	}

	// The public API listener must never expose the admin surface.
	res, err = http.Get("http://" + apiAddr + path)
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	if res.StatusCode != http.StatusNotFound {
		t.Errorf("public %s = %d; want 404", path, res.StatusCode)
	}

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("run returned %v; want nil", err)
	}
	for _, addr := range []string{apiAddr, adminAddr} {
		probe, err := net.Listen("tcp", addr)
		if err != nil {
			t.Fatalf("port %s still bound after shutdown: %v", addr, err)
		}
		_ = probe.Close()
	}
}

func TestRunProfilerAdminListener(t *testing.T) {
	assertIsolatedAdminListener(t, "CHEF_PPROF_LISTEN_ADDR", "/debug/pprof/", "goroutine")
}

func TestRunInvalidProfilerEnv(t *testing.T) {
	for _, env := range []string{
		"CHEF_PPROF_MUTEX_FRACTION",
		"CHEF_PPROF_BLOCK_RATE",
		"CHEF_PPROF_MEM_PROFILE_RATE",
	} {
		for _, value := range []string{"not-a-number", "-1"} {
			t.Run(env+"="+value, func(t *testing.T) {
				setServingEnv(t)
				t.Setenv("CHEF_LISTEN_ADDR", freePort(t))
				t.Setenv("CHEF_PPROF_LISTEN_ADDR", freePort(t))
				t.Setenv(env, value)
				if err := run(context.Background(), nil); err == nil {
					t.Errorf("run with %s=%q = nil; want error", env, value)
				}
			})
		}
	}
}

func TestProfilerConfigParsing(t *testing.T) {
	t.Setenv("CHEF_PPROF_MUTEX_FRACTION", "5")
	t.Setenv("CHEF_PPROF_BLOCK_RATE", "0")
	t.Setenv("CHEF_PPROF_MEM_PROFILE_RATE", "1024")
	cfg, err := profilerConfig()
	if err != nil {
		t.Fatal(err)
	}
	want := observability.ProfileConfig{MutexFraction: 5, BlockRate: 0, MemProfileRate: 1024}
	if cfg != want {
		t.Errorf("profilerConfig() = %+v; want %+v", cfg, want)
	}
}

func TestRunMetricsAdminListener(t *testing.T) {
	assertIsolatedAdminListener(t, "CHEF_METRICS_LISTEN_ADDR", "/metrics", `chef_orchestrator_build_info{version="dev"} 1`)
}

func TestRunMetricsDisabledByDefaultAndRejectsOccupiedAddr(t *testing.T) {
	apiAddr := freePort(t)
	setServingEnv(t)
	t.Setenv("CHEF_LISTEN_ADDR", apiAddr)
	t.Setenv("CHEF_METRICS_LISTEN_ADDR", "")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- run(ctx, nil) }()

	res := waitForHTTP(t, "http://"+apiAddr+"/healthz")
	_ = res.Body.Close()

	res, err := http.Get("http://" + apiAddr + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	if res.StatusCode != http.StatusNotFound {
		t.Errorf("public /metrics when CHEF_METRICS_LISTEN_ADDR unset = %d; want 404", res.StatusCode)
	}

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("run returned %v; want nil", err)
	}

	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = occupied.Close() }()
	t.Setenv("CHEF_LISTEN_ADDR", freePort(t))
	t.Setenv("CHEF_METRICS_LISTEN_ADDR", occupied.Addr().String())
	if err := run(context.Background(), nil); err == nil {
		t.Fatal("run with occupied CHEF_METRICS_LISTEN_ADDR = nil; want error")
	}
}

func TestStopAdminServerReportsShutdownTimeout(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	release := make(chan struct{})
	defer close(release)
	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			close(started)
			<-release
			w.WriteHeader(http.StatusOK)
		}),
		ReadHeaderTimeout: time.Second,
	}
	errs := make(chan error, 1)
	go func() { errs <- srv.Serve(ln) }()

	reqDone := make(chan struct{})
	go func() {
		defer close(reqDone)
		resp, reqErr := http.Get("http://" + ln.Addr().String() + "/metrics")
		if reqErr == nil {
			_ = resp.Body.Close()
		}
	}()

	<-started
	drain, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	stopErr := stopAdminServer(drain, "metrics", srv, errs)
	if !errors.Is(stopErr, context.DeadlineExceeded) {
		t.Fatalf("stopAdminServer() = %v; want error wrapping context.DeadlineExceeded", stopErr)
	}
	if !strings.Contains(stopErr.Error(), "shutdown metrics:") {
		t.Fatalf("stopAdminServer() error = %q; want shutdown metrics prefix", stopErr.Error())
	}
	<-reqDone
}

func startTestHTTPServer(t *testing.T, handler http.Handler) (net.Listener, *http.Server, <-chan error) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	if handler == nil {
		handler = http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		})
	}
	srv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: time.Second,
	}
	errs := make(chan error, 1)
	go func() { errs <- srv.Serve(ln) }()
	return ln, srv, errs
}

func assertPortsReleased(t *testing.T, addrs ...string) {
	t.Helper()
	for _, addr := range addrs {
		probe, err := net.Listen("tcp", addr)
		if err != nil {
			t.Fatalf("port %s still bound after shutdown: %v", addr, err)
		}
		_ = probe.Close()
	}
}

func TestWaitForServeStopAndShutdownDoesNotDeadlockOnErrServerClosed(t *testing.T) {
	for _, exitedName := range []string{"api", "pprof", "metrics"} {
		t.Run(exitedName, func(t *testing.T) {
			apiLn, apiSrv, apiErr := startTestHTTPServer(t, nil)
			pprofLn, pprofSrv, pprofErr := startTestHTTPServer(t, nil)
			metricsLn, metricsSrv, metricsErr := startTestHTTPServer(t, nil)
			cfg := serverConfig{pprofLn: pprofLn, metricsLn: metricsLn}

			switch exitedName {
			case "api":
				_ = apiSrv.Close()
			case "pprof":
				_ = pprofSrv.Close()
			case "metrics":
				_ = metricsSrv.Close()
			}

			exited, waitErr := waitForServeStop(context.Background(), apiLn, cfg, apiErr, pprofErr, metricsErr)
			if exited != exitedName || waitErr != nil {
				t.Fatalf("waitForServeStop() = (%q, %v); want (%q, nil)", exited, waitErr, exitedName)
			}

			drain, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			stopDone := make(chan error, 1)
			go func() {
				stopDone <- stopManagedServers(drain, exited, waitErr, []managedServer{
					{name: "api", srv: apiSrv, errs: apiErr},
					{name: "pprof", srv: pprofSrv, errs: pprofErr},
					{name: "metrics", srv: metricsSrv, errs: metricsErr},
				})
			}()

			select {
			case err := <-stopDone:
				if err != nil {
					t.Fatalf("stopManagedServers() = %v; want nil", err)
				}
			case <-time.After(3 * time.Second):
				t.Fatalf("stopManagedServers deadlocked after %s exited with http.ErrServerClosed", exitedName)
			}

			assertPortsReleased(t, apiLn.Addr().String(), pprofLn.Addr().String(), metricsLn.Addr().String())
		})
	}
}

func TestStopManagedServersShutsDownMetricsAfterEarlierShutdownError(t *testing.T) {
	for _, failingServer := range []string{"api", "pprof"} {
		t.Run(failingServer+"_shutdown_timeout", func(t *testing.T) {
			started := make(chan struct{})
			release := make(chan struct{})
			defer close(release)
			blocking := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				close(started)
				<-release
				w.WriteHeader(http.StatusOK)
			})

			var apiHandler, pprofHandler http.Handler
			if failingServer == "api" {
				apiHandler = blocking
			} else {
				pprofHandler = blocking
			}
			apiLn, apiSrv, apiErr := startTestHTTPServer(t, apiHandler)
			pprofLn, pprofSrv, pprofErr := startTestHTTPServer(t, pprofHandler)
			metricsLn, metricsSrv, metricsErr := startTestHTTPServer(t, nil)

			targetAddr := pprofLn.Addr().String()
			if failingServer == "api" {
				targetAddr = apiLn.Addr().String()
			}
			reqDone := make(chan struct{})
			go func() {
				defer close(reqDone)
				resp, reqErr := http.Get("http://" + targetAddr + "/slow")
				if reqErr == nil {
					_ = resp.Body.Close()
				}
			}()
			<-started

			drain, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
			defer cancel()
			stopErr := stopManagedServers(drain, "", nil, []managedServer{
				{name: "api", srv: apiSrv, errs: apiErr},
				{name: "pprof", srv: pprofSrv, errs: pprofErr},
				{name: "metrics", srv: metricsSrv, errs: metricsErr},
			})
			if !errors.Is(stopErr, context.DeadlineExceeded) {
				t.Fatalf("stopManagedServers() = %v; want error wrapping context.DeadlineExceeded", stopErr)
			}
			if !strings.Contains(stopErr.Error(), "shutdown "+failingServer+":") {
				t.Fatalf("stopManagedServers() error = %q; want shutdown %s prefix", stopErr.Error(), failingServer)
			}

			assertPortsReleased(t, apiLn.Addr().String(), pprofLn.Addr().String(), metricsLn.Addr().String())
			<-reqDone
		})
	}

	t.Run("wait_error_still_stops_other_servers", func(t *testing.T) {
		apiLn, apiSrv, apiErr := startTestHTTPServer(t, nil)
		pprofLn, pprofSrv, pprofErr := startTestHTTPServer(t, nil)
		metricsLn, metricsSrv, metricsErr := startTestHTTPServer(t, nil)
		cfg := serverConfig{pprofLn: pprofLn, metricsLn: metricsLn}

		// Close the underlying listener directly so pprof Serve returns a non-ErrServerClosed error.
		_ = pprofLn.Close()
		exited, waitErr := waitForServeStop(context.Background(), apiLn, cfg, apiErr, pprofErr, metricsErr)
		if exited != "pprof" || waitErr == nil {
			t.Fatalf("waitForServeStop() = (%q, %v); want (\"pprof\", non-nil)", exited, waitErr)
		}

		drain, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		stopErr := stopManagedServers(drain, exited, waitErr, []managedServer{
			{name: "api", srv: apiSrv, errs: apiErr},
			{name: "pprof", srv: pprofSrv, errs: pprofErr},
			{name: "metrics", srv: metricsSrv, errs: metricsErr},
		})
		if !errors.Is(stopErr, waitErr) {
			t.Fatalf("stopManagedServers() = %v; want error wrapping %v", stopErr, waitErr)
		}

		assertPortsReleased(t, apiLn.Addr().String(), pprofLn.Addr().String(), metricsLn.Addr().String())
	})
}

func TestServeHealthControlBootstrapReadinessTransitions(t *testing.T) {
	store := &fakeBootstrapInitialStore{}
	bootstrapCheck := func(ctx context.Context) error {
		return bootstrap.CheckInitialConfigSeeded(ctx, store)
	}

	t.Run("omitted when controlService is nil", func(t *testing.T) {
		health, err := newServeHealth(serverConfig{
			planes:   []string{"control"},
			contract: validTestContract(),
			handlers: planeHandlers{controlBootstrapCheck: bootstrapCheck},
		})
		if err != nil {
			t.Fatal(err)
		}
		rec := httptest.NewRecorder()
		health.Ready(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("status=%d body=%s, want 200", rec.Code, rec.Body.String())
		}
		if strings.Contains(rec.Body.String(), "control_bootstrap") {
			t.Fatalf("unexpected control_bootstrap check when controlService is nil: %s", rec.Body.String())
		}
	})

	t.Run("503 unseeded transitions to 200 once PlatformPolicy or ConfigRevision exists", func(t *testing.T) {
		health, err := newServeHealth(serverConfig{
			planes:   []string{"control"},
			contract: validTestContract(),
			handlers: planeHandlers{
				controlService:        &controlsvc.Service{},
				controlBootstrapCheck: bootstrapCheck,
			},
		})
		if err != nil {
			t.Fatal(err)
		}

		checkReady := func() (int, map[string]any) {
			rec := httptest.NewRecorder()
			health.Ready(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
			return rec.Code, decodeBody(t, rec.Result())
		}

		code, body := checkReady()
		checks, _ := body["checks"].(map[string]any)
		detail, _ := checks["control_bootstrap"].(string)
		if code != http.StatusServiceUnavailable || !strings.Contains(detail, "--bootstrap-write") || !strings.Contains(detail, "CHEF_BOOTSTRAP_WRITE=true") {
			t.Fatalf("unseeded /readyz = %d %v, want 503 with actionable control_bootstrap detail", code, body)
		}

		store.policies = []json.RawMessage{json.RawMessage(`{"id":"pol_1"}`)}
		code, body = checkReady()
		checks, _ = body["checks"].(map[string]any)
		if code != http.StatusOK || checks["control_bootstrap"] != "ok" {
			t.Fatalf("policy-seeded /readyz = %d %v, want 200 ok", code, body)
		}

		store.policies = nil
		store.rev = 1
		code, body = checkReady()
		checks, _ = body["checks"].(map[string]any)
		if code != http.StatusOK || checks["control_bootstrap"] != "ok" {
			t.Fatalf("revision-seeded /readyz = %d %v, want 200 ok", code, body)
		}
	})
}
