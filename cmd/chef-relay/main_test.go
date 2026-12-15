package main

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/relay"
)

type fakeValkeyConn struct {
	pingErr error
	pin     redisstore.SlotClientProvider
}

func (f fakeValkeyConn) Ping(ctx context.Context) *redis.StatusCmd {
	cmd := redis.NewStatusCmd(ctx)
	if f.pingErr != nil {
		cmd.SetErr(f.pingErr)
	} else {
		cmd.SetVal("PONG")
	}
	return cmd
}

func (f fakeValkeyConn) Close() error                       { return nil }
func (f fakeValkeyConn) Pin() redisstore.SlotClientProvider { return f.pin }

type noopSlotProvider struct {
	redisstore.SlotClientProvider
}

type noopCmdable struct{ redis.Cmdable }

func (noopSlotProvider) Cmdable(context.Context, string) (redis.Cmdable, error) {
	return noopCmdable{}, nil
}

func (noopCmdable) XGroupCreateMkStream(ctx context.Context, _, _, _ string) *redis.StatusCmd {
	cmd := redis.NewStatusCmd(ctx)
	cmd.SetVal("OK")
	return cmd
}

func (noopCmdable) ZRangeArgs(ctx context.Context, _ redis.ZRangeArgs) *redis.StringSliceCmd {
	cmd := redis.NewStringSliceCmd(ctx)
	cmd.SetVal(nil)
	return cmd
}

func (noopCmdable) XReadGroup(ctx context.Context, _ *redis.XReadGroupArgs) *redis.XStreamSliceCmd {
	cmd := redis.NewXStreamSliceCmd(ctx)
	cmd.SetErr(redis.Nil)
	return cmd
}

func (noopCmdable) XAutoClaim(ctx context.Context, _ *redis.XAutoClaimArgs) *redis.XAutoClaimCmd {
	cmd := redis.NewXAutoClaimCmd(ctx)
	cmd.SetVal(nil, "0-0")
	return cmd
}

func (noopCmdable) XInfoGroups(ctx context.Context, stream string) *redis.XInfoGroupsCmd {
	cmd := redis.NewXInfoGroupsCmd(ctx, stream)
	cmd.SetVal(nil)
	return cmd
}

func TestRunValidateOnlyMode(t *testing.T) {
	t.Setenv("CHEF_LISTEN_ADDR", "")
	if err := run(context.Background(), []string{"--config", "../../configs/relay.json", "--consumer", "relay-ci-1"}); err != nil {
		t.Fatalf("validate-only run: %v", err)
	}
	if err := run(context.Background(), []string{"--config", "../../configs/relay.json", "extra-arg"}); err == nil {
		t.Fatal("expected error on extra positional argument")
	}
	if err := run(context.Background(), []string{"--config", "/nonexistent/relay.json"}); err == nil {
		t.Fatal("expected error for missing config")
	}
	if err := run(context.Background(), []string{"--unknown-flag"}); err == nil {
		t.Fatal("expected error for unknown flag")
	}
	t.Setenv("CHEF_REDIS_ADDR", "")
	t.Setenv("CHEF_REDIS_CLUSTER_ADDRS", "")
	if err := run(context.Background(), []string{"--config", "../../configs/relay.json", "--listen", "127.0.0.1:0", "--log-level", "invalid"}); err == nil {
		t.Fatal("expected error for invalid log level")
	}
	if err := run(context.Background(), []string{"--config", "../../configs/relay.json", "--listen", "127.0.0.1:0"}); err == nil {
		t.Fatal("expected error when Valkey address is missing")
	}
	if name, err := resolveConsumerName(""); err != nil || name == "" {
		t.Fatalf("resolveConsumerName default: name=%q err=%v", name, err)
	}
	if _, err := envMillis("CHEF_TEST_BAD_MS"); err != nil {
		t.Fatalf("empty envMillis: %v", err)
	}
	t.Setenv("CHEF_TEST_BAD_MS", "-5")
	if _, err := envMillis("CHEF_TEST_BAD_MS"); err == nil {
		t.Fatal("expected error for negative envMillis")
	}
	if (systemClock{}).Now().IsZero() {
		t.Fatal("systemClock returned zero time")
	}
}

func TestOpenValkeyValidation(t *testing.T) {
	t.Setenv("CHEF_REDIS_ADDR", "")
	t.Setenv("CHEF_REDIS_CLUSTER_ADDRS", "")
	if _, _, err := openValkey(); err == nil {
		t.Fatal("expected error when no redis address is set")
	}
	t.Setenv("CHEF_REDIS_ADDR", "127.0.0.1:6379")
	t.Setenv("CHEF_REDIS_CLUSTER_ADDRS", "127.0.0.1:7000")
	if _, _, err := openValkey(); err == nil {
		t.Fatal("expected error when both standalone and cluster are set")
	}
	t.Setenv("CHEF_REDIS_CLUSTER_ADDRS", "")
	t.Setenv("CHEF_REDIS_TLS_ENABLED", "not-a-bool")
	if _, _, err := openValkey(); err == nil {
		t.Fatal("expected error for invalid TLS bool")
	}
	t.Setenv("CHEF_REDIS_TLS_ENABLED", "true")
	t.Setenv("CHEF_REDIS_READINESS_TIMEOUT_MS", "250")
	vk, timeout, err := openValkey()
	if err != nil {
		t.Fatalf("standalone openValkey: %v", err)
	}
	if timeout != 250*time.Millisecond {
		t.Fatalf("timeout=%v, want 250ms", timeout)
	}
	if vk.Pin() == nil {
		t.Fatal("standalone Pin returned nil")
	}
	_ = vk.Close()

	t.Setenv("CHEF_REDIS_ADDR", "")
	t.Setenv("CHEF_REDIS_CLUSTER_ADDRS", "127.0.0.1:7100,127.0.0.1:7101")
	vkCluster, _, err := openValkey()
	if err != nil {
		t.Fatalf("cluster openValkey: %v", err)
	}
	if vkCluster.Pin() == nil {
		t.Fatal("cluster Pin returned nil")
	}
	_ = vkCluster.Close()

	t.Setenv("CHEF_REDIS_CLUSTER_ADDRS", " , ")
	if _, _, err := openValkey(); err == nil {
		t.Fatal("expected error for blank cluster addrs")
	}
	t.Setenv("CHEF_REDIS_CLUSTER_ADDRS", "127.0.0.1:7100")
	t.Setenv("CHEF_REDIS_READINESS_TIMEOUT_MS", "bad")
	if _, _, err := openValkey(); err == nil {
		t.Fatal("expected error for invalid readiness timeout")
	}
}

func TestServeRelayObservabilitySurface(t *testing.T) {
	fc, err := relay.LoadFileConfig("../../configs/relay.json")
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := fc.RuntimeConfig("relay-test-obs")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Shards = []int{0}
	cfg.OutboxPollInterval = 10 * time.Millisecond
	cfg.StreamReadBlock = 10 * time.Millisecond
	cfg.StreamClaimInterval = 50 * time.Millisecond

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	worker, authRes, err := buildWorker(cfg, noopSlotProvider{}, logger)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = authRes.Close() }()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- serveRelay(ctx, ln, fakeValkeyConn{pin: noopSlotProvider{}}, time.Second, cfg, worker, logger)
	}()

	base := "http://" + ln.Addr().String()
	for _, tc := range []struct {
		path string
		want string
	}{
		{"/healthz", `"relay"`},
		{"/readyz", `"ok"`},
		{"/metrics", "chef_relay_stream_lag"},
	} {
		resp, err := http.Get(base + tc.path)
		if err != nil {
			t.Fatalf("GET %s: %v", tc.path, err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s status=%d body=%s", tc.path, resp.StatusCode, body)
		}
		if !strings.Contains(string(body), tc.want) {
			t.Fatalf("GET %s body=%s missing %q", tc.path, body, tc.want)
		}
	}
	// Verify Control/Node/Telemetry APIs are NOT served on chef-relay.
	resp, err := http.Get(base + "/v1/control/jobs")
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("GET /v1/control/jobs status=%d, want 404", resp.StatusCode)
	}

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("serveRelay shutdown: %v", err)
	}
}

func TestBuildWorkerAndRunErrors(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	fc, err := relay.LoadFileConfig("../../configs/relay.json")
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := fc.RuntimeConfig("relay-err-test")
	if err != nil {
		t.Fatal(err)
	}
	// Valid file root succeeds.
	t.Setenv("CHEF_SECRET_FILE_ROOT", t.TempDir())
	w, res, err := buildWorker(cfg, noopSlotProvider{}, logger)
	if err != nil {
		t.Fatalf("buildWorker with file root: %v", err)
	}
	if w == nil || res == nil {
		t.Fatal("expected non-nil worker and resolver")
	}
	_ = res.Close()

	// Invalid file root fails closed.
	t.Setenv("CHEF_SECRET_FILE_ROOT", "/nonexistent/relay/secret/root")
	if _, _, err := buildWorker(cfg, noopSlotProvider{}, logger); err == nil {
		t.Fatal("expected error for nonexistent CHEF_SECRET_FILE_ROOT")
	}
	t.Setenv("CHEF_SECRET_FILE_ROOT", "")

	// Nil pin fails closed.
	if _, _, err := buildWorker(cfg, nil, logger); err == nil {
		t.Fatal("expected error for nil Valkey slot provider")
	}
	// Non-positive delivery timeout fails closed.
	badTimeout := cfg
	badTimeout.WebhookDeliveryTimeout = 0
	if _, _, err := buildWorker(badTimeout, noopSlotProvider{}, logger); err == nil {
		t.Fatal("expected error for zero delivery timeout")
	}
	// Invalid binding fails closed.
	badBinding := cfg
	badBinding.WebhookSecretBinding = ""
	if _, _, err := buildWorker(badBinding, noopSlotProvider{}, logger); err == nil {
		t.Fatal("expected error for empty secret binding")
	}

	// run() fails cleanly on missing config, missing Valkey address, or invalid listen address.
	t.Setenv("CHEF_RELAY_CONFIG", "/nonexistent/relay.json")
	if err := run(context.Background(), nil); err == nil {
		t.Fatal("expected error for missing relay config")
	}
	t.Setenv("CHEF_RELAY_CONFIG", "../../configs/relay.json")
	t.Setenv("CHEF_REDIS_ADDR", "")
	t.Setenv("CHEF_REDIS_CLUSTER_ADDRS", "")
	if err := run(context.Background(), []string{"-listen=127.0.0.1:0"}); err == nil {
		t.Fatal("expected error when Valkey address is unset")
	}
	t.Setenv("CHEF_REDIS_ADDR", "127.0.0.1:6379")
	if err := run(context.Background(), []string{"-listen=invalid-listen-addr"}); err == nil {
		t.Fatal("expected error for invalid listen address")
	}
}

func TestRunVersionFlag(t *testing.T) {
	prevVersion := version
	version = "1.2.3-test"
	t.Cleanup(func() { version = prevVersion })

	// --version must succeed without requiring configs/relay.json or Valkey.
	t.Setenv("CHEF_RELAY_CONFIG", "/nonexistent/relay.json")
	t.Setenv("CHEF_REDIS_ADDR", "")
	t.Setenv("CHEF_REDIS_CLUSTER_ADDRS", "")

	var out bytes.Buffer
	if err := runWithOutput(context.Background(), []string{"--version"}, &out); err != nil {
		t.Fatalf("runWithOutput(--version): %v", err)
	}
	want := "chef-relay 1.2.3-test\n"
	if out.String() != want {
		t.Fatalf("version output = %q, want %q", out.String(), want)
	}
}

type blockingWorker struct {
	started   chan struct{}
	release   chan struct{}
	exited    atomic.Bool
	returnErr error
}

func (w *blockingWorker) Run(ctx context.Context) error {
	close(w.started)
	<-ctx.Done()
	<-w.release
	w.exited.Store(true)
	return w.returnErr
}

func (*blockingWorker) WriteMetrics(context.Context, *strings.Builder) {}

type trackingValkeyConn struct {
	fakeValkeyConn
	workerExitedAtClose atomic.Bool
	worker              *blockingWorker
}

func (c *trackingValkeyConn) Close() error {
	c.workerExitedAtClose.Store(c.worker.exited.Load())
	return nil
}

func TestServeRelayWaitsForWorkerDrainBeforeValkeyClose(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	cfg := relay.Config{
		HTTPReadHeaderTimeout: time.Second,
		HTTPShutdownTimeout:   2 * time.Second,
	}
	worker := &blockingWorker{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	vk := &trackingValkeyConn{
		fakeValkeyConn: fakeValkeyConn{pin: noopSlotProvider{}},
		worker:         worker,
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		defer func() { _ = vk.Close() }()
		done <- serveRelay(ctx, ln, vk, time.Second, cfg, worker, logger)
	}()

	<-worker.started
	cancel()

	// serveRelay must not return while worker.Run is still draining.
	select {
	case err := <-done:
		t.Fatalf("serveRelay returned before worker.Run exited (err=%v)", err)
	case <-time.After(50 * time.Millisecond):
	}

	close(worker.release)
	if err := <-done; err != nil {
		t.Fatalf("serveRelay returned error: %v", err)
	}
	if !vk.workerExitedAtClose.Load() {
		t.Fatal("vk.Close() ran before worker.Run returned")
	}
}

func TestServeRelayDrainTimeoutBounded(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	cfg := relay.Config{
		HTTPReadHeaderTimeout: time.Second,
		HTTPShutdownTimeout:   50 * time.Millisecond,
	}
	worker := &blockingWorker{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	t.Cleanup(func() { close(worker.release) })

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- serveRelay(ctx, ln, fakeValkeyConn{pin: noopSlotProvider{}}, time.Second, cfg, worker, logger)
	}()

	<-worker.started
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("serveRelay returned unexpected error on drain timeout: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("serveRelay did not respect HTTPShutdownTimeout drain bound")
	}
}
