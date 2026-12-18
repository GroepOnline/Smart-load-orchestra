package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/relay"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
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

func TestVersionFlagSkipsConfigRead(t *testing.T) {
	t.Setenv("CHEF_RELAY_CONFIG", "/nonexistent/relay.json")
	var out bytes.Buffer
	if err := runWithOutput(context.Background(), []string{"--version"}, &out); err != nil {
		t.Fatalf("--version failed: %v", err)
	}
	got := out.String()
	for _, want := range []string{"chef-relay ", "commit=", "built="} {
		if !strings.Contains(got, want) {
			t.Fatalf("--version output %q missing %q", got, want)
		}
	}
}

type drainOrderCmdable struct {
	noopCmdable
	mu         sync.Mutex
	msgs       []redis.XMessage
	acked      []string
	vkClosed   *atomic.Bool
	ackAfterCl *atomic.Bool
}

func (c *drainOrderCmdable) XReadGroup(ctx context.Context, a *redis.XReadGroupArgs) *redis.XStreamSliceCmd {
	cmd := redis.NewXStreamSliceCmd(ctx)
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.msgs) == 0 {
		cmd.SetErr(redis.Nil)
		return cmd
	}
	out := c.msgs
	c.msgs = nil
	cmd.SetVal([]redis.XStream{{Stream: a.Streams[0], Messages: out}})
	return cmd
}

func (c *drainOrderCmdable) XAck(ctx context.Context, _, _ string, ids ...string) *redis.IntCmd {
	cmd := redis.NewIntCmd(ctx)
	if c.vkClosed.Load() {
		c.ackAfterCl.Store(true)
	}
	c.mu.Lock()
	c.acked = append(c.acked, ids...)
	c.mu.Unlock()
	cmd.SetVal(int64(len(ids)))
	return cmd
}

type drainSlotProvider struct {
	redisstore.SlotClientProvider
	cmd redis.Cmdable
}

func (p drainSlotProvider) Cmdable(context.Context, string) (redis.Cmdable, error) { return p.cmd, nil }

type emptyOutbox struct{}

func (emptyOutbox) Pending(context.Context, int64, string, int) ([]domain.Event, error) {
	return nil, nil
}

func (emptyOutbox) BridgeToStream(context.Context, int, []domain.Event) (int64, error) {
	return 0, nil
}

type staticDestStore struct{ dest domain.WebhookDestination }

func (s staticDestStore) Scan(context.Context, domain.EntityKind, string, int) ([]json.RawMessage, string, error) {
	raw, err := json.Marshal(s.dest)
	if err != nil {
		return nil, "", err
	}
	return []json.RawMessage{raw}, "", nil
}

type blockingDeliverer struct {
	started chan struct{}
	release chan struct{}
}

func (d blockingDeliverer) DeliverWithRetries(ctx context.Context, _ string, del webhook.Delivery, _ int) (webhook.Result, error) {
	close(d.started)
	select {
	case <-d.release:
		return webhook.Result{DeliveryID: del.ID, StatusCode: 200, OK: true}, nil
	case <-ctx.Done():
		return webhook.Result{}, ctx.Err()
	}
}

func TestServeRelayAwaitsWorkerDrainBeforeValkeyClose(t *testing.T) {
	fc, err := relay.LoadFileConfig("../../configs/relay.json")
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := fc.RuntimeConfig("relay-test-drain")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Shards = []int{0}
	cfg.OutboxPollInterval = 10 * time.Millisecond
	cfg.StreamReadBlock = 10 * time.Millisecond
	cfg.StreamClaimInterval = 100 * time.Millisecond
	cfg.WorkerShutdownTimeout = 2 * time.Second

	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	rawEv, err := json.Marshal(domain.Event{
		Envelope: domain.Envelope{ID: "evt_01ARZ3NDEKTSV4RRFFQ69G5FE9", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Type:     "job.completed",
		Shard:    0,
		Data:     map[string]any{},
	})
	if err != nil {
		t.Fatal(err)
	}

	var vkClosed atomic.Bool
	var ackAfterClose atomic.Bool
	cmdable := &drainOrderCmdable{
		msgs:       []redis.XMessage{{ID: "42-0", Values: map[string]any{"payload": string(rawEv)}}},
		vkClosed:   &vkClosed,
		ackAfterCl: &ackAfterClose,
	}
	started := make(chan struct{})
	release := make(chan struct{})
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	worker, err := relay.NewWorker(cfg, relay.Dependencies{
		Slots:  drainSlotProvider{cmd: cmdable},
		Outbox: emptyOutbox{},
		Destinations: staticDestStore{dest: domain.WebhookDestination{
			Envelope:   domain.Envelope{ID: "sub_01ARZ3NDEKTSV4RRFFQ69G5FE9", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
			Endpoint:   "https://drain.example/hook",
			SecretRefs: []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FA1"},
			EventTypes: []string{"job.completed"},
		}},
		Deliverer: blockingDeliverer{started: started, release: release},
		Logger:    logger,
	})
	if err != nil {
		t.Fatal(err)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		err := serveRelay(ctx, ln, fakeValkeyConn{pin: drainSlotProvider{cmd: cmdable}}, time.Second, cfg, worker, logger)
		// Mirrors run()'s defer vk.Close() running after serveRelay returns.
		vkClosed.Store(true)
		done <- err
	}()

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for delivery to start")
	}
	cancel()
	select {
	case err := <-done:
		t.Fatalf("serveRelay returned prematurely before in-flight delivery finished: %v", err)
	case <-time.After(25 * time.Millisecond):
	}
	if vkClosed.Load() {
		t.Fatal("serveRelay returned and closed Valkey before in-flight delivery finished")
	}
	close(release)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("serveRelay returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for serveRelay to stop")
	}
	if ackAfterClose.Load() {
		t.Fatal("XAck ran after Valkey was closed")
	}
	cmdable.mu.Lock()
	acked := append([]string(nil), cmdable.acked...)
	cmdable.mu.Unlock()
	if len(acked) != 1 || acked[0] != "42-0" {
		t.Fatalf("acked=%v, want [42-0]", acked)
	}
}

type wedgedDeliverer struct {
	started chan struct{}
	release chan struct{}
}

func (d wedgedDeliverer) DeliverWithRetries(_ context.Context, _ string, del webhook.Delivery, _ int) (webhook.Result, error) {
	close(d.started)
	<-d.release
	return webhook.Result{DeliveryID: del.ID, StatusCode: 200, OK: true}, nil
}

func TestServeRelayBoundsWedgedWorkerShutdown(t *testing.T) {
	fc, err := relay.LoadFileConfig("../../configs/relay.json")
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := fc.RuntimeConfig("relay-test-wedged")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Shards = []int{0}
	cfg.OutboxPollInterval = 10 * time.Millisecond
	cfg.StreamReadBlock = 10 * time.Millisecond
	cfg.StreamClaimInterval = 100 * time.Millisecond
	cfg.WorkerShutdownTimeout = 20 * time.Millisecond
	cfg.HTTPShutdownTimeout = 100 * time.Millisecond

	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	rawEv, err := json.Marshal(domain.Event{
		Envelope: domain.Envelope{ID: "evt_01ARZ3NDEKTSV4RRFFQ69G5FEA", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Type:     "job.completed",
		Shard:    0,
		Data:     map[string]any{},
	})
	if err != nil {
		t.Fatal(err)
	}

	var vkClosed atomic.Bool
	var ackAfterClose atomic.Bool
	cmdable := &drainOrderCmdable{
		msgs:       []redis.XMessage{{ID: "43-0", Values: map[string]any{"payload": string(rawEv)}}},
		vkClosed:   &vkClosed,
		ackAfterCl: &ackAfterClose,
	}
	started := make(chan struct{})
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	worker, err := relay.NewWorker(cfg, relay.Dependencies{
		Slots:  drainSlotProvider{cmd: cmdable},
		Outbox: emptyOutbox{},
		Destinations: staticDestStore{dest: domain.WebhookDestination{
			Envelope:   domain.Envelope{ID: "sub_01ARZ3NDEKTSV4RRFFQ69G5FEA", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
			Endpoint:   "https://wedged.example/hook",
			SecretRefs: []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FA1"},
			EventTypes: []string{"job.completed"},
		}},
		Deliverer: wedgedDeliverer{started: started, release: release},
		Logger:    logger,
	})
	if err != nil {
		t.Fatal(err)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- serveRelay(ctx, ln, fakeValkeyConn{pin: drainSlotProvider{cmd: cmdable}}, time.Second, cfg, worker, logger)
	}()

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for wedged delivery to start")
	}
	cancel()

	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "worker did not stop") {
			t.Fatalf("serveRelay err=%v, want worker shutdown timeout error", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("serveRelay blocked indefinitely waiting for wedged worker")
	}
}

func TestBuildWorkerVaultBackend(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	fc, err := relay.LoadFileConfig("../../configs/relay.json")
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := fc.RuntimeConfig("relay-vault-test")
	if err != nil {
		t.Fatal(err)
	}

	vaultRef := auth.SecretRef{
		Provider:        string(domain.SecretVault),
		ExternalURI:     "secret/data/webhooks/signing",
		AllowedBindings: []string{cfg.WebhookSecretBinding},
	}

	// Unset CHEF_VAULT_ADDR leaves Vault unconfigured; vault refs return ErrUnknownSecretProvider.
	t.Setenv("CHEF_VAULT_ADDR", "")
	t.Setenv("CHEF_VAULT_TOKEN", "")
	t.Setenv("CHEF_VAULT_TOKEN_FILE", "")
	t.Setenv("CHEF_SECRET_FILE_ROOT", "")
	_, res, err := buildWorker(cfg, noopSlotProvider{}, logger)
	if err != nil {
		t.Fatalf("buildWorker without Vault: %v", err)
	}
	if _, err := res.Resolve(context.Background(), vaultRef, cfg.WebhookSecretBinding); !errors.Is(err, auth.ErrUnknownSecretProvider) {
		_ = res.Close()
		t.Fatalf("unset Vault resolve err = %v, want ErrUnknownSecretProvider", err)
	}
	_ = res.Close()

	// CHEF_VAULT_ADDR without token fails fast.
	t.Setenv("CHEF_VAULT_ADDR", "http://127.0.0.1:8200")
	if _, _, err := buildWorker(cfg, noopSlotProvider{}, logger); err == nil {
		t.Fatal("expected error when CHEF_VAULT_ADDR is set without Vault token")
	}

	// Empty token file fails fast.
	emptyToken := filepath.Join(t.TempDir(), "empty-token")
	if err := os.WriteFile(emptyToken, []byte(" \n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CHEF_VAULT_TOKEN_FILE", emptyToken)
	if _, _, err := buildWorker(cfg, noopSlotProvider{}, logger); err == nil {
		t.Fatal("expected error when CHEF_VAULT_TOKEN_FILE is empty")
	}

	// Configured Vault server resolves webhook signing secrets through authResolver.
	vaultSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Vault-Token") != "relay-vault-tok" || r.URL.Path != "/v1/secret/data/webhooks/signing" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{
				"data": map[string]any{"value": "whsec_vault_relay_signing_secret"},
			},
		})
	}))
	defer vaultSrv.Close()

	t.Setenv("CHEF_VAULT_ADDR", vaultSrv.URL)
	t.Setenv("CHEF_VAULT_TOKEN", "relay-vault-tok")
	t.Setenv("CHEF_VAULT_TOKEN_FILE", "")
	w, res, err := buildWorker(cfg, noopSlotProvider{}, logger)
	if err != nil {
		t.Fatalf("buildWorker with Vault: %v", err)
	}
	if w == nil || res == nil {
		t.Fatal("expected non-nil worker and resolver")
	}
	sec, err := res.Resolve(context.Background(), vaultRef, cfg.WebhookSecretBinding)
	if err != nil {
		_ = res.Close()
		t.Fatalf("resolve Vault secret in relay: %v", err)
	}
	if sec.Reveal() != "whsec_vault_relay_signing_secret" {
		_ = res.Close()
		t.Fatalf("resolved secret = %q, want whsec_vault_relay_signing_secret", sec.Reveal())
	}
	if err := res.Close(); err != nil {
		t.Fatalf("resolver Close: %v", err)
	}

	// Invalid file root with Vault configured fails cleanly and closes Vault backend.
	t.Setenv("CHEF_SECRET_FILE_ROOT", filepath.Join(t.TempDir(), "missing-root"))
	if _, _, err := buildWorker(cfg, noopSlotProvider{}, logger); err == nil {
		t.Fatal("expected error for nonexistent CHEF_SECRET_FILE_ROOT with Vault configured")
	}
}
