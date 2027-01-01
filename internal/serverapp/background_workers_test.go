package serverapp

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type blockingSlotPin struct {
	mu            sync.Mutex
	targetCalls   int64
	entered       chan struct{}
	enteredDone   bool
	inFlight      atomic.Int64
	totalCalls    atomic.Int64
	racedClosed   atomic.Bool
	valkeyClosed  *atomic.Bool
	revocationPin redisstore.SlotClientProvider
}

func newBlockingSlotPin(valkeyClosed *atomic.Bool, targetCalls int64) *blockingSlotPin {
	if targetCalls < 1 {
		targetCalls = 1
	}
	return &blockingSlotPin{
		targetCalls:  targetCalls,
		entered:      make(chan struct{}),
		valkeyClosed: valkeyClosed,
	}
}

func (p *blockingSlotPin) waitCall(ctx context.Context) error {
	calls := p.totalCalls.Add(1)
	p.inFlight.Add(1)
	if calls >= p.targetCalls {
		p.mu.Lock()
		if !p.enteredDone {
			p.enteredDone = true
			close(p.entered)
		}
		p.mu.Unlock()
	}
	defer func() {
		if p.valkeyClosed != nil && p.valkeyClosed.Load() {
			p.racedClosed.Store(true)
		}
		p.inFlight.Add(-1)
	}()
	<-ctx.Done()
	return ctx.Err()
}

func (p *blockingSlotPin) Run(ctx context.Context, _ *redisstore.Script, _ []string, _ []any, _ redisstore.Pin) (any, error) {
	return nil, p.waitCall(ctx)
}

func (p *blockingSlotPin) RangeByScore(ctx context.Context, _ string, _ int64, _ int) ([]string, error) {
	return nil, p.waitCall(ctx)
}

func (p *blockingSlotPin) Cmdable(ctx context.Context, key string) (redis.Cmdable, error) {
	if p.revocationPin != nil && strings.HasPrefix(key, "{auth}:revocation:") {
		return p.revocationPin.Cmdable(ctx, key)
	}
	return nil, p.waitCall(ctx)
}

func (p *blockingSlotPin) ScanSlot(ctx context.Context, _, _ string, _ int64) ([]string, error) {
	return nil, p.waitCall(ctx)
}

type failingAcceptListener struct {
	addr    net.Addr
	trigger chan struct{}
	err     error
	once    sync.Once
}

func newFailingAcceptListener(err error) *failingAcceptListener {
	return &failingAcceptListener{
		addr:    &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 41234},
		trigger: make(chan struct{}),
		err:     err,
	}
}

func (l *failingAcceptListener) Accept() (net.Conn, error) {
	<-l.trigger
	return nil, l.err
}

func (l *failingAcceptListener) Close() error {
	l.once.Do(func() { close(l.trigger) })
	return nil
}

func (l *failingAcceptListener) Addr() net.Addr {
	return l.addr
}

func (l *failingAcceptListener) fail() {
	l.once.Do(func() { close(l.trigger) })
}

func TestBackgroundWorkerGroupNormalDrainAndGuards(t *testing.T) {
	var nilGroup *backgroundWorkerGroup
	nilGroup.Go("ignored", func(context.Context) {})
	if err := nilGroup.Shutdown(context.Background()); err != nil {
		t.Fatalf("nilGroup.Shutdown() = %v; want nil", err)
	}

	group := newBackgroundWorkerGroup(context.Background())
	group.Go("nil-fn", nil)

	started := make(chan struct{}, 2)
	var exited atomic.Int32
	group.Go("alpha", func(ctx context.Context) {
		started <- struct{}{}
		<-ctx.Done()
		exited.Add(1)
	})
	group.Go("", func(ctx context.Context) {
		started <- struct{}{}
		<-ctx.Done()
		exited.Add(1)
	})

	for range 2 {
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("workers did not start")
		}
	}

	drain, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := group.Shutdown(drain); err != nil {
		t.Fatalf("Shutdown() = %v; want nil", err)
	}
	if got := exited.Load(); got != 2 {
		t.Fatalf("exited = %d; want 2", got)
	}
	// Repeated shutdown is idempotent.
	if err := group.Shutdown(context.Background()); err != nil {
		t.Fatalf("second Shutdown() = %v; want nil", err)
	}
	// Workers registered after Shutdown must be ignored and never started.
	var postShutdownCalled atomic.Bool
	group.Go("post-shutdown", func(context.Context) {
		postShutdownCalled.Store(true)
	})
	if err := group.Shutdown(context.Background()); err != nil {
		t.Fatalf("post-Go Shutdown() = %v; want nil", err)
	}
	if postShutdownCalled.Load() {
		t.Fatal("worker registered after Shutdown unexpectedly executed")
	}
}

func TestBackgroundWorkerGroupDrainTimeoutReportsActiveWorkersAndLogs(t *testing.T) {
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })

	group := newBackgroundWorkerGroup(context.Background())
	started := make(chan struct{}, 2)
	group.Go("zeta_worker", func(context.Context) {
		started <- struct{}{}
		<-release
	})
	group.Go("alpha_worker", func(context.Context) {
		started <- struct{}{}
		<-release
	})
	for range 2 {
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("stalled workers did not start")
		}
	}

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelError}))
	errListenerStopped := errors.New("listener stopped")

	drain, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	err := shutdownWorkerGroup(drain, group, logger, errListenerStopped)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("shutdownWorkerGroup err = %v; want DeadlineExceeded", err)
	}
	if !errors.Is(err, errListenerStopped) {
		t.Fatalf("shutdownWorkerGroup err = %v; want joined errListenerStopped", err)
	}
	if !strings.Contains(err.Error(), "alpha_worker, zeta_worker") {
		t.Fatalf("shutdownWorkerGroup err = %q; want sorted active workers", err.Error())
	}
	if !strings.Contains(logBuf.String(), "background worker shutdown failed") || !strings.Contains(logBuf.String(), "alpha_worker") {
		t.Fatalf("log output = %q; want worker timeout log with active workers", logBuf.String())
	}

	// Verify shutdownWithDrain also logs and joins the timeout error.
	logBuf.Reset()
	var runErr error
	group.shutdownWithDrain(context.Background(), 20*time.Millisecond, logger, &runErr)
	if !errors.Is(runErr, context.DeadlineExceeded) {
		t.Fatalf("shutdownWithDrain err = %v; want DeadlineExceeded", runErr)
	}
	if !strings.Contains(logBuf.String(), "zeta_worker") {
		t.Fatalf("shutdownWithDrain log = %q; want active worker name", logBuf.String())
	}
}

func TestRunPeriodicWorkerRespectsImmediateCancellationAndTicks(t *testing.T) {
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	var called atomic.Int32
	runPeriodicWorker(canceledCtx, time.Millisecond, func(context.Context) {
		called.Add(1)
	})
	if called.Load() != 0 {
		t.Fatalf("called = %d on pre-canceled context; want 0", called.Load())
	}

	ctx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		runPeriodicWorker(ctx, 2*time.Millisecond, func(context.Context) {
			if called.Add(1) >= 2 {
				stop()
			}
		})
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		stop()
		t.Fatal("runPeriodicWorker did not stop after cancellation")
	}
	if called.Load() < 2 {
		t.Fatalf("called = %d; want at least 2", called.Load())
	}

	// Verify a buffered tick never triggers an extra pass after ctx is canceled
	// during an overrunning ticked pass.
	for range 20 {
		overrunCtx, cancelOverrun := context.WithCancel(context.Background())
		var overrunCalls atomic.Int32
		runPeriodicWorker(overrunCtx, time.Millisecond, func(context.Context) {
			if overrunCalls.Add(1) == 2 {
				time.Sleep(5 * time.Millisecond)
				cancelOverrun()
			}
		})
		if got := overrunCalls.Load(); got != 2 {
			t.Fatalf("overrunCalls = %d after cancellation with buffered tick; want 2", got)
		}
	}
}

func buildTestMaintenanceHandlers(t *testing.T, pin redisstore.SlotClientProvider) planeHandlers {
	t.Helper()
	if bp, ok := pin.(*blockingSlotPin); ok && bp.revocationPin == nil {
		bp.revocationPin = newFakeServerRevocationPin(t)
	}
	setServingEnv(t)
	handlers, err := buildPlaneHandlersWithBootstrap(
		context.Background(),
		[]string{"control", "node"},
		os.Getenv("CHEF_CONTROL_CONFIG"),
		os.Getenv("CHEF_SCHEMA_DIR"),
		pin,
		nil,
		controlPlaneBootstrapOptions{},
		validTestContract(),
	)
	if err != nil {
		t.Fatalf("buildPlaneHandlers: %v", err)
	}
	t.Cleanup(handlers.Close)
	migration := &legacyWorkflowConcurrencyMigration{}
	migration.succeed(redisstore.JobConcurrencyMigrationReport{})
	handlers.controlMigration = migration
	handlers.controlMaintenanceInterval = 5 * time.Millisecond
	handlers.nodeReaperInterval = 5 * time.Millisecond
	return handlers
}

func TestServeDrainsMaintenanceWorkersBeforeReturnOnCancel(t *testing.T) {
	var valkeyClosed atomic.Bool
	pin := newBlockingSlotPin(&valkeyClosed, 2)
	handlers := buildTestMaintenanceHandlers(t, pin)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- serve(ctx, ln, serverConfig{
			planes:   []string{"control", "node"},
			level:    slog.LevelError,
			shutdown: time.Second,
			contract: validTestContract(),
			handlers: handlers,
		})
	}()

	select {
	case <-pin.entered:
	case <-time.After(2 * time.Second):
		cancel()
		t.Fatal("maintenance workers never entered Valkey pass")
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("serve() = %v; want nil", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("serve did not return after context cancellation")
	}

	valkeyClosed.Store(true)
	if got := pin.inFlight.Load(); got != 0 {
		t.Fatalf("in-flight maintenance calls after serve returned = %d; want 0", got)
	}
	if pin.racedClosed.Load() {
		t.Fatal("maintenance worker accessed Valkey after close")
	}
}

func TestServeDrainsMaintenanceWorkersBeforeReturnOnListenerError(t *testing.T) {
	var valkeyClosed atomic.Bool
	pin := newBlockingSlotPin(&valkeyClosed, 2)
	handlers := buildTestMaintenanceHandlers(t, pin)

	errInjected := errors.New("injected api listener failure")
	ln := newFailingAcceptListener(errInjected)

	// Parent context stays active to verify listener errors still cancel and drain workers.
	ctx := context.Background()
	done := make(chan error, 1)
	go func() {
		done <- serve(ctx, ln, serverConfig{
			planes:   []string{"control", "node"},
			level:    slog.LevelError,
			shutdown: time.Second,
			contract: validTestContract(),
			handlers: handlers,
		})
	}()

	select {
	case <-pin.entered:
	case <-time.After(2 * time.Second):
		ln.fail()
		t.Fatal("maintenance workers never entered Valkey pass")
	}

	ln.fail()
	select {
	case err := <-done:
		if !errors.Is(err, errInjected) {
			t.Fatalf("serve() = %v; want injected listener error", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("serve did not return after listener failure")
	}

	valkeyClosed.Store(true)
	if got := pin.inFlight.Load(); got != 0 {
		t.Fatalf("in-flight maintenance calls after listener error = %d; want 0", got)
	}
	if pin.racedClosed.Load() {
		t.Fatal("maintenance worker raced with Valkey close after listener error")
	}
}

func TestEarlyStartupFailureDrainsLegacyMigrationBeforeValkeyClose(t *testing.T) {
	controlCfg, err := loadControlPlaneFile(filepath.Join("..", "..", "configs", "control-plane.json"))
	if err != nil {
		t.Fatal(err)
	}
	var valkeyClosed atomic.Bool
	pin := newBlockingSlotPin(&valkeyClosed, 1)
	logger := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
	errStartup := errors.New("openServingListeners failed")

	runLike := func(ctx context.Context) (runErr error) {
		defer func() { valkeyClosed.Store(true) }()
		_, migrationWorkers := startLegacyMigrationWorker(ctx, controlCfg, pin, logger, nil)
		defer migrationWorkers.shutdownWithDrain(ctx, time.Second, logger, &runErr)

		select {
		case <-pin.entered:
		case <-time.After(2 * time.Second):
			return errors.New("migration worker did not start")
		}
		return errStartup
	}

	// Parent context remains active, simulating an early startup failure.
	err = runLike(context.Background())
	if !errors.Is(err, errStartup) {
		t.Fatalf("runLike() = %v; want errStartup", err)
	}
	if !valkeyClosed.Load() {
		t.Fatal("expected Valkey closer to execute on early startup failure")
	}
	if got := pin.inFlight.Load(); got != 0 {
		t.Fatalf("in-flight migration calls after return = %d; want 0", got)
	}
	if pin.racedClosed.Load() {
		t.Fatal("migration worker raced with Valkey close on early startup failure")
	}
}

func TestRunEarlyStartupErrorsDrainCleanly(t *testing.T) {
	t.Run("openServingListeners busy port", func(t *testing.T) {
		occupied, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = occupied.Close() }()

		setServingEnv(t)
		t.Setenv("CHEF_REDIS_TLS_ENABLED", "false")
		t.Setenv("CHEF_REDIS_ACL_USER", "")
		t.Setenv("CHEF_REDIS_ACL_PASSWORD", "")
		t.Setenv("CHEF_LOG_LEVEL", "error")
		t.Setenv("CHEF_HTTP_SHUTDOWN_TIMEOUT_MS", "2000")

		err = run(context.Background(), []string{"--planes=control", "--listen", occupied.Addr().String()})
		if err == nil || !strings.Contains(err.Error(), "listen") {
			t.Fatalf("run(occupied port) = %v; want listen error", err)
		}
	})

	t.Run("buildPlaneHandlersWithBootstrap missing OIDC", func(t *testing.T) {
		addr := freePort(t)
		setServingEnv(t)
		t.Setenv("CHEF_REDIS_TLS_ENABLED", "false")
		t.Setenv("CHEF_REDIS_ACL_USER", "")
		t.Setenv("CHEF_REDIS_ACL_PASSWORD", "")
		t.Setenv("CHEF_LOG_LEVEL", "error")
		t.Setenv("CHEF_HTTP_SHUTDOWN_TIMEOUT_MS", "2000")
		t.Setenv("CHEF_BOOTSTRAP_OIDC_ISSUER", "")
		t.Setenv("CHEF_BOOTSTRAP_OIDC_JWKS_URL", "")

		err := run(context.Background(), []string{"--planes=control", "--listen", addr})
		if err == nil || !strings.Contains(err.Error(), "CHEF_BOOTSTRAP_OIDC_ISSUER") {
			t.Fatalf("run(missing OIDC) = %v; want OIDC error", err)
		}
	})
}
