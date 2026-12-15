// Package valkeytest provides a shared local Valkey harness and thin RESP2
// fault-injection proxy for unit tests.
package valkeytest

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/redis/go-redis/v9"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

const (
	// valkeyTestImage matches the pinned digest used by tests/integration/harness.
	valkeyTestImage = "valkey/valkey@sha256:3ab0eca823ebbf0fe352476ebac330ac9e5f14b592b9a954eab296d341e81b0e"
	numDatabases    = 64
)

type sharedBackend struct {
	addr    string
	cleanup func()

	mu   sync.Mutex
	free []int
}

var (
	backendMu sync.Mutex
	backend   *sharedBackend
)

// Main runs m and shuts down the shared Valkey backend before exiting.
func Main(m *testing.M) {
	code := m.Run()
	Shutdown()
	os.Exit(code)
}

// Shutdown terminates the shared Valkey backend if one was started.
func Shutdown() {
	backendMu.Lock()
	b := backend
	backend = nil
	backendMu.Unlock()
	if b != nil && b.cleanup != nil {
		b.cleanup()
	}
}

func getBackend() (*sharedBackend, error) {
	backendMu.Lock()
	defer backendMu.Unlock()
	if backend != nil {
		return backend, nil
	}
	addr, cleanup, err := startBackend()
	if err != nil {
		return nil, err
	}
	free := make([]int, numDatabases)
	for i := range numDatabases {
		free[i] = i
	}
	backend = &sharedBackend{
		addr:    addr,
		cleanup: cleanup,
		free:    free,
	}
	return backend, nil
}

func (b *sharedBackend) acquireDB() (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.free) == 0 {
		return 0, fmt.Errorf("valkeytest: exhausted %d isolated databases", numDatabases)
	}
	db := b.free[0]
	b.free = b.free[1:]
	return db, nil
}

func (b *sharedBackend) releaseDB(db int) {
	b.mu.Lock()
	b.free = append(b.free, db)
	b.mu.Unlock()
}

func findBinary() string {
	if bin := os.Getenv("CHEF_TEST_VALKEY_BIN"); bin != "" {
		return bin
	}
	for _, name := range []string{"valkey-server", "redis-server"} {
		if p, err := exec.LookPath(name); err == nil {
			return p
		}
	}
	return ""
}

func startBackend() (string, func(), error) {
	if bin := findBinary(); bin != "" {
		return startSubprocess(bin)
	}
	return startContainer()
}

func pickPort() (int, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port, nil
}

func startSubprocess(bin string) (string, func(), error) {
	port, err := pickPort()
	if err != nil {
		return "", nil, fmt.Errorf("valkeytest: pick port: %w", err)
	}
	dir, err := os.MkdirTemp("", "valkeytest-*")
	if err != nil {
		return "", nil, fmt.Errorf("valkeytest: temp dir: %w", err)
	}
	portStr := strconv.Itoa(port)
	cmd := exec.Command(bin,
		"--port", portStr,
		"--bind", "127.0.0.1",
		"--databases", strconv.Itoa(numDatabases),
		"--save", "",
		"--appendonly", "yes",
		"--appendfsync", "always",
		"--dir", dir,
		"--daemonize", "no",
		"--enable-debug-command", "no",
		"--loglevel", "warning",
	)
	if err := cmd.Start(); err != nil {
		_ = os.RemoveAll(dir)
		return "", nil, fmt.Errorf("valkeytest: start %s: %w", bin, err)
	}
	addr := net.JoinHostPort("127.0.0.1", portStr)
	cleanup := func() {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
		_ = os.RemoveAll(dir)
	}
	if err := waitReady(addr, 15*time.Second); err != nil {
		cleanup()
		return "", nil, err
	}
	return addr, cleanup, nil
}

func startContainer() (string, func(), error) {
	const port = "6379/tcp"
	hostPortInt, err := pickPort()
	if err != nil {
		return "", nil, fmt.Errorf("valkeytest: pick container port: %w", err)
	}
	hostPort := strconv.Itoa(hostPortInt)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	c, err := testcontainers.Run(ctx, valkeyTestImage,
		testcontainers.WithEntrypoint("valkey-server"),
		testcontainers.WithCmd(
			"--databases", strconv.Itoa(numDatabases),
			"--save", "",
			"--appendonly", "yes",
			"--appendfsync", "always",
			"--enable-debug-command", "no",
			"--loglevel", "warning",
		),
		testcontainers.WithExposedPorts(port),
		testcontainers.WithHostConfigModifier(func(cfg *container.HostConfig) {
			cfg.PortBindings = network.PortMap{
				network.MustParsePort(port): {{HostIP: netip.MustParseAddr("127.0.0.1"), HostPort: hostPort}},
			}
		}),
		testcontainers.WithWaitStrategy(wait.ForListeningPort(port).WithStartupTimeout(60*time.Second)),
	)
	if err != nil {
		return "", nil, fmt.Errorf("valkeytest: neither valkey-server/redis-server nor Docker is available: %w", err)
	}
	addr := net.JoinHostPort("127.0.0.1", hostPort)
	cleanup := func() {
		tctx, tcancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer tcancel()
		_ = c.Terminate(tctx)
	}
	if err := waitReady(addr, 15*time.Second); err != nil {
		cleanup()
		return "", nil, err
	}
	return addr, cleanup, nil
}

func waitReady(addr string, timeout time.Duration) error {
	client := redis.NewClient(&redis.Options{Addr: addr})
	defer func() { _ = client.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	for {
		if err := client.Ping(ctx).Err(); err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return errors.New("valkeytest: server did not become ready before timeout")
		case <-time.After(25 * time.Millisecond):
		}
	}
}

// Start leases an isolated Valkey database from the shared test backend,
// flushes it, and starts a thin RESP2 proxy in front of it. The proxy and
// database lease are automatically cleaned up when t completes.
func Start(t *testing.T) *Server {
	t.Helper()
	b, err := getBackend()
	if err != nil {
		t.Fatalf("valkeytest: start backend: %v", err)
	}
	db, err := b.acquireDB()
	if err != nil {
		t.Fatalf("valkeytest: %v", err)
	}
	direct := redis.NewClient(&redis.Options{
		Addr:     b.addr,
		DB:       db,
		Protocol: 2,
	})
	if err := direct.FlushDB(context.Background()).Err(); err != nil {
		_ = direct.Close()
		b.releaseDB(db)
		t.Fatalf("valkeytest: flush db %d: %v", db, err)
	}
	srv, err := newProxyServer(b.addr, db, direct)
	if err != nil {
		_ = direct.Close()
		b.releaseDB(db)
		t.Fatalf("valkeytest: start proxy: %v", err)
	}
	t.Cleanup(func() {
		srv.close()
		_ = direct.FlushDB(context.Background()).Err()
		_ = direct.Close()
		b.releaseDB(db)
	})
	return srv
}
