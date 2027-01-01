//go:build integration

// Package harness owns the real-process integration harness shared by control,
// node and telemetry acceptance tests. Keeping the process/container/JWT
// mechanics here prevents each milestone lane from growing a divergent copy.
package harness

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// ValkeyTestImage is the same pinned digest the A1.4 harness uses; here the
// container runs a single ephemeral node without any cluster or ACL setup.
const ValkeyTestImage = "valkey/valkey@sha256:3ab0eca823ebbf0fe352476ebac330ac9e5f14b592b9a954eab296d341e81b0e"

type ValkeyInstance struct {
	Endpoint  string
	Container testcontainers.Container
	proxy     *TCPProxy
}

type proxiedValkeyContainer struct {
	testcontainers.Container
	proxy *TCPProxy
}

func (c *proxiedValkeyContainer) Terminate(ctx context.Context, opts ...testcontainers.TerminateOption) error {
	if c.proxy != nil {
		c.proxy.Close()
	}
	return c.Container.Terminate(ctx, opts...)
}

func wrapValkeyWithProxy(c testcontainers.Container, endpoint string) (ValkeyInstance, error) {
	proxy, err := newTCPProxy(endpoint)
	if err != nil {
		termCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		errTerminate := c.Terminate(termCtx, testcontainers.StopTimeout(0))
		cancel()
		if errTerminate != nil {
			return ValkeyInstance{}, errors.Join(
				fmt.Errorf("start valkey tcp proxy: %w", err),
				fmt.Errorf("terminate valkey container after proxy failure: %w", errTerminate),
			)
		}
		return ValkeyInstance{}, fmt.Errorf("start valkey tcp proxy: %w", err)
	}
	return ValkeyInstance{
		Endpoint:  proxy.Addr(),
		Container: &proxiedValkeyContainer{Container: c, proxy: proxy},
		proxy:     proxy,
	}, nil
}

// StartValkey starts one throwaway Valkey node published loopback-only and
// returns its host endpoint. There is no service reuse: every test owns the
// full container lifecycle.
func StartValkey(t *testing.T) string {
	t.Helper()
	return StartValkeyInstance(t).Endpoint
}

// StartValkeyInstance starts one ephemeral Valkey node behind a stable loopback
// proxy so callers that invoke Restart keep a constant Endpoint even when
// Docker assigns a new ephemeral host port on container restart.
func StartValkeyInstance(t *testing.T) ValkeyInstance {
	t.Helper()
	instance, err := RunValkeyInstance(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	testcontainers.CleanupContainer(t, instance.Container, testcontainers.StopTimeout(0))
	return instance
}

// RunValkeyInstance starts one ephemeral Valkey node without binding its
// cleanup to a single test. Callers that reuse it across tests own termination;
// terminating the returned Container also closes its loopback proxy.
func RunValkeyInstance(ctx context.Context) (ValkeyInstance, error) {
	c, err := testcontainers.Run(ctx, ValkeyTestImage,
		testcontainers.WithEntrypoint("valkey-server"),
		testcontainers.WithCmd("--appendonly", "yes", "--appendfsync", "always"),
		testcontainers.WithExposedPorts(valkeyContainerPort),
		testcontainers.WithHostConfigModifier(applyValkeyLoopbackPortBinding),
		testcontainers.WithWaitStrategy(wait.ForListeningPort(valkeyContainerPort).WithStartupTimeout(60*time.Second)),
	)
	if err != nil {
		return ValkeyInstance{}, err
	}
	endpoint, err := resolveValkeyEndpointOrTerminate(ctx, c, valkeyContainerPort)
	if err != nil {
		return ValkeyInstance{}, err
	}
	return wrapValkeyWithProxy(c, endpoint)
}

func (v ValkeyInstance) Restart(t *testing.T) {
	t.Helper()
	if v.proxy != nil {
		v.proxy.Pause()
	}
	timeout := 5 * time.Second
	if err := v.Container.Stop(t.Context(), &timeout); err != nil {
		t.Fatalf("stop valkey: %v", err)
	}
	time.Sleep(500 * time.Millisecond)
	if err := v.Container.Start(t.Context()); err != nil {
		t.Fatalf("start valkey: %v", err)
	}
	deadline := TestDeadline(10 * time.Second)
	var endpoint string
	for {
		var err error
		endpoint, err = discoverValkeyEndpoint(t.Context(), v.Container, valkeyContainerPort)
		if err == nil {
			dialer := net.Dialer{Timeout: 200 * time.Millisecond}
			conn, dialErr := dialer.DialContext(t.Context(), "tcp", endpoint)
			if dialErr == nil {
				_ = conn.Close()
				break
			}
			err = dialErr
		}
		if clock.Now().After(deadline) {
			t.Fatalf("valkey did not listen after restart: %v", err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if v.proxy != nil {
		v.proxy.SetTarget(endpoint)
		v.proxy.Resume()
	}
}

// StartControl builds the real chef-server binary and runs it as a child
// process against the given Valkey endpoint and JWKS trust roots. The
// environment is scrubbed of inherited CHEF_/OTEL_ entries so no live
// credentials or operator configuration leak into the test process. It
// returns the base URL once the structured startup log reports the bound
// loopback address; there is no bind/free race because the kernel assigns
// the port while the process owns it.
func StartControl(t *testing.T, valkeyAddr, issuer, jwksURL, introspectionURL string) string {
	t.Helper()
	return StartControlPlanes(t, valkeyAddr, issuer, jwksURL, introspectionURL, "control")
}

func StartControlPlanes(t *testing.T, valkeyAddr, issuer, jwksURL, introspectionURL, planes string) string {
	t.Helper()
	return StartControlPlanesWithEnv(t, valkeyAddr, issuer, jwksURL, introspectionURL, planes, nil)
}

// ActivateDrainedJobConcurrencyIdentityCutover marks a fresh test store as
// drained for the exact repository-ID workflow-concurrency cutover. Use this
// only before seeding any occupancy; these disposable containers have no
// pre-identity legacy keys, so activation is exact fixture evidence rather
// than a production bypass.
func ActivateDrainedJobConcurrencyIdentityCutover(t *testing.T, valkeyAddr string) {
	t.Helper()
	client := redis.NewClient(&redis.Options{Addr: valkeyAddr})
	defer func() { _ = client.Close() }()
	base, err := redisstore.TenantKey("ctl-job")
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Set(t.Context(), base+":conc-id-activated", "1", 0).Err(); err != nil {
		t.Fatalf("activate drained workflow concurrency identity cutover: %v", err)
	}
}

// StartControlPlanesWithEnv is StartControlPlanes with explicit test-local
// CHEF_BOOTSTRAP/offline-contract overrides. The harness still scrubs inherited
// operator configuration; only these deliberate test values are added back.
func StartControlPlanesWithEnv(t *testing.T, valkeyAddr, issuer, jwksURL, introspectionURL, planes string, extraEnv map[string]string) string {
	t.Helper()
	root := repoRoot(t)
	bin := buildGoBinary(t, "chef-server", "./cmd/chef-server")

	logFile, err := os.Create(filepath.Join(t.TempDir(), "chef-server.log"))
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), bin, "--planes="+planes, "--listen=127.0.0.1:0", "--log-level=info") //nolint:gosec // integration test harness launches test binary
	cmd.Dir = root
	cmd.Env = controlProcessEnv(valkeyAddr, issuer, jwksURL, introspectionURL, extraEnv)
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	// Ask for a graceful stop first: SIGTERM instead of the default Kill, and
	// never wait longer than WaitDelay for the process to exit after cancel.
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = 3 * time.Second
	if err := cmd.Start(); err != nil {
		if closeErr := logFile.Close(); closeErr != nil {
			t.Error(closeErr)
		}
		t.Fatal(err)
	}
	// Exactly one consumer waits on the process; closing stopped is the single
	// synchronization point for both startup polling and cleanup.
	var waitErr error
	stopped := make(chan struct{})
	go func() {
		waitErr = cmd.Wait()
		close(stopped)
	}()
	t.Cleanup(func() {
		if t.Failed() {
			if data, err := os.ReadFile(logFile.Name()); err == nil {
				t.Logf("chef-server log:\n%s", data)
			}
		}
	})
	t.Cleanup(func() {
		select {
		case <-stopped:
		case <-time.After(ScaledTimeout(10 * time.Second)):
			t.Error("chef-server cleanup did not finish in time")
		}
		if err := logFile.Close(); err != nil {
			t.Errorf("close chef-server log: %v", err)
		}
	})
	base := AwaitControl(t, logFile.Name(), stopped, func() error { return waitErr })
	awaitControlReady(t, base, logFile.Name(), stopped, func() error { return waitErr })
	return base
}

// awaitControlReady keeps the harness contract aligned with production plane
// readiness: startup migrations and recovery can close mutating planes after
// the listening socket exists, so callers receive a base URL only once the
// process reports ready instead of racing the fail-closed boundary.
func awaitControlReady(t *testing.T, base, logPath string, stopped <-chan struct{}, earlyExit func() error) {
	t.Helper()
	client := &http.Client{Timeout: ScaledTimeout(3 * time.Second)}
	deadline := TestDeadline(15 * time.Second)
	last := "no readiness response yet"
	for {
		select {
		case <-stopped:
			data, _ := os.ReadFile(logPath) //nolint:gosec // test harness reads test fixture or log file
			t.Fatalf("chef-server exited before readiness: %v\n%s", earlyExit(), data)
		default:
		}
		req, reqErr := http.NewRequestWithContext(t.Context(), http.MethodGet, base+"/readyz", nil)
		var res *http.Response
		err := reqErr
		if err == nil {
			res, err = client.Do(req)
		}
		if err == nil {
			body, readErr := io.ReadAll(io.LimitReader(res.Body, 4096))
			_ = res.Body.Close()
			if res.StatusCode == http.StatusOK {
				return
			}
			last = fmt.Sprintf("status=%d body=%s read_err=%v", res.StatusCode, body, readErr)
		} else {
			last = err.Error()
		}
		if clock.Now().After(deadline) {
			data, _ := os.ReadFile(logPath) //nolint:gosec // test harness reads test fixture or log file
			t.Fatalf("chef-server did not become ready: %s\n%s", last, data)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

const (
	// TestIntrospectClientID is the confidential OAuth client ID passed to
	// chef-server in integration tests when introspection is configured.
	TestIntrospectClientID = "slo-integration+client"
	// TestIntrospectClientSecret is the confidential OAuth client secret passed
	// to chef-server in integration tests when introspection is configured.
	TestIntrospectClientSecret = "slo%test:secret+value"
)

func controlProcessEnv(valkeyAddr, issuer, jwksURL, introspectionURL string, extraEnv map[string]string) []string {
	env := make([]string, 0)
	for _, entry := range os.Environ() {
		if strings.HasPrefix(entry, "CHEF_") || strings.HasPrefix(entry, "OTEL_") {
			continue
		}
		env = append(env, entry)
	}
	defaults := map[string]string{
		"CHEF_REDIS_ADDR":                 valkeyAddr,
		"CHEF_REDIS_READINESS_TIMEOUT_MS": "1500",
		"CHEF_BOOTSTRAP_OIDC_ISSUER":      issuer,
		"CHEF_BOOTSTRAP_OIDC_JWKS_URL":    jwksURL,
		"CHEF_AUTH_INTROSPECT_URL":        introspectionURL,
	}
	if introspectionURL != "" {
		defaults["CHEF_AUTH_INTROSPECT_CLIENT_ID"] = TestIntrospectClientID
		defaults["CHEF_AUTH_INTROSPECT_CLIENT_SECRET"] = TestIntrospectClientSecret
	}
	for key, value := range defaults {
		if _, overridden := extraEnv[key]; !overridden {
			env = append(env, key+"="+value)
		}
	}
	for key, value := range extraEnv {
		env = append(env, key+"="+value)
	}
	return env
}

// AwaitControl polls the process log for the structured listening record,
// bounded to 15 seconds, exiting early when the process dies first.
func AwaitControl(t *testing.T, logPath string, stopped <-chan struct{}, earlyExit func() error) string {
	t.Helper()
	timeout := ScaledTimeout(15 * time.Second)
	deadline := clock.Now().Add(timeout)
	for {
		select {
		case <-stopped:
			data, _ := os.ReadFile(logPath) //nolint:gosec // test harness reads test fixture or log file
			t.Fatalf("chef-server exited during startup: %v\n%s", earlyExit(), data)
		default:
		}
		if clock.Now().After(deadline) {
			data, _ := os.ReadFile(logPath) //nolint:gosec // test harness reads test fixture or log file
			t.Fatalf("chef-server did not report listening within %s\n%s", timeout, data)
		}
		if data, err := os.ReadFile(logPath); err == nil { //nolint:gosec // test harness reads test fixture or log file
			if addr := ListeningAddr(data); addr != "" {
				host, port, err := net.SplitHostPort(addr)
				if err != nil {
					t.Fatalf("listening addr %q: %v", addr, err)
				}
				if host != "127.0.0.1" || port == "0" || port == "" {
					t.Fatalf("listening addr %q is not a bound loopback endpoint", addr)
				}
				return "http://" + addr
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
}

// ListeningAddr extracts the bound address from the one structured startup
// record, ignoring everything else the process logs.
func ListeningAddr(log []byte) string {
	for line := range strings.SplitSeq(string(log), "\n") {
		var record struct {
			Msg  string `json:"msg"`
			Addr string `json:"addr"`
		}
		if json.Unmarshal([]byte(line), &record) != nil || record.Msg != "chef-server listening" {
			continue
		}
		return record.Addr
	}
	return ""
}

func BuildRunner(t *testing.T) string {
	t.Helper()
	return buildGoBinary(t, "chef-runner", "./cmd/chef-runner")
}

func BuildCLI(t *testing.T) string {
	t.Helper()
	return buildGoBinary(t, "chef-cli", "./cmd/chef-cli")
}

func BuildBridge(t *testing.T) string {
	t.Helper()
	return buildGoBinary(t, "chef-bridge", "./cmd/chef-bridge")
}
