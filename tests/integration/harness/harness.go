//go:build integration

// Package harness owns the real-process integration harness shared by control,
// node and telemetry acceptance tests. Keeping the process/container/JWT
// mechanics here prevents each milestone lane from growing a divergent copy.
package harness

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lestrrat-go/jwx/v4/jwa"
	"github.com/lestrrat-go/jwx/v4/jwk"
	"github.com/lestrrat-go/jwx/v4/jws"
	"github.com/lestrrat-go/jwx/v4/jwt"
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
	testcontainers.CleanupContainer(t, instance.Container)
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
	deadline := time.Now().Add(10 * time.Second)
	var endpoint string
	for {
		var err error
		endpoint, err = discoverValkeyEndpoint(t.Context(), v.Container, valkeyContainerPort)
		if err == nil {
			conn, dialErr := net.DialTimeout("tcp", endpoint, 200*time.Millisecond)
			if dialErr == nil {
				_ = conn.Close()
				break
			}
			err = dialErr
		}
		if time.Now().After(deadline) {
			t.Fatalf("valkey did not listen after restart: %v", err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if v.proxy != nil {
		v.proxy.SetTarget(endpoint)
		v.proxy.Resume()
	}
}

// StartJWKS serves a one-key Ed25519 JWKS document over httptest and records
// whether the fetching client used the required chefgroep-exec-server
// User-Agent. Keys are ephemeral test material, never credentials.
func StartJWKS(t *testing.T) (*httptest.Server, ed25519.PrivateKey, *atomic.Bool) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	jwkKey, err := jwk.Import[jwk.Key](pub)
	if err != nil {
		t.Fatal(err)
	}
	if err := jwkKey.Set(jwk.KeyIDKey, "a25-ed25519"); err != nil {
		t.Fatal(err)
	}
	if err := jwkKey.Set(jwk.AlgorithmKey, jwa.EdDSA()); err != nil {
		t.Fatal(err)
	}
	set := jwk.NewSet()
	if err := set.AddKey(jwkKey); err != nil {
		t.Fatal(err)
	}
	document, err := json.Marshal(set)
	if err != nil {
		t.Fatal(err)
	}
	correctUA := &atomic.Bool{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/jwks.json" {
			http.NotFound(w, r)
			return
		}
		correctUA.Store(strings.HasPrefix(r.UserAgent(), "chefgroep-exec-server/"))
		w.Header().Set("Content-Type", "application/json")
		if _, err := w.Write(document); err != nil {
			t.Errorf("write JWKS: %v", err)
		}
	}))
	t.Cleanup(srv.Close)
	return srv, priv, correctUA
}

// ControlToken mints a short-lived EdDSA operator token for the local JWKS
// branch, mirroring the claim shape the unit tests in cmd/chef-server use.
func ControlToken(t *testing.T, key ed25519.PrivateKey, issuer, scope string) string {
	t.Helper()
	return ScopedToken(t, key, issuer, "a25-operator", scope)
}

func ScopedToken(t *testing.T, key ed25519.PrivateKey, issuer, subject, scope string) string {
	t.Helper()
	now := time.Now()
	token, err := jwt.NewBuilder().
		Subject(subject).
		Issuer(issuer).
		Audience([]string{"chefgroep-orchestrator"}).
		IssuedAt(now).
		Expiration(now.Add(5*time.Minute)).
		Claim("scope", scope).
		Build()
	if err != nil {
		t.Fatal(err)
	}
	headers := jws.NewHeaders()
	if err := headers.Set("kid", "a25-ed25519"); err != nil {
		t.Fatal(err)
	}
	signed, err := jwt.Sign(token, jwt.WithKey(jwa.EdDSA(), key, jws.WithProtectedHeaders(headers)))
	if err != nil {
		t.Fatal(err)
	}
	return string(signed)
}

// request performs one bounded HTTP call against the process under test and
// returns status, a body bounded to 1MiB and the full response headers.
func Request(t *testing.T, method, url, bearer, payload string, headers http.Header) (int, []byte, http.Header) {
	t.Helper()
	return RequestContext(t.Context(), t, method, url, bearer, payload, headers)
}

// RequestContext also honors the caller's overall deadline, such as a poll budget.
func RequestContext(ctx context.Context, t *testing.T, method, url, bearer, payload string, headers http.Header) (int, []byte, http.Header) {
	t.Helper()
	client := &http.Client{Timeout: 15 * time.Second}
	var body io.Reader
	if payload != "" {
		body = strings.NewReader(payload)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, body)
	if err != nil {
		t.Fatal(err)
	}
	if headers != nil {
		req.Header = headers.Clone()
	}
	if payload != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		t.Fatalf("read %s body: %v", url, err)
	}
	return resp.StatusCode, data, resp.Header
}

// HTTPGet performs one bounded GET without extra headers and additionally
// parses the media type and bearer challenge the read-only assertions need.
func HTTPGet(t *testing.T, url, bearer string) (int, []byte, string, string) {
	t.Helper()
	status, body, headers := Request(t, http.MethodGet, url, bearer, "", nil)
	mediaType := ""
	if ct := headers.Get("Content-Type"); ct != "" {
		var err error
		mediaType, _, err = mime.ParseMediaType(ct)
		if err != nil {
			t.Fatalf("parse content type %q: %v", ct, err)
		}
	}
	return status, body, mediaType, headers.Get("WWW-Authenticate")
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

func repoRoot(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("harness source path unavailable")
	}
	root, err := filepath.Abs(filepath.Join(filepath.Dir(file), "../../.."))
	if err != nil {
		t.Fatal(err)
	}
	return root
}

type cachedGoBinary struct {
	once sync.Once
	data []byte
	err  error
}

var goBinaryBuilds sync.Map

func buildGoBinary(t *testing.T, name, pkg string) string {
	t.Helper()
	root := repoRoot(t)
	cached, _ := goBinaryBuilds.LoadOrStore(root+" "+pkg, &cachedGoBinary{})
	build := cached.(*cachedGoBinary)
	build.once.Do(func() {
		tmp, err := os.MkdirTemp("", "slo-go-build-*")
		if err != nil {
			build.err = err
			return
		}
		defer func() { _ = os.RemoveAll(tmp) }()
		out := filepath.Join(tmp, name)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
		defer cancel()
		cmd := exec.CommandContext(ctx, "go", "build", "-o", out, pkg)
		cmd.Dir = root
		output, err := cmd.CombinedOutput()
		if err != nil {
			build.err = fmt.Errorf("build %s: %w\n%s", pkg, err, output)
			return
		}
		build.data, err = os.ReadFile(out)
		if err != nil {
			build.err = fmt.Errorf("read built %s: %w", pkg, err)
		}
	})
	if build.err != nil {
		t.Fatal(build.err)
	}
	bin := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(bin, build.data, 0o755); err != nil {
		t.Fatalf("write cached %s: %v", pkg, err)
	}
	return bin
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
	cmd := exec.CommandContext(t.Context(), bin, "--planes="+planes, "--listen=127.0.0.1:0", "--log-level=info")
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
		case <-time.After(10 * time.Second):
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
	client := &http.Client{Timeout: 500 * time.Millisecond}
	deadline := time.Now().Add(10 * time.Second)
	last := "no readiness response yet"
	for {
		select {
		case <-stopped:
			data, _ := os.ReadFile(logPath)
			t.Fatalf("chef-server exited before readiness: %v\n%s", earlyExit(), data)
		default:
		}
		res, err := client.Get(base + "/readyz")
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
		if time.Now().After(deadline) {
			data, _ := os.ReadFile(logPath)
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
	deadline := time.Now().Add(15 * time.Second)
	for {
		select {
		case <-stopped:
			data, _ := os.ReadFile(logPath)
			t.Fatalf("chef-server exited during startup: %v\n%s", earlyExit(), data)
		default:
		}
		if time.Now().After(deadline) {
			data, _ := os.ReadFile(logPath)
			t.Fatalf("chef-server did not report listening within 15s\n%s", data)
		}
		if data, err := os.ReadFile(logPath); err == nil {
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
	for _, line := range strings.Split(string(log), "\n") {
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

// TCPProxy is a deliberately small controllable loopback proxy for failover
// and offline-recovery evidence. Pause closes live connections and refuses new
// ones at the proxy boundary; Resume accepts and forwards again on the same
// loopback port.
type TCPProxy struct {
	listener net.Listener
	mu       sync.Mutex
	target   string
	conns    map[net.Conn]struct{}
	paused   bool
	closed   bool
	gen      uint64
	dial     func(target string) (net.Conn, error)
}

func newTCPProxy(target string) (*TCPProxy, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	proxy := &TCPProxy{
		listener: ln,
		target:   target,
		conns:    map[net.Conn]struct{}{},
		dial: func(addr string) (net.Conn, error) {
			return net.DialTimeout("tcp", addr, 2*time.Second)
		},
	}
	go proxy.acceptLoop()
	return proxy, nil
}

func StartTCPProxy(t *testing.T, target string) *TCPProxy {
	t.Helper()
	proxy, err := newTCPProxy(target)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(proxy.Close)
	return proxy
}

func (p *TCPProxy) Addr() string { return p.listener.Addr().String() }

func (p *TCPProxy) URL() string { return "http://" + p.Addr() }

func (p *TCPProxy) SetTarget(target string) {
	p.mu.Lock()
	p.target = target
	p.gen++
	p.mu.Unlock()
}

func (p *TCPProxy) Pause() {
	p.mu.Lock()
	p.paused = true
	p.gen++
	conns := p.drainConnsLocked()
	p.mu.Unlock()
	closeConns(conns)
}

func (p *TCPProxy) Resume() {
	p.mu.Lock()
	p.paused = false
	p.mu.Unlock()
}

func (p *TCPProxy) Close() {
	_ = p.listener.Close()
	p.mu.Lock()
	p.closed = true
	p.gen++
	conns := p.drainConnsLocked()
	p.mu.Unlock()
	closeConns(conns)
}

func (p *TCPProxy) drainConnsLocked() []net.Conn {
	conns := make([]net.Conn, 0, len(p.conns))
	for conn := range p.conns {
		conns = append(conns, conn)
		delete(p.conns, conn)
	}
	return conns
}

func closeConns(conns []net.Conn) {
	for _, conn := range conns {
		_ = conn.Close()
	}
}

func (p *TCPProxy) untrack(conn net.Conn) {
	p.mu.Lock()
	delete(p.conns, conn)
	p.mu.Unlock()
}

func (p *TCPProxy) acceptLoop() {
	for {
		client, err := p.listener.Accept()
		if err != nil {
			return
		}
		p.mu.Lock()
		if p.paused || p.closed {
			p.mu.Unlock()
			_ = client.Close()
			continue
		}
		target := p.target
		gen := p.gen
		p.conns[client] = struct{}{}
		p.mu.Unlock()

		upstream, err := p.dial(target)
		if err != nil {
			p.untrack(client)
			_ = client.Close()
			continue
		}

		p.mu.Lock()
		if p.paused || p.closed || p.gen != gen {
			delete(p.conns, client)
			p.mu.Unlock()
			_ = upstream.Close()
			_ = client.Close()
			continue
		}
		p.conns[upstream] = struct{}{}
		p.mu.Unlock()

		go proxyCopy(client, upstream, p)
		go proxyCopy(upstream, client, p)
	}
}

func proxyCopy(dst, src net.Conn, owner *TCPProxy) {
	_, _ = io.Copy(dst, src)
	_ = dst.Close()
	_ = src.Close()
	owner.untrack(dst)
	owner.untrack(src)
}
