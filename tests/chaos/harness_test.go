//go:build chaos

package chaos

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/netip"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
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
	"github.com/moby/moby/api/types/container"
	mobynetwork "github.com/moby/moby/api/types/network"
	mobyclient "github.com/moby/moby/client"
	"github.com/redis/go-redis/v9"
	"github.com/testcontainers/testcontainers-go"
	tcnetwork "github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime"
)

const (
	valkeyImage    = "valkey/valkey@sha256:3ab0eca823ebbf0fe352476ebac330ac9e5f14b592b9a954eab296d341e81b0e"
	loopbackHostIP = "127.0.0.1"

	chaosOIDCIssuer   = "https://auth.chefgroep.test"
	chaosControlAud   = "https://exec-control.chefgroep.online"
	chaosNodeAud      = "https://exec-node.chefgroep.online"
	chaosTelemetryAud = "https://exec-telemetry.chefgroep.online"
)

// stepClock is a deterministic thread-safe domain.Clock for chaos scenarios.
type stepClock struct {
	mu  sync.Mutex
	now time.Time
}

func newStepClock(start time.Time) *stepClock {
	return &stepClock{now: start.UTC()}
}

func (c *stepClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *stepClock) Advance(d time.Duration) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	return c.now
}

func (c *stepClock) Set(ts time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = ts.UTC()
}

// requireDocker verifies that a local Docker daemon is reachable. On Docker-less
// hosts in Phase 1 (unless CHEF_CHAOS_REQUIRE_DOCKER=1), tests skip cleanly.
func requireDocker(t *testing.T) {
	t.Helper()
	cli, err := mobyclient.New(mobyclient.FromEnv)
	if err != nil {
		if os.Getenv("CHEF_CHAOS_REQUIRE_DOCKER") == "1" {
			t.Fatalf("docker client init failed: %v", err)
		}
		t.Skipf("docker unavailable for chaos testcontainers: %v", err)
	}
	defer func() { _ = cli.Close() }()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if _, err := cli.Ping(ctx, mobyclient.PingOptions{}); err != nil {
		if os.Getenv("CHEF_CHAOS_REQUIRE_DOCKER") == "1" {
			t.Fatalf("docker daemon ping failed: %v", err)
		}
		t.Skipf("docker daemon unreachable for chaos testcontainers: %v", err)
	}
}

func publishOnLoopback(ports ...string) testcontainers.CustomizeRequestOption {
	return testcontainers.WithHostConfigModifier(func(hc *container.HostConfig) {
		bindings := make(mobynetwork.PortMap, len(ports))
		for _, port := range ports {
			bindings[mobynetwork.MustParsePort(port)] = []mobynetwork.PortBinding{
				{HostIP: netip.MustParseAddr(loopbackHostIP), HostPort: "0"},
			}
		}
		hc.PortBindings = bindings
	})
}

func createPrivateNetwork(t *testing.T) *testcontainers.DockerNetwork {
	t.Helper()
	nw, err := tcnetwork.New(t.Context())
	if err != nil {
		t.Fatalf("create docker network: %v", err)
	}
	testcontainers.CleanupNetwork(t, nw)
	return nw
}

func isLoopbackHost(host string) bool {
	if host == "localhost" {
		return true
	}
	ip, err := netip.ParseAddr(host)
	return err == nil && ip.IsLoopback()
}

func mappedLoopbackAddr(t *testing.T, ctr testcontainers.Container, port string) string {
	t.Helper()
	host, err := ctr.Host(t.Context())
	if err != nil {
		t.Fatalf("container host: %v", err)
	}
	if !isLoopbackHost(host) {
		t.Fatalf("unsupported non-local Docker daemon host %q: chaos ports are bound to %s only", host, loopbackHostIP)
	}
	mapped, err := ctr.MappedPort(t.Context(), port)
	if err != nil {
		t.Fatalf("mapped port %q: %v", port, err)
	}
	return net.JoinHostPort(host, mapped.Port())
}

// primaryReplicaFixture manages a 2-container Valkey primary+replica pair on a
// private Docker network with AOF appendfsync always and loopback-only ports.
type primaryReplicaFixture struct {
	network       *testcontainers.DockerNetwork
	primaryCtr    testcontainers.Container
	replicaCtr    testcontainers.Container
	primaryAddr   string
	replicaAddr   string
	primaryClient *redis.Client
	replicaClient *redis.Client
}

func startPrimaryReplica(t *testing.T) *primaryReplicaFixture {
	t.Helper()
	nw := createPrivateNetwork(t)

	primaryCtr, err := testcontainers.Run(t.Context(), valkeyImage,
		tcnetwork.WithNetwork([]string{"valkey-primary"}, nw),
		testcontainers.WithExposedPorts("6379/tcp"),
		publishOnLoopback("6379/tcp"),
		testcontainers.WithEntrypoint("valkey-server"),
		testcontainers.WithCmd(
			"--appendonly", "yes",
			"--appendfsync", "always",
			"--save", "",
			"--protected-mode", "no",
		),
		testcontainers.WithWaitStrategy(
			wait.ForLog("Ready to accept connections").WithStartupTimeout(90*time.Second),
		),
	)
	testcontainers.CleanupContainer(t, primaryCtr)
	if err != nil {
		t.Fatalf("start primary valkey: %v", err)
	}

	replicaCtr, err := testcontainers.Run(t.Context(), valkeyImage,
		tcnetwork.WithNetwork([]string{"valkey-replica"}, nw),
		testcontainers.WithExposedPorts("6379/tcp"),
		publishOnLoopback("6379/tcp"),
		testcontainers.WithEntrypoint("valkey-server"),
		testcontainers.WithCmd(
			"--appendonly", "yes",
			"--appendfsync", "always",
			"--save", "",
			"--protected-mode", "no",
			"--replicaof", "valkey-primary", "6379",
		),
		testcontainers.WithWaitStrategy(
			wait.ForLog("Ready to accept connections").WithStartupTimeout(90*time.Second),
		),
	)
	testcontainers.CleanupContainer(t, replicaCtr)
	if err != nil {
		t.Fatalf("start replica valkey: %v", err)
	}

	pAddr := mappedLoopbackAddr(t, primaryCtr, "6379/tcp")
	rAddr := mappedLoopbackAddr(t, replicaCtr, "6379/tcp")
	pCli := redis.NewClient(&redis.Options{Addr: pAddr})
	t.Cleanup(func() { _ = pCli.Close() })
	rCli := redis.NewClient(&redis.Options{Addr: rAddr})
	t.Cleanup(func() { _ = rCli.Close() })

	waitForReplicationSync(t, rCli)

	return &primaryReplicaFixture{
		network:       nw,
		primaryCtr:    primaryCtr,
		replicaCtr:    replicaCtr,
		primaryAddr:   pAddr,
		replicaAddr:   rAddr,
		primaryClient: pCli,
		replicaClient: rCli,
	}
}

func waitForReplicationSync(t *testing.T, replica *redis.Client) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		info, err := replica.Info(t.Context(), "replication").Result()
		if err == nil && strings.Contains(info, "master_link_status:up") {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("replica did not sync with primary (master_link_status:up not observed)")
}

func (f *primaryReplicaFixture) killPrimary(t *testing.T) {
	t.Helper()
	if err := f.primaryCtr.Terminate(t.Context()); err != nil {
		t.Fatalf("terminate primary container: %v", err)
	}
}

func (f *primaryReplicaFixture) promoteReplica(t *testing.T) {
	t.Helper()
	if err := f.replicaClient.Do(t.Context(), "REPLICAOF", "NO", "ONE").Err(); err != nil {
		t.Fatalf("REPLICAOF NO ONE: %v", err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		role, err := f.replicaClient.Do(t.Context(), "ROLE").Slice()
		if err == nil && len(role) > 0 && fmt.Sprint(role[0]) == "master" {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("promoted replica did not report ROLE master")
}

// valkeyCluster3x3 manages a 3-master + 3-replica Valkey Cluster on a private
// Docker network with loopback-only host bindings and AOF appendfsync always.
type valkeyCluster3x3 struct {
	ctr       testcontainers.Container
	nodeAddrs map[string]string // in-container "127.0.0.1:700x" -> host "127.0.0.1:<port>"
	client    *redis.ClusterClient
}

func startValkeyCluster3x3(t *testing.T) *valkeyCluster3x3 {
	t.Helper()
	const startScript = `
set -eu
for port in 7000 7001 7002 7003 7004 7005; do
  mkdir -p "/tmp/valkey-$port"
  valkey-server --port "$port" --dir "/tmp/valkey-$port" \
    --pidfile "/tmp/valkey-$port/valkey.pid" \
    --cluster-enabled yes --cluster-node-timeout 2000 \
    --save '' --appendonly yes --appendfsync always \
    --protected-mode no --daemonize yes
  for attempt in $(seq 1 20); do
    if valkey-cli -e -p "$port" PING 2>/dev/null | grep -q '^PONG$'; then
      break
    fi
    if [ "$attempt" = 20 ]; then exit 1; fi
    sleep 1
  done
done
valkey-cli -e --cluster create \
  127.0.0.1:7000 127.0.0.1:7001 127.0.0.1:7002 \
  127.0.0.1:7003 127.0.0.1:7004 127.0.0.1:7005 \
  --cluster-replicas 1 --cluster-yes
for attempt in $(seq 1 60); do
  if valkey-cli -e -p 7000 CLUSTER INFO | grep -q '^cluster_state:ok' && \
     valkey-cli -e -p 7000 CLUSTER INFO | grep -q '^cluster_known_nodes:6'; then
    echo "CHAOS 3m+3r cluster ready"
    exec tail -f /dev/null
  fi
  sleep 1
done
exit 1
`
	nw := createPrivateNetwork(t)
	ports := []string{"7000/tcp", "7001/tcp", "7002/tcp", "7003/tcp", "7004/tcp", "7005/tcp"}
	ctr, err := testcontainers.Run(t.Context(), valkeyImage,
		tcnetwork.WithNetwork([]string{"valkey-chaos-cluster"}, nw),
		testcontainers.WithExposedPorts(ports...),
		publishOnLoopback(ports...),
		testcontainers.WithEntrypoint("sh", "-ec"),
		testcontainers.WithCmd(startScript),
		testcontainers.WithWaitStrategy(
			wait.ForLog("CHAOS 3m+3r cluster ready").WithStartupTimeout(120*time.Second),
		),
	)
	testcontainers.CleanupContainer(t, ctr)
	if err != nil {
		t.Fatalf("start 3m+3r valkey cluster: %v", err)
	}

	nodeAddrs := make(map[string]string, 6)
	seeds := make([]string, 0, 6)
	for i, spec := range ports {
		mapped := mappedLoopbackAddr(t, ctr, spec)
		inAddr := "127.0.0.1:" + strconv.Itoa(7000+i)
		nodeAddrs[inAddr] = mapped
		seeds = append(seeds, mapped)
	}

	cluster := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs: seeds,
		NewClient: func(opt *redis.Options) *redis.Client {
			if host, ok := nodeAddrs[opt.Addr]; ok {
				opt.Addr = host
			}
			return redis.NewClient(opt)
		},
	})
	t.Cleanup(func() { _ = cluster.Close() })
	if err := cluster.Ping(t.Context()).Err(); err != nil {
		t.Fatalf("cluster ping: %v", err)
	}
	return &valkeyCluster3x3{
		ctr:       ctr,
		nodeAddrs: nodeAddrs,
		client:    cluster,
	}
}

func (c *valkeyCluster3x3) execContainer(t *testing.T, args ...string) string {
	t.Helper()
	code, reader, err := c.ctr.Exec(t.Context(), args)
	if err != nil {
		t.Fatalf("container exec %v: %v", args, err)
	}
	out, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("read exec output %v: %v", args, err)
	}
	if code != 0 {
		t.Fatalf("exec %v exited %d: %s", args, code, string(out))
	}
	return string(out)
}

func (c *valkeyCluster3x3) nodeClient(t *testing.T, inAddr string) *redis.Client {
	t.Helper()
	addr := inAddr
	if mapped, ok := c.nodeAddrs[inAddr]; ok {
		addr = mapped
	}
	cli := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { _ = cli.Close() })
	return cli
}

// findReplicaForMaster parses `CLUSTER NODES` to locate the replica port
// replicating the given master in-container address ("127.0.0.1:700x").
func (c *valkeyCluster3x3) findReplicaForMaster(t *testing.T, masterInAddr string) (masterID, replicaPort string) {
	t.Helper()
	raw := c.execContainer(t, "valkey-cli", "-e", "-p", "7000", "CLUSTER", "NODES")
	lines := strings.Split(strings.TrimSpace(raw), "\n")
	for _, line := range lines {
		fields := strings.Fields(line)
		if len(fields) < 4 {
			continue
		}
		addr := strings.Split(fields[1], "@")[0]
		if addr == masterInAddr && strings.Contains(fields[2], "master") {
			masterID = fields[0]
			break
		}
	}
	if masterID == "" {
		t.Fatalf("master %q not found in CLUSTER NODES:\n%s", masterInAddr, raw)
	}
	for _, line := range lines {
		fields := strings.Fields(line)
		if len(fields) < 4 {
			continue
		}
		if strings.Contains(fields[2], "slave") && fields[3] == masterID {
			addr := strings.Split(fields[1], "@")[0]
			_, port, err := net.SplitHostPort(addr)
			if err != nil {
				t.Fatalf("split replica addr %q: %v", addr, err)
			}
			return masterID, port
		}
	}
	t.Fatalf("no replica found for master %s (%s) in CLUSTER NODES:\n%s", masterInAddr, masterID, raw)
	return "", ""
}

// killAndPromoteMaster kills the master owning key's slot and triggers or
// waits for its replica to become master and cluster_state:ok.
func (c *valkeyCluster3x3) killAndPromoteMaster(t *testing.T, key string) (killedPort, promotedPort string) {
	t.Helper()
	masterCli, err := c.client.MasterForKey(t.Context(), key)
	if err != nil {
		t.Fatalf("MasterForKey(%q): %v", key, err)
	}
	mappedMaster := masterCli.Options().Addr
	var masterInAddr string
	for inAddr, hostAddr := range c.nodeAddrs {
		if hostAddr == mappedMaster {
			masterInAddr = inAddr
			break
		}
	}
	if masterInAddr == "" {
		t.Fatalf("unmapped master address %q", mappedMaster)
	}
	_, killedPort, err = net.SplitHostPort(masterInAddr)
	if err != nil {
		t.Fatalf("split master addr %q: %v", masterInAddr, err)
	}
	_, replicaPort := c.findReplicaForMaster(t, masterInAddr)

	c.execContainer(t, "sh", "-ec",
		fmt.Sprintf("kill -9 \"$(cat /tmp/valkey-%s/valkey.pid)\"", killedPort))

	c.execContainer(t, "valkey-cli", "-e", "-p", replicaPort, "CLUSTER", "FAILOVER", "TAKEOVER")

	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		info := c.execContainer(t, "valkey-cli", "-e", "-p", replicaPort, "CLUSTER", "INFO")
		role := c.execContainer(t, "valkey-cli", "-e", "-p", replicaPort, "ROLE")
		if strings.Contains(info, "cluster_state:ok") && strings.HasPrefix(strings.TrimSpace(role), "master") {
			c.client.ReloadState(t.Context())
			return killedPort, replicaPort
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("replica port %s did not promote and reach cluster_state:ok within budget", replicaPort)
	return "", ""
}

// oidcAuthServer provides an ephemeral ECDSA P-256 JWKS + RFC 7662
// /introspect server with zero static keys on disk.
type oidcAuthServer struct {
	server           *httptest.Server
	privKey          *ecdsa.PrivateKey
	kid              string
	introspectHealth atomic.Bool
	introspectHits   atomic.Int64
}

func startOIDCAuthServer(t *testing.T) *oidcAuthServer {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate ephemeral ECDSA P-256 key: %v", err)
	}
	pubJWK, err := jwk.Import[jwk.Key](&priv.PublicKey)
	if err != nil {
		t.Fatalf("import public JWK: %v", err)
	}
	const kid = "chaos-ephemeral-es256-1"
	if err := pubJWK.Set(jwk.KeyIDKey, kid); err != nil {
		t.Fatalf("set kid: %v", err)
	}
	if err := pubJWK.Set(jwk.AlgorithmKey, jwa.ES256()); err != nil {
		t.Fatalf("set alg: %v", err)
	}
	set := jwk.NewSet()
	if err := set.AddKey(pubJWK); err != nil {
		t.Fatalf("add jwk to set: %v", err)
	}
	jwksBytes, err := json.Marshal(set)
	if err != nil {
		t.Fatalf("marshal jwks: %v", err)
	}

	s := &oidcAuthServer{privKey: priv, kid: kid}
	s.introspectHealth.Store(true)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /.well-known/jwks.json", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(jwksBytes)
	})
	mux.HandleFunc("POST /introspect", func(w http.ResponseWriter, r *http.Request) {
		s.introspectHits.Add(1)
		if !s.introspectHealth.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if err := r.ParseForm(); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		rawToken := r.FormValue("token")
		parsed, err := jwt.Parse([]byte(rawToken), jwt.WithVerify(false), jwt.WithValidate(false))
		if err != nil {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"active":false}`))
			return
		}
		sub, _ := parsed.Subject()
		aud, _ := parsed.Audience()
		exp, _ := parsed.Expiration()
		var scope string
		if rawScope, ok := parsed.Field("scope"); ok {
			if sVal, ok := rawScope.(string); ok {
				scope = sVal
			}
		}
		resp, _ := json.Marshal(map[string]any{
			"active": true,
			"sub":    sub,
			"aud":    aud,
			"scope":  scope,
			"exp":    exp.Unix(),
		})
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(resp)
	})

	s.server = httptest.NewServer(mux)
	t.Cleanup(s.server.Close)
	return s
}

func (s *oidcAuthServer) jwksURL() string       { return s.server.URL + "/.well-known/jwks.json" }
func (s *oidcAuthServer) introspectURL() string { return s.server.URL + "/introspect" }

func (s *oidcAuthServer) mintToken(t *testing.T, aud, sub string, ttl time.Duration, scopes string) string {
	t.Helper()
	now := time.Now().UTC()
	tok, err := jwt.NewBuilder().
		Issuer(chaosOIDCIssuer).
		Audience([]string{aud}).
		Subject(sub).
		IssuedAt(now).
		Expiration(now.Add(ttl)).
		Claim("scope", scopes).
		Build()
	if err != nil {
		t.Fatalf("build JWT: %v", err)
	}
	hdrs := jws.NewHeaders()
	if err := hdrs.Set(jws.KeyIDKey, s.kid); err != nil {
		t.Fatalf("set kid header: %v", err)
	}
	signed, err := jwt.Sign(tok, jwt.WithKey(jwa.ES256(), s.privKey, jws.WithProtectedHeaders(hdrs)))
	if err != nil {
		t.Fatalf("sign JWT: %v", err)
	}
	return string(signed)
}

func repoRoot(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	dir := wd
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatalf("could not locate go.mod above %q", wd)
		}
		dir = parent
	}
}

func loadPlatformPolicy(t *testing.T) runtime.RuntimePolicy {
	t.Helper()
	path := filepath.Join(repoRoot(t), "configs", "bootstrap", "platform-policy.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var pol runtime.RuntimePolicy
	if err := json.Unmarshal(raw, &pol); err != nil {
		t.Fatalf("unmarshal %s: %v", path, err)
	}
	if err := pol.Validate(); err != nil {
		t.Fatalf("validate platform-policy.json: %v", err)
	}
	return pol
}

func buildBinary(t *testing.T, pkg string) string {
	t.Helper()
	root := repoRoot(t)
	out := filepath.Join(t.TempDir(), filepath.Base(pkg))
	cmd := exec.CommandContext(t.Context(), "go", "build", "-o", out, pkg)
	cmd.Dir = root
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("go build %s: %v\n%s", pkg, err, stderr.String())
	}
	return out
}

func reserveLoopbackPort(t *testing.T) string {
	t.Helper()
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve loopback port: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

type serverProcess struct {
	cmd     *exec.Cmd
	baseURL string
	logs    *bytes.Buffer
	logMu   *sync.Mutex
	waitErr chan error
}

type syncBuffer struct {
	mu  *sync.Mutex
	buf *bytes.Buffer
}

func (w syncBuffer) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Write(p)
}

func startChefServer(t *testing.T, planes string, oidc *oidcAuthServer, extraEnv ...string) *serverProcess {
	t.Helper()
	bin := buildBinary(t, "./cmd/chef-server")
	addr := reserveLoopbackPort(t)
	baseURL := "http://" + addr

	cmd := exec.CommandContext(context.Background(), bin, "--planes="+planes, "--listen="+addr, "--log-level=info")
	cmd.Dir = repoRoot(t)
	env := append([]string{}, os.Environ()...)
	env = append(env,
		"CHEF_BOOTSTRAP_OIDC_ISSUER="+chaosOIDCIssuer,
		"CHEF_BOOTSTRAP_OIDC_JWKS_URL="+oidc.jwksURL(),
		"CHEF_AUTH_INTROSPECT_URL="+oidc.introspectURL(),
		"CHEF_HTTP_SHUTDOWN_TIMEOUT_MS=5000",
	)
	env = append(env, extraEnv...)
	cmd.Env = env

	var mu sync.Mutex
	var logs bytes.Buffer
	sw := syncBuffer{mu: &mu, buf: &logs}
	cmd.Stdout = sw
	cmd.Stderr = sw

	if err := cmd.Start(); err != nil {
		t.Fatalf("start chef-server: %v", err)
	}
	waitErr := make(chan error, 1)
	go func() {
		waitErr <- cmd.Wait()
	}()

	proc := &serverProcess{
		cmd:     cmd,
		baseURL: baseURL,
		logs:    &logs,
		logMu:   &mu,
		waitErr: waitErr,
	}

	t.Cleanup(func() {
		if proc.cmd.Process != nil {
			_ = proc.cmd.Process.Signal(syscall.SIGTERM)
			select {
			case err := <-proc.waitErr:
				if err != nil {
					t.Logf("chef-server shutdown wait: %v", err)
				}
			case <-time.After(6 * time.Second):
				_ = proc.cmd.Process.Kill()
				if err := <-proc.waitErr; err != nil {
					t.Logf("chef-server forced kill wait: %v", err)
				}
			}
		}
	})

	hc := newChaosHTTPClient(t, "chaos")
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, baseURL+"/healthz", nil)
		if err == nil {
			resp, err := hc.Do(req)
			if err == nil {
				_ = resp.Body.Close()
				if resp.StatusCode == http.StatusOK {
					return proc
				}
			}
		}
		select {
		case err := <-proc.waitErr:
			t.Fatalf("chef-server exited prematurely: %v\nlogs:\n%s", err, proc.logOutput())
		case <-time.After(50 * time.Millisecond):
		}
	}
	t.Fatalf("chef-server /healthz did not become ready in time\nlogs:\n%s", proc.logOutput())
	return nil
}

func (p *serverProcess) pid() int {
	if p.cmd != nil && p.cmd.Process != nil {
		return p.cmd.Process.Pid
	}
	return 0
}

func (p *serverProcess) logOutput() string {
	p.logMu.Lock()
	defer p.logMu.Unlock()
	return p.logs.String()
}

func newChaosHTTPClient(t *testing.T, component string) *http.Client {
	t.Helper()
	hc, err := httpclient.New(component, "1.0.0")
	if err != nil {
		t.Fatalf("httpclient.New(%q): %v", component, err)
	}
	hc.Timeout = 10 * time.Second
	return hc
}

func doChaosJSON(ctx context.Context, t *testing.T, hc *http.Client, method, target, token string, headers map[string]string, body any) (int, http.Header, []byte) {
	t.Helper()
	var bodyReader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal request body: %v", err)
		}
		bodyReader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, target, bodyReader)
	if err != nil {
		t.Fatalf("build request %s %s: %v", method, target, err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Accept", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := hc.Do(req)
	if err != nil {
		t.Fatalf("do %s %s: %v", method, target, err)
	}
	defer func() { _ = resp.Body.Close() }()
	rawResp, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response %s %s: %v", method, target, err)
	}
	return resp.StatusCode, resp.Header, rawResp
}

// requireLivePlanes checks whether the running chef-server mounts the M2+
// 3-plane routes (/v1/control/whoami). In Phase 1 pre-M2d (unless CHEF_E2E_LIVE=1
// or CHEF_CHAOS_LIVE=1), a 404 skips cleanly so Phase 1 compile/lint and
// infrastructure tests remain green.
func requireLivePlanes(t *testing.T, baseURL, controlToken string) {
	t.Helper()
	hc := newChaosHTTPClient(t, "chaos")
	status, _, raw := doChaosJSON(t.Context(), t, hc, http.MethodGet, baseURL+"/v1/control/whoami", controlToken, nil, nil)
	if status == http.StatusOK {
		return
	}
	if os.Getenv("CHEF_E2E_LIVE") == "1" || os.Getenv("CHEF_CHAOS_LIVE") == "1" {
		t.Fatalf("live 3-plane probe GET /v1/control/whoami returned %d: %s", status, string(raw))
	}
	if status == http.StatusNotFound {
		t.Skip("live 3-plane handlers not yet mounted on chef-server (Phase 1 pre-M2d)")
	}
	t.Fatalf("unexpected probe GET /v1/control/whoami status %d: %s", status, string(raw))
}

func checkReadyzStatus(ctx context.Context, t *testing.T, hc *http.Client, baseURL string) (int, map[string]any) {
	t.Helper()
	status, _, raw := doChaosJSON(ctx, t, hc, http.MethodGet, baseURL+"/readyz", "", nil, nil)
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("decode /readyz (%d): %v (%s)", status, err, string(raw))
	}
	return status, out
}

func seedClusterPoolState(ctx context.Context, t *testing.T, c redis.Cmdable, poolID, sysID, attemptID, sysStatus, attState string) {
	t.Helper()
	sysKey, err := redisstore.PoolSystemKey(poolID, sysID)
	if err != nil {
		t.Fatalf("PoolSystemKey: %v", err)
	}
	attKey, err := redisstore.PoolAttemptKey(poolID, attemptID)
	if err != nil {
		t.Fatalf("PoolAttemptKey: %v", err)
	}
	if err := c.HSet(ctx, sysKey, "status", sysStatus).Err(); err != nil {
		t.Fatalf("seed system %q: %v", sysKey, err)
	}
	if err := c.HSet(ctx, attKey, "state", attState, "kind", "jit_ephemeral").Err(); err != nil {
		t.Fatalf("seed attempt %q: %v", attKey, err)
	}
}

func seedClusterBudgetState(ctx context.Context, t *testing.T, c redis.Cmdable, budgetID string, limit int64) {
	t.Helper()
	budKey, err := redisstore.BudgetKey(budgetID)
	if err != nil {
		t.Fatalf("BudgetKey: %v", err)
	}
	if err := c.HSet(ctx, budKey, "limit", limit, "spent", 0, "reserved", 0).Err(); err != nil {
		t.Fatalf("seed budget %q: %v", budKey, err)
	}
}

func readAOFSize(ctx context.Context, t *testing.T, client *redis.Client) int64 {
	t.Helper()
	info, err := client.Info(ctx, "persistence").Result()
	if err != nil {
		t.Fatalf("INFO persistence: %v", err)
	}
	for _, line := range strings.Split(info, "\n") {
		if raw, ok := strings.CutPrefix(line, "aof_current_size:"); ok {
			val, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
			if err != nil {
				t.Fatalf("parse aof_current_size %q: %v", raw, err)
			}
			return val
		}
	}
	t.Fatal("aof_current_size missing from INFO persistence")
	return 0
}

// partitionProxy is a loopback reverse proxy that simulates a network
// partition by closing active hijacked/client connections when blackholed.
type partitionProxy struct {
	server    *httptest.Server
	blackhole atomic.Bool
}

func startPartitionProxy(t *testing.T, targetURL string) *partitionProxy {
	t.Helper()
	parsed, err := url.Parse(targetURL)
	if err != nil {
		t.Fatalf("parse proxy target %q: %v", targetURL, err)
	}
	rp := httputil.NewSingleHostReverseProxy(parsed)
	p := &partitionProxy{}
	p.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if p.blackhole.Load() {
			if hj, ok := w.(http.Hijacker); ok {
				conn, _, hjErr := hj.Hijack()
				if hjErr == nil {
					_ = conn.Close()
					return
				}
			}
			http.Error(w, "partitioned", http.StatusServiceUnavailable)
			return
		}
		rp.ServeHTTP(w, r)
	}))
	t.Cleanup(p.server.Close)
	return p
}

func (p *partitionProxy) SetBlackhole(down bool) { p.blackhole.Store(down) }
func (p *partitionProxy) URL() string            { return p.server.URL }

// parseAPIError extracts a *runtime.APIError if present.
func parseAPIError(err error) (*runtime.APIError, bool) {
	var apiErr *runtime.APIError
	if errors.As(err, &apiErr) {
		return apiErr, true
	}
	return nil, false
}
