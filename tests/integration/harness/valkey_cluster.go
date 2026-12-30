//go:build integration

package harness

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/redis/go-redis/v9"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	bootstrapvalkey "github.com/GroepOnline/Smart-load-orchestra/internal/bootstrap/valkey"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// aclAdminUser is the only unrestricted role in the harness. It exists so the
// tests never depend on Valkey's built-in `default` user: `default` is disabled
// on every node, which keeps the least-privilege matrix meaningful.
const aclAdminUser = "acl_admin"

type aclUser struct {
	name     string
	password string
	rule     string
}

// CanonicalACLRoles is the independent A1.4 role pin. The production role
// list is parsed from configs/valkey-acl.json in newACLUsers and compared with
// this literal so accidental role drift in either place fails the harness.
var CanonicalACLRoles = []string{"acl_control", "acl_exec", "acl_telemetry", "acl_relay", "acl_auth_sync"}

func newACLPassword(t *testing.T, name string) string {
	t.Helper()
	randomPart := make([]byte, 8)
	if _, err := rand.Read(randomPart); err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("a14-%s-%s", name, hex.EncodeToString(randomPart))
}

func newACLUsers(t *testing.T) []aclUser {
	t.Helper()
	aclPath := filepath.Join(repoRoot(t), "configs", "valkey-acl.json")
	raw, err := os.ReadFile(aclPath) //nolint:gosec // test harness reads test fixture or log file
	if err != nil {
		t.Fatal(err)
	}
	roles, err := bootstrapvalkey.ParseACLRoles(raw)
	if err != nil {
		t.Fatal(err)
	}
	if len(roles) != len(CanonicalACLRoles) {
		t.Fatalf("harness provisions %d ACL roles, want the %d A1.4 roles %v", len(roles), len(CanonicalACLRoles), CanonicalACLRoles)
	}
	users := make([]aclUser, 0, len(roles))
	for i, role := range roles {
		if role.Name != CanonicalACLRoles[i] {
			t.Fatalf("ACL role %d = %q, want canonical %q", i, role.Name, CanonicalACLRoles[i])
		}
		password := newACLPassword(t, role.Name)
		rule, err := redisstore.ACLSetUserRule(role, password)
		if err != nil {
			t.Fatal(err)
		}
		users = append(users, aclUser{
			name:     role.Name,
			password: password,
			rule:     rule,
		})
	}
	return users
}

// ValkeyCluster owns a disposable Valkey Cluster container provisioned with
// the canonical A1.4 ACL roles and loopback-only Docker port mappings.
type ValkeyCluster struct {
	published     []string
	users         []aclUser
	adminUser     string
	adminPassword string
	ip            string
	ports         []int
	busPorts      []int
	replicas      int
	nodeTimeoutMs int
	container     testcontainers.Container
}

// StartValkeyCluster starts a dedicated disposable three-node Valkey Cluster
// and registers test cleanup to terminate the container with StopTimeout(0).
func StartValkeyCluster(t *testing.T) *ValkeyCluster {
	t.Helper()
	cluster := startValkeyCluster(t)
	t.Cleanup(func() {
		if err := cluster.Close(); err != nil {
			t.Errorf("terminate Valkey cluster: %v", err)
		}
	})
	return cluster
}

// StartValkeyFailoverCluster starts a dedicated disposable six-node (3 primary,
// 3 replica) Valkey Cluster with a 1s cluster-node-timeout so tests can kill a
// slot primary and verify sub-5s failover recovery.
func StartValkeyFailoverCluster(t *testing.T) *ValkeyCluster {
	t.Helper()
	cluster := startValkeyClusterWithLayout(t,
		[]int{7100, 7101, 7102, 7103, 7104, 7105},
		[]int{17100, 17101, 17102, 17103, 17104, 17105},
		1, 1000,
	)
	t.Cleanup(func() {
		if err := cluster.Close(); err != nil {
			t.Errorf("terminate Valkey failover cluster: %v", err)
		}
	})
	return cluster
}

func startValkeyCluster(t *testing.T) *ValkeyCluster {
	t.Helper()
	return startValkeyClusterWithLayout(t, []int{7100, 7101, 7102}, []int{17100, 17101, 17102}, 0, 0)
}

func startValkeyClusterWithLayout(t *testing.T, ports, busPorts []int, replicas, nodeTimeoutMs int) *ValkeyCluster {
	t.Helper()
	// All nodes live in one isolated container network namespace, so the
	// ports do not need host reservations at all. Using fixed container-local
	// ports removes the close-then-start race that host-network port reservation
	// necessarily has; parallel test runs cannot collide because each container
	// owns a separate namespace.
	cluster := &ValkeyCluster{
		published:     make([]string, len(ports)),
		users:         newACLUsers(t),
		adminUser:     aclAdminUser,
		adminPassword: newACLPassword(t, aclAdminUser),
		ports:         ports,
		busPorts:      busPorts,
		replicas:      replicas,
		nodeTimeoutMs: nodeTimeoutMs,
	}
	script := buildValkeyClusterScript(cluster)
	exposed, bindings := clusterPortBindings(cluster.ports)
	running, err := testcontainers.Run(t.Context(), ValkeyTestImage,
		testcontainers.WithEntrypoint("sh", "-ec"),
		testcontainers.WithCmd(script),
		testcontainers.WithExposedPorts(exposed...),
		testcontainers.WithHostConfigModifier(func(cfg *container.HostConfig) { cfg.PortBindings = bindings }),
		testcontainers.WithWaitStrategy(wait.ForLog("A14 cluster ready").WithStartupTimeout(120*time.Second)),
	)
	ready := false
	if running != nil {
		cluster.container = running
		defer func() {
			if ready {
				return
			}
			_ = cluster.Close()
		}()
	}
	if err != nil {
		t.Fatal(err)
	}
	// ContainerIP is the address go-redis receives from the cluster
	// topology (CLUSTER SHARDS/SLOTS), not a host-reachable dial target.
	ip, err := running.ContainerIP(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	cluster.ip = ip
	for i, name := range exposed {
		mapped, err := running.MappedPort(t.Context(), name)
		if err != nil {
			t.Fatal(err)
		}
		cluster.published[i] = net.JoinHostPort("127.0.0.1", mapped.Port())
	}
	waitForClusterWrites(t, cluster)
	ready = true
	return cluster
}

func buildValkeyClusterScript(cluster *ValkeyCluster) string {
	var lines []string
	timeoutFlag := ""
	if cluster.nodeTimeoutMs > 0 {
		timeoutFlag = fmt.Sprintf(" --cluster-node-timeout %d", cluster.nodeTimeoutMs)
	}
	for i, port := range cluster.ports {
		bus := cluster.busPorts[i]
		lines = append(lines, fmt.Sprintf(`
mkdir "/tmp/valkey-%[1]d"
valkey-server --port "%[1]d" --bind 0.0.0.0 --pidfile "/tmp/valkey-%[1]d.pid" --cluster-enabled yes --cluster-port "%[2]d" --cluster-announce-ip "$announce_ip" --cluster-announce-port "%[1]d" --cluster-announce-bus-port "%[2]d"%[3]s --save '' --appendonly yes --appendfsync always --dir "/tmp/valkey-%[1]d" --daemonize yes --loglevel warning
for attempt in $(seq 1 30); do
  if valkey-cli -e -p "%[1]d" PING 2>/dev/null | grep -q '^PONG$'; then break; fi
  if [ "$attempt" = 30 ]; then exit 1; fi
  sleep 1
done`, port, bus, timeoutFlag))
	}
	createArgs := make([]string, 0, len(cluster.ports))
	portList := make([]string, 0, len(cluster.ports))
	for _, port := range cluster.ports {
		createArgs = append(createArgs, fmt.Sprintf("127.0.0.1:%d", port))
		portList = append(portList, strconv.Itoa(port))
	}
	replicaFlag := ""
	replicaWait := ""
	if cluster.replicas > 0 {
		replicaFlag = fmt.Sprintf(" --cluster-replicas %d", cluster.replicas)
		replicaWait = fmt.Sprintf(`
for port in %s; do
  if valkey-cli -e -p "$port" INFO replication | tr -d '\r' | grep -qx 'role:slave'; then
    for attempt in $(seq 1 100); do
      if valkey-cli -e -p "$port" INFO replication | tr -d '\r' | grep -qx 'master_link_status:up'; then break; fi
      if [ "$attempt" = 100 ]; then exit 1; fi
      sleep 0.1
    done
  fi
done`, strings.Join(portList, " "))
	}
	aclLines := make([]string, 0)
	for _, port := range cluster.ports {
		for _, user := range cluster.users {
			aclLines = append(aclLines, fmt.Sprintf(`valkey-cli -e -p "%d" ACL SETUSER "%s" %s`, port, user.name, user.rule))
		}
		aclLines = append(aclLines,
			fmt.Sprintf(`valkey-cli -e -p "%d" ACL SETUSER "%s" on ">%s" resetkeys "~*" "+@all"`, port, cluster.adminUser, cluster.adminPassword),
			// Prove the named admin can authenticate before `default` is switched
			// off, otherwise the nodes would become unreachable for the harness.
			fmt.Sprintf(`valkey-cli -e -p "%d" --user "%s" -a "%s" PING | grep -q PONG`, port, cluster.adminUser, cluster.adminPassword),
			fmt.Sprintf(`valkey-cli -e -p "%d" ACL SETUSER default off`, port),
		)
	}
	return "set -eu\nset -- $(hostname -i)\nannounce_ip=\"$1\"\n" + strings.Join(lines, "\n") + fmt.Sprintf(`
valkey-cli -e --cluster create %s%s --cluster-yes
for port in %s; do
  for attempt in $(seq 1 60); do
    info="$(valkey-cli -e -p "$port" CLUSTER INFO)"
    if printf '%%s\n' "$info" | grep -q '^cluster_state:ok' && printf '%%s\n' "$info" | grep -q '^cluster_slots_assigned:16384' && printf '%%s\n' "$info" | grep -q '^cluster_slots_ok:16384' && printf '%%s\n' "$info" | grep -q '^cluster_slots_pfail:0' && printf '%%s\n' "$info" | grep -q '^cluster_slots_fail:0'; then break; fi
    if [ "$attempt" = 60 ]; then exit 1; fi
    sleep 1
  done
done%s
%s
echo "A14 cluster ready"
exec tail -f /dev/null
`, strings.Join(createArgs, " "), replicaFlag, strings.Join(portList, " "), replicaWait, strings.Join(aclLines, "\n"))
}

// clusterPortBindings builds loopback-only Docker port mappings for the cluster
// command ports. Announcement and bus topology stay inside Docker's isolated
// container network; clients reach announced endpoints via ValkeyCluster.Dial.
func clusterPortBindings(ports []int) ([]string, network.PortMap) {
	exposed := make([]string, 0, len(ports))
	bindings := make(network.PortMap, len(ports))
	for _, port := range ports {
		name := fmt.Sprintf("%d/tcp", port)
		exposed = append(exposed, name)
		bindings[network.MustParsePort(name)] = []network.PortBinding{{HostIP: netip.MustParseAddr("127.0.0.1"), HostPort: "0"}}
	}
	return exposed, bindings
}

func waitForClusterWrites(t *testing.T, cluster *ValkeyCluster) {
	t.Helper()
	probe := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs:    cluster.Addrs(),
		Dialer:   cluster.Dial,
		Username: cluster.adminUser,
		Password: cluster.adminPassword,
	})
	defer func() { _ = probe.Close() }()
	key := fmt.Sprintf("{a14-ready:%d}:probe", cluster.ports[0])
	var lastErr error
	for range 100 {
		if err := probe.Set(t.Context(), key, "1", 0).Err(); err == nil {
			if err := probe.Del(t.Context(), key).Err(); err != nil {
				t.Fatal(err)
			}
			return
		} else {
			lastErr = err
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("cluster did not accept keyed writes: %v", lastErr)
}

// SharedValkeyCluster manages a lazily started three-node ValkeyCluster shared
// across tests in a package. Callers acquire exclusive access via Start(t),
// which resets all nodes before returning, and release the container from
// TestMain via Close().
type SharedValkeyCluster struct {
	mu      sync.Mutex
	cluster *ValkeyCluster
}

// Start acquires exclusive access to the shared Valkey cluster, lazily starting
// it on first use and resetting every node with FLUSHALL SYNC and CLUSTER INFO
// health verification before returning.
func (s *SharedValkeyCluster) Start(t *testing.T) *ValkeyCluster {
	t.Helper()
	s.mu.Lock()
	t.Cleanup(s.mu.Unlock)
	if s.cluster == nil {
		s.cluster = startValkeyCluster(t)
	}
	s.cluster.Reset(t)
	return s.cluster
}

// Close terminates the shared Valkey cluster container with StopTimeout(0) if
// it has been started.
func (s *SharedValkeyCluster) Close() error {
	s.mu.Lock()
	cluster := s.cluster
	s.cluster = nil
	s.mu.Unlock()
	if cluster == nil {
		return nil
	}
	return cluster.Close()
}

// Close terminates the underlying Valkey cluster container with StopTimeout(0).
func (c *ValkeyCluster) Close() error {
	if c == nil || c.container == nil {
		return nil
	}
	ctr := c.container
	c.container = nil
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	return ctr.Terminate(ctx, testcontainers.StopTimeout(0))
}

// Reset flushes all data on every cluster node with FLUSHALL SYNC and verifies
// that DBSIZE is 0 and CLUSTER INFO remains healthy.
func (c *ValkeyCluster) Reset(t *testing.T) {
	t.Helper()
	failures := make([]string, 0)
	for i := range c.ports {
		if err := resetSharedValkeyNode(t, c, i); err != nil {
			failures = append(failures, fmt.Sprintf("node %d: %v", c.ports[i], err))
		}
	}
	if len(failures) != 0 {
		t.Fatalf("reset shared cluster: %s", strings.Join(failures, "; "))
	}
}

func resetSharedValkeyNode(t *testing.T, cluster *ValkeyCluster, i int) error {
	t.Helper()
	node := redis.NewClient(&redis.Options{
		Addr:     cluster.published[i],
		Username: cluster.adminUser,
		Password: cluster.adminPassword,
	})
	var errs []error
	if err := node.Do(t.Context(), "FLUSHALL", "SYNC").Err(); err != nil {
		errs = append(errs, fmt.Errorf("flushall sync: %w", err))
	} else {
		if keys, err := node.Do(t.Context(), "DBSIZE").Int(); err != nil {
			errs = append(errs, fmt.Errorf("dbsize: %w", err))
		} else if keys != 0 {
			errs = append(errs, fmt.Errorf("dbsize = %d, want 0", keys))
		}
		if info, err := node.Do(t.Context(), "CLUSTER", "INFO").Text(); err != nil {
			errs = append(errs, fmt.Errorf("cluster info: %w", err))
		} else if !clusterInfoHealthy(info) {
			errs = append(errs, errors.New("cluster is not fully healthy after reset"))
		}
	}
	if err := node.Close(); err != nil {
		errs = append(errs, fmt.Errorf("close reset client: %w", err))
	}
	return errors.Join(errs...)
}

func clusterInfoHealthy(info string) bool {
	return clusterInfoValue(info, "cluster_state") == "ok" &&
		clusterInfoValue(info, "cluster_slots_assigned") == "16384" &&
		clusterInfoValue(info, "cluster_slots_ok") == "16384" &&
		clusterInfoValue(info, "cluster_slots_pfail") == "0" &&
		clusterInfoValue(info, "cluster_slots_fail") == "0"
}

func clusterInfoValue(info, key string) string {
	for line := range strings.SplitSeq(info, "\n") {
		name, value, ok := strings.Cut(strings.TrimSpace(line), ":")
		if ok && name == key {
			return value
		}
	}
	return ""
}

// AdminUser returns the unrestricted harness admin ACL username.
func (c *ValkeyCluster) AdminUser() string {
	return c.adminUser
}

// AdminPassword returns the password for the harness admin ACL user.
func (c *ValkeyCluster) AdminPassword() string {
	return c.adminPassword
}

// Password returns the generated password for the named canonical ACL user.
func (c *ValkeyCluster) Password(t *testing.T, name string) string {
	t.Helper()
	for _, user := range c.users {
		if user.name == name {
			return user.password
		}
	}
	t.Fatalf("unknown ACL user %q", name)
	return ""
}

// Addrs returns the announced container-network addresses of the three nodes.
func (c *ValkeyCluster) Addrs() []string {
	addrs := make([]string, 0, len(c.ports))
	for _, port := range c.ports {
		addrs = append(addrs, net.JoinHostPort(c.ip, strconv.Itoa(port)))
	}
	return addrs
}

// PublishedAddrs returns the loopback-only host addresses mapped to the three
// cluster nodes, in the same order as Ports and Addrs.
func (c *ValkeyCluster) PublishedAddrs() []string {
	out := make([]string, len(c.published))
	copy(out, c.published[:])
	return out
}

// Ports returns the fixed container-local command ports of the three nodes.
func (c *ValkeyCluster) Ports() []int {
	out := make([]int, len(c.ports))
	copy(out, c.ports[:])
	return out
}

// AddressMap formats the announced-to-published endpoint translation map
// expected by CHEF_REDIS_CLUSTER_ADDR_MAP.
func (c *ValkeyCluster) AddressMap() string {
	addrs := c.Addrs()
	parts := make([]string, 0, len(addrs))
	for i, addr := range addrs {
		parts = append(parts, addr+"="+c.published[i])
	}
	return strings.Join(parts, ",")
}

// KillNode terminates the Valkey process at announced address addr with SIGKILL.
func (c *ValkeyCluster) KillNode(ctx context.Context, addr string) error {
	if c == nil || c.container == nil {
		return errors.New("cluster container is not running")
	}
	for _, port := range c.ports {
		if addr == net.JoinHostPort(c.ip, strconv.Itoa(port)) {
			cmd := fmt.Sprintf(`pid=$(cat "/tmp/valkey-%d.pid"); kill -KILL "$pid"`, port)
			code, _, err := c.container.Exec(ctx, []string{"sh", "-ec", cmd})
			if err != nil {
				return fmt.Errorf("kill node %s: %w", addr, err)
			}
			if code != 0 {
				return fmt.Errorf("kill node %s exited with status %d", addr, code)
			}
			return nil
		}
	}
	return fmt.Errorf("unknown cluster node address %q", addr)
}

// Dial translates announced Valkey endpoints into the loopback-only Docker port mappings.
func (c *ValkeyCluster) Dial(ctx context.Context, network, addr string) (net.Conn, error) {
	for i, port := range c.ports {
		if addr == net.JoinHostPort(c.ip, strconv.Itoa(port)) {
			dialer := net.Dialer{Timeout: 3 * time.Second}
			return dialer.DialContext(ctx, network, c.published[i])
		}
	}
	return nil, fmt.Errorf("unexpected cluster node address %q", addr)
}
