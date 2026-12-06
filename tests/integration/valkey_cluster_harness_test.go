//go:build integration

package integration

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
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

	"github.com/GroepOnline/Smart-load-orchestra/internal/bootstrap"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

const aclTestImage = "valkey/valkey@sha256:3ab0eca823ebbf0fe352476ebac330ac9e5f14b592b9a954eab296d341e81b0e"

// aclAdminUser is the only unrestricted role in the harness. It exists so the
// tests never depend on Valkey's built-in `default` user: `default` is disabled
// on every node, which keeps the least-privilege matrix meaningful.
const aclAdminUser = "acl_admin"

type aclUser struct {
	name     string
	password string
	rule     string
}

// canonicalACLRoles is the independent A1.4 role pin. The production role
// list is parsed from configs/valkey-acl.json in newACLUsers and compared with
// this literal so accidental role drift in either place fails the harness.
var canonicalACLRoles = []string{"acl_control", "acl_exec", "acl_telemetry", "acl_relay", "acl_auth_sync"}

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
	raw, err := os.ReadFile("../../configs/valkey-acl.json")
	if err != nil {
		t.Fatal(err)
	}
	roles, err := bootstrap.ParseACLRoles(raw)
	if err != nil {
		t.Fatal(err)
	}
	if len(roles) != len(canonicalACLRoles) {
		t.Fatalf("harness provisions %d ACL roles, want the %d A1.4 roles %v", len(roles), len(canonicalACLRoles), canonicalACLRoles)
	}
	users := make([]aclUser, 0, len(roles))
	for i, role := range roles {
		if role.Name != canonicalACLRoles[i] {
			t.Fatalf("ACL role %d = %q, want canonical %q", i, role.Name, canonicalACLRoles[i])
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

type valkeyCluster struct {
	published     [3]string
	users         []aclUser
	adminUser     string
	adminPassword string
	ip            string
	ports         [3]int
	busPorts      [3]int
	container     testcontainers.Container
}

func startValkeyCluster(t *testing.T) *valkeyCluster {
	t.Helper()
	// All three nodes live in one isolated container network namespace, so the
	// ports do not need host reservations at all. Using fixed container-local
	// ports removes the close-then-start race that host-network port reservation
	// necessarily has; parallel test runs cannot collide because each container
	// owns a separate namespace.
	cluster := &valkeyCluster{
		users:         newACLUsers(t),
		adminUser:     aclAdminUser,
		adminPassword: newACLPassword(t, aclAdminUser),
		ports:         [3]int{7100, 7101, 7102},
		busPorts:      [3]int{17100, 17101, 17102},
	}
	var lines []string
	for i, port := range cluster.ports {
		bus := cluster.busPorts[i]
		lines = append(lines, fmt.Sprintf(`
mkdir "/tmp/valkey-%[1]d"
valkey-server --port "%[1]d" --bind 0.0.0.0 --cluster-enabled yes --cluster-port "%[2]d" --cluster-announce-ip "$announce_ip" --cluster-announce-port "%[1]d" --cluster-announce-bus-port "%[2]d" --save '' --appendonly yes --appendfsync always --dir "/tmp/valkey-%[1]d" --daemonize yes --loglevel warning
for attempt in $(seq 1 30); do
  if valkey-cli -e -p "%[1]d" PING 2>/dev/null | grep -q '^PONG$'; then break; fi
  if [ "$attempt" = 30 ]; then exit 1; fi
  sleep 1
done`, port, bus))
	}
	createArgs := make([]string, 0, len(cluster.ports))
	for _, port := range cluster.ports {
		createArgs = append(createArgs, fmt.Sprintf("127.0.0.1:%d", port))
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
	script := "set -eu\nset -- $(hostname -i)\nannounce_ip=\"$1\"\n" + strings.Join(lines, "\n") + fmt.Sprintf(`
valkey-cli -e --cluster create %s --cluster-yes
for port in %d %d %d; do
  for attempt in $(seq 1 60); do
    info="$(valkey-cli -e -p "$port" CLUSTER INFO)"
    if printf '%%s\n' "$info" | grep -q '^cluster_state:ok' && printf '%%s\n' "$info" | grep -q '^cluster_slots_assigned:16384' && printf '%%s\n' "$info" | grep -q '^cluster_slots_ok:16384' && printf '%%s\n' "$info" | grep -q '^cluster_slots_pfail:0' && printf '%%s\n' "$info" | grep -q '^cluster_slots_fail:0'; then break; fi
    if [ "$attempt" = 60 ]; then exit 1; fi
    sleep 1
  done
done
%s
echo "A14 cluster ready"
exec tail -f /dev/null
`, strings.Join(createArgs, " "), cluster.ports[0], cluster.ports[1], cluster.ports[2], strings.Join(aclLines, "\n"))

	// The cluster keeps its announcement and bus topology inside Docker's
	// isolated container network. Only the three command ports are published,
	// loopback-only on random host ports; clients reach the announced
	// container endpoints through the test-only dial translation below.
	exposed := make([]string, 0, len(cluster.ports))
	bindings := make(network.PortMap, len(cluster.ports))
	for _, port := range cluster.ports {
		name := fmt.Sprintf("%d/tcp", port)
		exposed = append(exposed, name)
		bindings[network.MustParsePort(name)] = []network.PortBinding{{HostIP: netip.MustParseAddr("127.0.0.1"), HostPort: "0"}}
	}
	running, err := testcontainers.Run(t.Context(), aclTestImage,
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
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			_ = cluster.container.Terminate(ctx, testcontainers.StopTimeout(time.Second))
			cancel()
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

func waitForClusterWrites(t *testing.T, cluster *valkeyCluster) {
	t.Helper()
	probe := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs:    cluster.addrs(),
		Dialer:   cluster.dial,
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

var sharedA14Cluster struct {
	mu      sync.Mutex
	cluster *valkeyCluster
}

func TestMain(m *testing.M) {
	code := m.Run()
	if sharedA14Cluster.cluster != nil && sharedA14Cluster.cluster.container != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		if err := sharedA14Cluster.cluster.container.Terminate(ctx, testcontainers.StopTimeout(10*time.Second)); err != nil {
			_, _ = fmt.Fprintf(os.Stderr, "terminate shared A14 cluster: %v\n", err)
			if code == 0 {
				code = 1
			}
		}
		cancel()
	}
	os.Exit(code)
}

func startSharedValkeyCluster(t *testing.T) *valkeyCluster {
	t.Helper()
	sharedA14Cluster.mu.Lock()
	t.Cleanup(sharedA14Cluster.mu.Unlock)
	if sharedA14Cluster.cluster == nil {
		sharedA14Cluster.cluster = startValkeyCluster(t)
	}
	flushSharedValkeyCluster(t, sharedA14Cluster.cluster)
	return sharedA14Cluster.cluster
}

func flushSharedValkeyCluster(t *testing.T, cluster *valkeyCluster) {
	t.Helper()
	failures := make([]string, 0)
	for i := range cluster.ports {
		if err := resetSharedValkeyNode(t, cluster, i); err != nil {
			failures = append(failures, fmt.Sprintf("node %d: %v", cluster.ports[i], err))
		}
	}
	if len(failures) != 0 {
		t.Fatalf("reset shared cluster: %s", strings.Join(failures, "; "))
	}
}

func resetSharedValkeyNode(t *testing.T, cluster *valkeyCluster, i int) error {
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
	for _, line := range strings.Split(info, "\n") {
		name, value, ok := strings.Cut(strings.TrimSpace(line), ":")
		if ok && name == key {
			return value
		}
	}
	return ""
}

func (c *valkeyCluster) password(t *testing.T, name string) string {
	t.Helper()
	for _, user := range c.users {
		if user.name == name {
			return user.password
		}
	}
	t.Fatalf("unknown ACL user %q", name)
	return ""
}

func (c *valkeyCluster) addrs() []string {
	addrs := make([]string, 0, len(c.ports))
	for _, port := range c.ports {
		addrs = append(addrs, net.JoinHostPort(c.ip, strconv.Itoa(port)))
	}
	return addrs
}

// dial translates announced Valkey endpoints into the loopback-only Docker port mappings.
func (c *valkeyCluster) dial(ctx context.Context, network, addr string) (net.Conn, error) {
	for i, port := range c.ports {
		if addr == net.JoinHostPort(c.ip, strconv.Itoa(port)) {
			dialer := net.Dialer{Timeout: 3 * time.Second}
			return dialer.DialContext(ctx, network, c.published[i])
		}
	}
	return nil, fmt.Errorf("unexpected cluster node address %q", addr)
}
