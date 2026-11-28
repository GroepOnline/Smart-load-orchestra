//go:build integration

package integration

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/netip"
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

type aclUserDefinition struct {
	name string
	rule func(password string) string
}

const (
	aclClientCommands    = `"+ping" "+cluster|slots" "+command"`
	aclScriptCommands    = `"+evalsha" "+script|load" "+waitaof"`
	aclHashCommands      = `"+hget" "+hset" "+hmget" "+hincrby" "+hdel" "+hexists"`
	aclZSetCommands      = `"+zadd" "+zrem" "+zscore" "+zrange" "+zrangebyscore"`
	aclBudgetCommands    = aclScriptCommands + " " + aclHashCommands + " " + aclZSetCommands
	aclLeaseCommands     = aclBudgetCommands
	aclControlKeys       = `"%RW~{cfg}:*" "%RW~{tenant:*" "%RW~{pool:*" "%RW~{bud:*"`
	aclExecKeys          = `"%R~{cfg}:*" "%RW~{pool:*"`
	aclTelemetryKeys     = `"%R~{cfg}:*" "%R~{pool:*" "%R~{bud:*" "%R~{log:*" "%RW~{ev:*" "%RW~{dlq:*"`
	aclRelayKeys         = `"%RW~{bud:*" "%RW~{ev:*"`
	aclAuthSyncKeys      = `"%RW~{auth}:jwks:*"`
	aclEntityCommands    = `"+set" "+get" "+del"`
	aclReadCommands      = `"+hget" "+hmget" "+zrange" "+zscore" "+exists"`
	aclTelemetryCommands = `"+xadd" "+xack" "+xread" "+xreadgroup" "+xgroup" "+xrange" "+xlen"`
)

// canonicalACLRoles is the five-role set named by the A1.4 contract
// (Linear 1GR-1107): control, exec, telemetry, relay and auth-sync. Both the
// provisioning list below and the least-privilege matrix are pinned to this
// independent literal set, so adding, dropping or renaming a role in only one
// of those places fails the suite instead of passing tautologically.
//
// GAP (owner: the atom that introduces Redis ACL provisioning in cmd/internal):
// the repository ships no runtime ACL config and no production ACL/key builder
// ("acl_control" matches only this test package), so the rules below are the
// harness's declaration of the contract, not an imported production artifact.
// This suite therefore proves the declared least-privilege rules are enforced
// by a real cluster; it cannot yet prove the service provisions them. Load the
// canonical ACL config here as soon as one exists.
var canonicalACLRoles = []string{
	"acl_control",
	"acl_exec",
	"acl_telemetry",
	"acl_relay",
	"acl_auth_sync",
}

// aclUserDefinitions holds the least-privilege rules the harness applies to
// every cluster node for the roles in canonicalACLRoles.
var aclUserDefinitions = []aclUserDefinition{
	{
		name: "acl_control",
		rule: func(password string) string {
			return fmt.Sprintf(`on ">%s" resetkeys %s %s %s %s`, password, aclControlKeys, aclClientCommands, aclEntityCommands, aclBudgetCommands)
		},
	},
	{
		name: "acl_exec",
		rule: func(password string) string {
			return fmt.Sprintf(`on ">%s" resetkeys %s %s %s`, password, aclExecKeys, aclClientCommands, aclLeaseCommands)
		},
	},
	{
		name: "acl_telemetry",
		rule: func(password string) string {
			return fmt.Sprintf(`on ">%s" resetkeys %s %s %s %s`, password, aclTelemetryKeys, aclClientCommands, aclReadCommands, aclTelemetryCommands)
		},
	},
	{
		name: "acl_relay",
		rule: func(password string) string {
			return fmt.Sprintf(`on ">%s" resetkeys %s %s "+xadd" %s`, password, aclRelayKeys, aclClientCommands, aclBudgetCommands)
		},
	},
	{
		name: "acl_auth_sync",
		rule: func(password string) string {
			return fmt.Sprintf(`on ">%s" resetkeys %s %s %s "+hget" "+hset"`, password, aclAuthSyncKeys, aclClientCommands, aclEntityCommands)
		},
	},
}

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
	if len(aclUserDefinitions) != len(canonicalACLRoles) {
		t.Fatalf("harness provisions %d ACL roles, want the %d A1.4 roles %v", len(aclUserDefinitions), len(canonicalACLRoles), canonicalACLRoles)
	}
	users := make([]aclUser, 0, len(aclUserDefinitions))
	for i, definition := range aclUserDefinitions {
		if definition.name != canonicalACLRoles[i] {
			t.Fatalf("ACL role %d = %q, want canonical %q", i, definition.name, canonicalACLRoles[i])
		}
		password := newACLPassword(t, definition.name)
		users = append(users, aclUser{
			name:     definition.name,
			password: password,
			rule:     definition.rule(password),
		})
	}
	return users
}

type valkeyCluster struct {
	container     testcontainers.Container
	users         []aclUser
	adminUser     string
	adminPassword string
	ports         [3]int
	busPorts      [3]int
}

type tcpPortReservation struct {
	port     int
	listener net.Listener
}

func reserveTCPPorts(t *testing.T, count int) []tcpPortReservation {
	t.Helper()
	reservations := make([]tcpPortReservation, 0, count)
	for len(reservations) < count {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			for _, reservation := range reservations {
				_ = reservation.listener.Close()
			}
			t.Fatal(err)
		}
		reservation := tcpPortReservation{
			port:     listener.Addr().(*net.TCPAddr).Port,
			listener: listener,
		}
		t.Cleanup(func() { _ = reservation.listener.Close() })
		reservations = append(reservations, reservation)
	}
	return reservations
}

func startValkeyCluster(t *testing.T) *valkeyCluster {
	t.Helper()
	reservations := reserveTCPPorts(t, 6)
	cluster := &valkeyCluster{
		users:         newACLUsers(t),
		adminUser:     aclAdminUser,
		adminPassword: newACLPassword(t, aclAdminUser),
		ports:         [3]int{reservations[0].port, reservations[1].port, reservations[2].port},
		busPorts:      [3]int{reservations[3].port, reservations[4].port, reservations[5].port},
	}
	var lines []string
	for i, port := range cluster.ports {
		bus := cluster.busPorts[i]
		lines = append(lines, fmt.Sprintf(`
mkdir "/tmp/valkey-%[1]d"
valkey-server --port "%[1]d" --bind 0.0.0.0 --cluster-enabled yes --cluster-port "%[2]d" --cluster-announce-ip 127.0.0.1 --cluster-announce-port "%[1]d" --cluster-announce-bus-port "%[2]d" --save '' --appendonly yes --appendfsync always --dir "/tmp/valkey-%[1]d" --daemonize yes --loglevel warning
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
	script := "set -eu\n" + strings.Join(lines, "\n") + fmt.Sprintf(`
valkey-cli -e --cluster create %s --cluster-yes
for port in %d %d %d; do
  for attempt in $(seq 1 60); do
    info="$(valkey-cli -e -p "$port" CLUSTER INFO)"
    if printf '%%s\n' "$info" | grep -q '^cluster_state:ok' && printf '%%s\n' "$info" | grep -q '^cluster_slots_assigned:16384' && printf '%%s\n' "$info" | grep -q '^cluster_slots_fail:0'; then break; fi
    if [ "$attempt" = 60 ]; then exit 1; fi
    sleep 1
  done
done
%s
echo "A14 cluster ready"
exec tail -f /dev/null
`, strings.Join(createArgs, " "), cluster.ports[0], cluster.ports[1], cluster.ports[2], strings.Join(aclLines, "\n"))

	exposed := make([]string, 0, len(cluster.ports))
	portBindings := network.PortMap{}
	for _, port := range cluster.ports {
		exposedPort := strconv.Itoa(port) + "/tcp"
		exposed = append(exposed, exposedPort)
		portBindings[network.MustParsePort(exposedPort)] = []network.PortBinding{{HostIP: netip.MustParseAddr("127.0.0.1")}}
	}
	running, err := testcontainers.Run(t.Context(), aclTestImage,
		testcontainers.WithExposedPorts(exposed...),
		testcontainers.WithHostConfigModifier(func(hostConfig *container.HostConfig) {
			hostConfig.PortBindings = portBindings
		}),
		testcontainers.WithEntrypoint("sh", "-ec"),
		testcontainers.WithCmd(script),
		testcontainers.WithWaitStrategy(wait.ForLog("A14 cluster ready").WithStartupTimeout(120*time.Second)),
	)
	testcontainers.CleanupContainer(t, running, testcontainers.StopTimeout(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	cluster.container = running
	host, err := running.Host(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for i, port := range cluster.ports {
		mapped, err := running.MappedPort(t.Context(), strconv.Itoa(port)+"/tcp")
		if err != nil {
			t.Fatal(err)
		}
		forwardTCP(t, reservations[i].listener, net.JoinHostPort(host, mapped.Port()))
	}
	for _, reservation := range reservations[len(cluster.ports):] {
		_ = reservation.listener.Close()
	}
	waitForClusterWrites(t, cluster)
	return cluster
}

func waitForClusterWrites(t *testing.T, cluster *valkeyCluster) {
	t.Helper()
	probe := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs:    cluster.addrs(),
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

func forwardTCP(t *testing.T, listener net.Listener, target string) {
	t.Helper()
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			upstream, err := listener.Accept()
			if err != nil {
				return
			}
			go proxyTCPConn(upstream, target)
		}
	}()
}

func proxyTCPConn(upstream net.Conn, target string) {
	defer func() { _ = upstream.Close() }()
	downstream, err := net.Dial("tcp", target)
	if err != nil {
		return
	}
	defer func() { _ = downstream.Close() }()
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, _ = io.Copy(downstream, upstream)
		_ = downstream.Close()
	}()
	go func() {
		defer wg.Done()
		_, _ = io.Copy(upstream, downstream)
		_ = upstream.Close()
	}()
	wg.Wait()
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
		addrs = append(addrs, fmt.Sprintf("127.0.0.1:%d", port))
	}
	return addrs
}
