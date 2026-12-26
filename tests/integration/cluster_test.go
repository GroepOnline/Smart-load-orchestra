//go:build integration

package integration

import (
	"io"
	"strings"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/GroepOnline/Smart-load-orchestra/tests/integration/harness"
)

func TestM0ValkeyCluster(t *testing.T) {
	const startCluster = `
set -eu
for port in 7000 7001 7002; do
  mkdir "/tmp/valkey-$port"
  valkey-server --port "$port" --dir "/tmp/valkey-$port" --cluster-enabled yes --save '' --daemonize yes
  for attempt in $(seq 1 20); do
    if valkey-cli -e -p "$port" PING 2>/dev/null | grep -q '^PONG$'; then
      break
    fi
    if [ "$attempt" = 20 ]; then exit 1; fi
    sleep 1
  done
done
valkey-cli -e --cluster create 127.0.0.1:7000 127.0.0.1:7001 127.0.0.1:7002 --cluster-yes
for attempt in $(seq 1 60); do
  if valkey-cli -e -p 7000 CLUSTER INFO | grep -q '^cluster_state:ok'; then
    echo "M0 cluster ready"
    exec tail -f /dev/null
  fi
  sleep 1
done
exit 1
`
	cluster, err := testcontainers.Run(t.Context(), harness.ValkeyTestImage,
		testcontainers.WithEntrypoint("sh", "-ec"),
		testcontainers.WithCmd(startCluster),
		testcontainers.WithWaitStrategy(wait.ForLog("M0 cluster ready").WithStartupTimeout(90*time.Second)),
	)
	testcontainers.CleanupContainer(t, cluster, testcontainers.StopTimeout(0))
	if err != nil {
		t.Fatal(err)
	}
	run := func(args ...string) (int, string) {
		t.Helper()
		command := append([]string{"valkey-cli", "-e", "-p", "7000"}, args...)
		code, reader, err := cluster.Exec(t.Context(), command)
		if err != nil {
			t.Fatal(err)
		}
		output, err := io.ReadAll(reader)
		if err != nil {
			t.Fatal(err)
		}
		return code, string(output)
	}
	for _, check := range []struct {
		args []string
		want string
	}{
		{[]string{"PING"}, "PONG"},
		{[]string{"CLUSTER", "INFO"}, "cluster_known_nodes:3"},
	} {
		if code, out := run(check.args...); code != 0 || !strings.Contains(out, check.want) {
			t.Fatalf("%v: exit=%d output=%q, want %q", check.args, code, out, check.want)
		}
	}
	if code, out := run("MGET", "{m0:first}:key", "{m0:second}:key"); code == 0 || !strings.Contains(out, "CROSSSLOT") {
		t.Fatalf("cross-slot MGET: exit=%d output=%q", code, out)
	}
	t.Log("three-node Valkey Cluster: PING succeeded and a cross-slot request failed with CROSSSLOT")
}
