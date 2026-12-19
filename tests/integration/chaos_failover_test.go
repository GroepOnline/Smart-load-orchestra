//go:build integration

package integration

import (
	"context"
	_ "embed"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/GroepOnline/Smart-load-orchestra/tests/integration/harness"
)

//go:embed testdata/m7_valkey_failover.sh
var m7FailoverScript string

// TestM7ValkeyReplicaTakeover runs without Docker host ports or any production
// endpoints. All commands are scoped to the six loopback-only fixture children.
func TestM7ValkeyReplicaTakeover(t *testing.T) {
	const passed = "M7 Valkey replica takeover verified:"
	c, err := testcontainers.Run(t.Context(), harness.ValkeyTestImage,
		testcontainers.WithEntrypoint("sh", "-ec"),
		testcontainers.WithCmd(m7FailoverScript+"\ncleanup\ntrap - EXIT\nexec tail -f /dev/null"),
		testcontainers.WithWaitStrategyAndDeadline(120*time.Second, wait.ForLog(passed).WithStartupTimeout(120*time.Second)),
	)
	if c != nil {
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			if err := c.Terminate(ctx, testcontainers.StopTimeout(0)); err != nil {
				t.Errorf("terminate disposable Valkey takeover fixture: %v", err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
}
