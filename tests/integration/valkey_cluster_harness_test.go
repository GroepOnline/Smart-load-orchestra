//go:build integration

package integration

import (
	"fmt"
	"os"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/tests/integration/harness"
)

var sharedA14Cluster harness.SharedValkeyCluster

func TestMain(m *testing.M) {
	code := m.Run()
	if err := sharedA14Cluster.Close(); err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "terminate shared A14 cluster: %v\n", err)
		if code == 0 {
			code = 1
		}
	}
	os.Exit(code)
}
