//go:build integration

package node

import (
	"fmt"
	"os"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/tests/integration/harness"
)

var sharedNodeValkey harness.SharedValkey

func TestMain(m *testing.M) {
	code := m.Run()
	if err := sharedNodeValkey.Close(); err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "terminate shared node valkey: %v\n", err)
		if code == 0 {
			code = 1
		}
	}
	os.Exit(code)
}

func startValkey(t *testing.T) string {
	t.Helper()
	return sharedNodeValkey.Start(t)
}
