//go:build integration

package control

import (
	"context"
	"os"
	"sync"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/tests/integration/harness"
	"github.com/testcontainers/testcontainers-go"
)

var sharedMigrationValkey struct {
	once      sync.Once
	endpoint  string
	container testcontainers.Container
	err       error
}

var migrationStoreMu sync.Mutex

func TestMain(m *testing.M) {
	code := m.Run()
	if sharedMigrationValkey.container != nil {
		_ = sharedMigrationValkey.container.Terminate(context.Background())
	}
	os.Exit(code)
}

func sharedMigrationValkeyEndpoint(t *testing.T) string {
	t.Helper()
	sharedMigrationValkey.once.Do(func() {
		instance, err := harness.RunValkeyInstance(context.Background())
		if err != nil {
			sharedMigrationValkey.err = err
			return
		}
		sharedMigrationValkey.endpoint = instance.Endpoint
		sharedMigrationValkey.container = instance.Container
	})
	if sharedMigrationValkey.err != nil {
		t.Fatalf("start shared migration valkey: %v", sharedMigrationValkey.err)
	}
	return sharedMigrationValkey.endpoint
}
