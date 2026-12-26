//go:build integration

package harness

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/testcontainers/testcontainers-go"
)

// SharedValkey manages a lazily started standalone ValkeyInstance shared across
// sequential tests in a package. Callers acquire exclusive access via Start(t),
// which resets state with FLUSHALL SYNC before returning, and terminate the
// container from TestMain via Close().
type SharedValkey struct {
	mu       sync.Mutex
	instance *ValkeyInstance
}

// Start acquires exclusive access to the shared Valkey instance, lazily
// starting it on first use and resetting all data with FLUSHALL SYNC and a
// DBSIZE == 0 check before returning its loopback endpoint.
func (s *SharedValkey) Start(t *testing.T) string {
	t.Helper()
	s.mu.Lock()
	t.Cleanup(s.mu.Unlock)
	if s.instance == nil {
		startCtx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		instance, err := RunValkeyInstance(startCtx)
		cancel()
		if err != nil {
			t.Fatalf("start shared valkey: %v", err)
		}
		s.instance = &instance
	}
	resetSharedValkey(t, s.instance.Endpoint)
	return s.instance.Endpoint
}

// Close terminates the shared Valkey container with StopTimeout(0) if it has
// been started.
func (s *SharedValkey) Close() error {
	s.mu.Lock()
	instance := s.instance
	s.instance = nil
	s.mu.Unlock()
	if instance == nil || instance.Container == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	return instance.Container.Terminate(ctx, testcontainers.StopTimeout(0))
}

func resetSharedValkey(t *testing.T, addr string) {
	t.Helper()
	client := redis.NewClient(&redis.Options{Addr: addr})
	var errs []error
	if err := client.Do(t.Context(), "FLUSHALL", "SYNC").Err(); err != nil {
		errs = append(errs, fmt.Errorf("flushall sync: %w", err))
	} else if keys, err := client.Do(t.Context(), "DBSIZE").Int(); err != nil {
		errs = append(errs, fmt.Errorf("dbsize: %w", err))
	} else if keys != 0 {
		errs = append(errs, fmt.Errorf("dbsize = %d, want 0", keys))
	}
	if err := client.Close(); err != nil {
		errs = append(errs, fmt.Errorf("close reset client: %w", err))
	}
	if err := errors.Join(errs...); err != nil {
		t.Fatalf("reset shared valkey: %v", err)
	}
}
