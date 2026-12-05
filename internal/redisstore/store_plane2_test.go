package redisstore

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// TestProjectHeartbeatAndAppendAttemptLogs covers the plane-2 store methods that
// live dispatch depends on: pinned capacity projection and the atomically
// bounded log append, including their input and storage-limit guards.
func TestProjectHeartbeatAndAppendAttemptLogs(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	env.seedSystem(t, "p1", "s1", "online")
	env.seedAttempt(t, "p1", "a1", "offered", "jit_ephemeral")

	fence, _, err := env.store.ClaimAttempt(ctx, "p1", "s1", "a1", 20*time.Second, Pin{})
	if err != nil {
		t.Fatalf("claim: %v", err)
	}

	disk := int64(4096)
	resources := domain.Resources{CPUMillis: 2000, MemoryBytes: 8192, DiskBytes: &disk}
	if err := env.store.ProjectHeartbeat(ctx, "p1", "s1", domain.SystemOnline, 2, resources, Pin{}); err != nil {
		t.Fatalf("project heartbeat: %v", err)
	}
	sysKey, err := PoolSystemKey("p1", "s1")
	if err != nil {
		t.Fatal(err)
	}
	env.fake.mu.Lock()
	sysHash := env.fake.hash(sysKey)
	slots, status := sysHash["available_slots"], sysHash["status"]
	env.fake.mu.Unlock()
	if slots != "2" || status != string(domain.SystemOnline) {
		t.Fatalf("projected slots=%q status=%q", slots, status)
	}

	badResources := domain.Resources{CPUMillis: 0, MemoryBytes: 1}
	if err := env.store.ProjectHeartbeat(ctx, "p1", "s1", domain.SystemOnline, 1, badResources, Pin{}); !errors.Is(err, ErrBadInput) {
		t.Fatalf("invalid resources err=%v", err)
	}
	zeroDisk := int64(0)
	badDisk := domain.Resources{CPUMillis: 1, MemoryBytes: 1, DiskBytes: &zeroDisk}
	if err := env.store.ProjectHeartbeat(ctx, "p1", "s1", domain.SystemOnline, 1, badDisk, Pin{}); !errors.Is(err, ErrBadInput) {
		t.Fatalf("invalid disk err=%v", err)
	}
	if err := env.store.ProjectHeartbeat(ctx, "p1", "s1", "", 1, resources, Pin{}); !errors.Is(err, ErrBadInput) {
		t.Fatalf("missing status err=%v", err)
	}

	if err := env.store.AppendAttemptLogs(ctx, "p1", "s1", "a1", fence, 0, []string{"one", "two"}, 8, time.Minute, Pin{}); err != nil {
		t.Fatalf("append logs: %v", err)
	}
	if err := env.store.AppendAttemptLogs(ctx, "p1", "s1", "a1", fence, 2, []string{"x", "y"}, 3, time.Minute, Pin{}); !errors.Is(err, ErrLogLimit) {
		t.Fatalf("log limit err=%v", err)
	}
	if err := env.store.AppendAttemptLogs(ctx, "p1", "s1", "a1", 0, 0, []string{"x"}, 8, time.Minute, Pin{}); !errors.Is(err, ErrBadInput) {
		t.Fatalf("bad fence err=%v", err)
	}
	if err := env.store.AppendAttemptLogs(ctx, "p1", "s1", "a1", fence, 0, nil, 8, time.Minute, Pin{}); !errors.Is(err, ErrBadInput) {
		t.Fatalf("empty messages err=%v", err)
	}
}
