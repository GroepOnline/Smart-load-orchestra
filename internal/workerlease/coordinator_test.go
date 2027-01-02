package workerlease_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/workerlease"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

type fakeLeaseRecord struct {
	holder    string
	fence     int64
	lastFence int64
	expiresAt time.Time
	held      bool
}

type fakeLeaseStore struct {
	mu       sync.Mutex
	clock    *fakeClock
	records  map[string]*fakeLeaseRecord
	renewErr error
	acqErr   error
	relErr   error
}

func newFakeLeaseStore(clock *fakeClock) *fakeLeaseStore {
	return &fakeLeaseStore{
		clock:   clock,
		records: make(map[string]*fakeLeaseRecord),
	}
}

func (s *fakeLeaseStore) AcquireNext(_ context.Context, key, holderID string, expiresAt time.Time) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.acqErr != nil {
		return 0, s.acqErr
	}
	rec := s.records[key]
	if rec == nil {
		rec = &fakeLeaseRecord{}
		s.records[key] = rec
	}
	now := s.clock.Now()
	if rec.held && rec.expiresAt.After(now) {
		return 0, redisstore.ErrLeaseHeld
	}
	rec.lastFence++
	rec.fence = rec.lastFence
	rec.holder = holderID
	rec.expiresAt = expiresAt
	rec.held = true
	return rec.fence, nil
}

func (s *fakeLeaseStore) Renew(_ context.Context, key, holderID string, fenceToken int64, expiresAt time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.renewErr != nil {
		return s.renewErr
	}
	rec := s.records[key]
	if rec == nil || !rec.held {
		return redisstore.ErrNoLease
	}
	if rec.fence != fenceToken {
		return redisstore.ErrFenceMismatch
	}
	if rec.holder != holderID {
		return redisstore.ErrNotHolder
	}
	if !rec.expiresAt.After(s.clock.Now()) {
		return domain.ErrLeaseExpired
	}
	rec.expiresAt = expiresAt
	return nil
}

func (s *fakeLeaseStore) Release(_ context.Context, key, holderID string, fenceToken int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.relErr != nil {
		return s.relErr
	}
	rec := s.records[key]
	if rec == nil || !rec.held {
		return redisstore.ErrNoLease
	}
	if rec.fence != fenceToken {
		return redisstore.ErrFenceMismatch
	}
	if rec.holder != holderID {
		return redisstore.ErrNotHolder
	}
	if !rec.expiresAt.After(s.clock.Now()) {
		return domain.ErrLeaseExpired
	}
	rec.held = false
	rec.holder = ""
	return nil
}

func (s *fakeLeaseStore) Verify(_ context.Context, key, holderID string, fenceToken int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec := s.records[key]
	if rec == nil || !rec.held {
		return redisstore.ErrNoLease
	}
	if rec.fence != fenceToken {
		return redisstore.ErrFenceMismatch
	}
	if rec.holder != holderID {
		return redisstore.ErrNotHolder
	}
	if !rec.expiresAt.After(s.clock.Now()) {
		return domain.ErrLeaseExpired
	}
	return nil
}

func TestCoordinatorValidationAndHolderID(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)}
	store := newFakeLeaseStore(clock)

	if _, err := workerlease.New(nil, workerlease.Config{Key: workerlease.KeyNodeReaper, HolderID: "a", LeaseWindow: time.Second}); err == nil {
		t.Fatal("expected error for nil store")
	}
	for _, badKey := range []string{"", "deploy:prod", "worker:only", "worker:a:b:c", "worker::duty", "worker:node:"} {
		if _, err := workerlease.New(store, workerlease.Config{Key: badKey, HolderID: "a", LeaseWindow: time.Second}); err == nil {
			t.Fatalf("expected error for invalid key %q", badKey)
		}
	}
	if _, err := workerlease.New(store, workerlease.Config{Key: workerlease.KeyNodeReaper, HolderID: "  ", LeaseWindow: time.Second}); err == nil {
		t.Fatal("expected error for blank holder_id")
	}
	if _, err := workerlease.New(store, workerlease.Config{Key: workerlease.KeyNodeReaper, HolderID: "a", LeaseWindow: 0}); err == nil {
		t.Fatal("expected error for zero lease window")
	}

	if id := workerlease.NewHolderID(""); !strings.HasPrefix(id, "chef-server:") {
		t.Fatalf("unexpected default holder id %q", id)
	}
	if id := workerlease.NewHolderID("custom"); !strings.HasPrefix(id, "custom:") {
		t.Fatalf("unexpected custom holder id %q", id)
	}
}

func TestCoordinatorSingleLeaderAndFailover(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)}
	store := newFakeLeaseStore(clock)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	coordA, err := workerlease.New(store, workerlease.Config{
		Key:         workerlease.KeySnapshotPush,
		HolderID:    "replica-a",
		LeaseWindow: 10 * time.Second,
		Clock:       clock,
		Logger:      logger,
	})
	if err != nil {
		t.Fatal(err)
	}
	coordB, err := workerlease.New(store, workerlease.Config{
		Key:         workerlease.KeySnapshotPush,
		HolderID:    "replica-b",
		LeaseWindow: 10 * time.Second,
		Clock:       clock,
		Logger:      logger,
	})
	if err != nil {
		t.Fatal(err)
	}

	if coordA.Key() != workerlease.KeySnapshotPush || coordA.HolderID() != "replica-a" {
		t.Fatalf("unexpected metadata: key=%q holder=%q", coordA.Key(), coordA.HolderID())
	}

	ctx := context.Background()
	var runsA, runsB atomic.Int32
	if !coordA.RunIfLeader(ctx, func(context.Context) { runsA.Add(1) }) {
		t.Fatal("replica-a expected to acquire leadership")
	}
	if coordA.FenceToken() != 1 {
		t.Fatalf("replica-a fence = %d; want 1", coordA.FenceToken())
	}
	if coordB.RunIfLeader(ctx, func(context.Context) { runsB.Add(1) }) {
		t.Fatal("replica-b must not run while replica-a holds lease")
	}
	if coordB.FenceToken() != 0 {
		t.Fatalf("replica-b fence = %d; want 0", coordB.FenceToken())
	}

	// Renew extends lease without incrementing fence.
	clock.Advance(5 * time.Second)
	if !coordA.RunIfLeader(ctx, func(context.Context) { runsA.Add(1) }) {
		t.Fatal("replica-a expected to renew lease")
	}
	if coordA.FenceToken() != 1 {
		t.Fatalf("replica-a fence after renew = %d; want 1", coordA.FenceToken())
	}

	// Expire lease so replica-b takes over with fence 2.
	clock.Advance(11 * time.Second)
	if !coordB.RunIfLeader(ctx, func(context.Context) { runsB.Add(1) }) {
		t.Fatal("replica-b expected to acquire expired lease")
	}
	if coordB.FenceToken() != 2 {
		t.Fatalf("replica-b fence = %d; want 2", coordB.FenceToken())
	}

	// Stale replica-a detects lease loss and does not run.
	if coordA.RunIfLeader(ctx, func(context.Context) { runsA.Add(1) }) {
		t.Fatal("stale replica-a must not run after replica-b takeover")
	}
	if coordA.FenceToken() != 0 {
		t.Fatalf("replica-a fence after loss = %d; want 0", coordA.FenceToken())
	}

	// Graceful release allows immediate handoff back to replica-a with fence 3.
	if err := coordB.Release(ctx); err != nil {
		t.Fatalf("replica-b Release: %v", err)
	}
	if err := coordB.Release(ctx); err != nil {
		t.Fatalf("idempotent Release: %v", err)
	}
	if !coordA.RunIfLeader(ctx, func(context.Context) { runsA.Add(1) }) {
		t.Fatal("replica-a expected to acquire released lease")
	}
	if coordA.FenceToken() != 3 {
		t.Fatalf("replica-a fence after handoff = %d; want 3", coordA.FenceToken())
	}
	if runsA.Load() != 3 || runsB.Load() != 1 {
		t.Fatalf("runsA=%d runsB=%d; want 3 and 1", runsA.Load(), runsB.Load())
	}
}

func TestCoordinatorTransientRenewErrorPreservesHandle(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)}
	store := newFakeLeaseStore(clock)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	coord, err := workerlease.New(store, workerlease.Config{
		Key:         workerlease.KeyControlMaintenance,
		HolderID:    "replica-a",
		LeaseWindow: 10 * time.Second,
		Clock:       clock,
		Logger:      logger,
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	if !coord.EnsureLeadership(ctx) {
		t.Fatal("expected initial acquire")
	}

	store.mu.Lock()
	store.renewErr = errors.New("valkey timeout")
	store.mu.Unlock()

	if coord.EnsureLeadership(ctx) {
		t.Fatal("expected false on transient renew error")
	}
	if coord.FenceToken() != 1 {
		t.Fatalf("expected fence handle preserved on transient error, got %d", coord.FenceToken())
	}

	store.mu.Lock()
	store.renewErr = nil
	store.mu.Unlock()

	if !coord.EnsureLeadership(ctx) {
		t.Fatal("expected renewal to succeed once transient error clears")
	}
	if coord.FenceToken() != 1 {
		t.Fatalf("expected same fence 1 after recovery, got %d", coord.FenceToken())
	}

	// Expire lease before Release: Release must treat expired lease as converged (nil).
	clock.Advance(15 * time.Second)
	if err := coord.Release(ctx); err != nil {
		t.Fatalf("Release on expired lease = %v; want nil", err)
	}
}
