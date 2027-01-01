package main

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
	"github.com/GroepOnline/Smart-load-orchestra/internal/workerlease"
)

type memLeaseRecord struct {
	holder    string
	fence     int64
	lastFence int64
	expiresAt time.Time
	held      bool
}

type memLeaseStore struct {
	mu      sync.Mutex
	records map[string]*memLeaseRecord
	nowFn   func() time.Time
}

func newMemLeaseStore() *memLeaseStore {
	return &memLeaseStore{
		records: make(map[string]*memLeaseRecord),
		nowFn:   func() time.Time { return time.Now().UTC() },
	}
}

func (s *memLeaseStore) AcquireNext(_ context.Context, key, holderID string, expiresAt time.Time) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec := s.records[key]
	if rec == nil {
		rec = &memLeaseRecord{}
		s.records[key] = rec
	}
	if rec.held && rec.expiresAt.After(s.nowFn()) {
		return 0, redisstore.ErrLeaseHeld
	}
	rec.lastFence++
	rec.fence = rec.lastFence
	rec.holder = holderID
	rec.expiresAt = expiresAt
	rec.held = true
	return rec.fence, nil
}

func (s *memLeaseStore) Renew(_ context.Context, key, holderID string, fenceToken int64, expiresAt time.Time) error {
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
	if !rec.expiresAt.After(s.nowFn()) {
		return domain.ErrLeaseExpired
	}
	rec.expiresAt = expiresAt
	return nil
}

func (s *memLeaseStore) Release(_ context.Context, key, holderID string, fenceToken int64) error {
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
	rec.held = false
	rec.holder = ""
	return nil
}

func (s *memLeaseStore) isHeld(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec := s.records[key]
	return rec != nil && rec.held && rec.expiresAt.After(s.nowFn())
}

func TestRunLeasedPeriodicWorkerSingleLeaderAndGracefulRelease(t *testing.T) {
	keys := []string{
		workerlease.KeyControlScheduler,
		workerlease.KeyControlMaintenance,
		workerlease.KeyNodeReaper,
		workerlease.KeySnapshotPush,
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	for _, leaseKey := range keys {
		t.Run(leaseKey, func(t *testing.T) {
			store := newMemLeaseStore()
			var runsA, runsB atomic.Int32
			aRan := make(chan struct{})
			var aOnce sync.Once

			groupA := newBackgroundWorkerGroup(context.Background())
			groupB := newBackgroundWorkerGroup(context.Background())

			runLeasedPeriodicWorker(groupA, "replica-a", leaseKey, 5*time.Millisecond, 500*time.Millisecond, store, logger, func(context.Context) {
				if runsA.Add(1) >= 2 {
					aOnce.Do(func() { close(aRan) })
				}
			})

			select {
			case <-aRan:
			case <-time.After(2 * time.Second):
				_ = groupA.Shutdown(context.Background())
				t.Fatal("replica-a never executed")
			}

			// Start replica-b while replica-a holds the lease.
			runLeasedPeriodicWorker(groupB, "replica-b", leaseKey, 5*time.Millisecond, 500*time.Millisecond, store, logger, func(context.Context) {
				runsB.Add(1)
			})
			time.Sleep(30 * time.Millisecond)
			if got := runsB.Load(); got != 0 {
				_ = groupA.Shutdown(context.Background())
				_ = groupB.Shutdown(context.Background())
				t.Fatalf("replica-b executed %d times while replica-a held %s", got, leaseKey)
			}

			// Graceful shutdown of replica-a releases the lease so replica-b takes over immediately.
			if err := groupA.Shutdown(context.Background()); err != nil {
				_ = groupB.Shutdown(context.Background())
				t.Fatalf("groupA.Shutdown: %v", err)
			}

			deadline := time.Now().Add(2 * time.Second)
			for time.Now().Before(deadline) && runsB.Load() == 0 {
				time.Sleep(5 * time.Millisecond)
			}
			if runsB.Load() == 0 {
				_ = groupB.Shutdown(context.Background())
				t.Fatalf("replica-b did not take over %s after replica-a released", leaseKey)
			}

			if err := groupB.Shutdown(context.Background()); err != nil {
				t.Fatalf("groupB.Shutdown: %v", err)
			}
			if store.isHeld(leaseKey) {
				t.Fatalf("lease %s still held after both replicas shut down", leaseKey)
			}
		})
	}
}

func TestSinglePlaneServeStartsCleanlyWithSnapshotPushEnabled(t *testing.T) {
	secret := testSnapshotSigningSecret("split-plane-serve-secret-32bytes")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	pushCfg := snapshotPushConfig{
		Enabled:               true,
		Endpoint:              srv.URL + "/v1/projects/prod/provider-snapshots",
		ScopeKey:              "orchestra-split",
		Secrets:               []string{secret},
		Interval:              50 * time.Millisecond,
		Timeout:               time.Second,
		AllowInsecureLoopback: true,
	}

	for _, plane := range []string{domain.Control, domain.Node, domain.Telemetry} {
		t.Run("single-plane-"+plane, func(t *testing.T) {
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = ln.Close() }()

			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() {
				done <- serve(ctx, ln, serverConfig{
					planes:       []string{plane},
					level:        slog.LevelError,
					shutdown:     time.Second,
					contract:     validTestContract(),
					snapshotPush: pushCfg,
					handlers: planeHandlers{
						snapshotPlaneHandlers: snapshotPlaneHandlers{
							snapshotEntityStore: &stubSnapshotEntityReader{},
						},
						controlMaintenanceHandlers: controlMaintenanceHandlers{
							controlMaxPageLimit: 100,
							workerLeaseStore:    newMemLeaseStore(),
							workerLeaseWindow:   time.Second,
						},
					},
				})
			}()

			time.Sleep(40 * time.Millisecond)
			cancel()
			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("serve(--planes %s) with snapshot push enabled = %v; want nil", plane, err)
				}
			case <-time.After(2 * time.Second):
				t.Fatalf("serve(--planes %s) did not shut down cleanly", plane)
			}
		})
	}
}

type sharedMonotonicSeqAlloc struct {
	mu   sync.Mutex
	last int64
}

func (a *sharedMonotonicSeqAlloc) NextSequence(_ context.Context, _, _ string, now time.Time) (int64, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	next := now.UTC().UnixMilli()
	if next <= a.last {
		next = a.last + 1
	}
	a.last = next
	return next, nil
}

func TestSnapshotPushFailoverEmitsStrictlyIncreasingSequenceWithLaggingClock(t *testing.T) {
	store := newMemLeaseStore()
	seqAlloc := &sharedMonotonicSeqAlloc{}
	secret := testSnapshotSigningSecret("failover-seq-secret-32bytes!!!!!")

	var mu sync.Mutex
	var seqs []int64
	var firstPushed atomic.Bool
	firstDone := make(chan struct{})
	var firstOnce sync.Once
	secondDone := make(chan struct{})
	var secondOnce sync.Once

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var env webhook.SnapshotEnvelope
		if err := json.Unmarshal(body, &env); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mu.Lock()
		seqs = append(seqs, env.SequenceID)
		mu.Unlock()
		if !firstPushed.Load() {
			firstPushed.Store(true)
			firstOnce.Do(func() { close(firstDone) })
		} else {
			secondOnce.Do(func() { close(secondDone) })
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	leaderTime := time.Date(2026, 12, 28, 16, 0, 0, 0, time.UTC)
	laggingTime := leaderTime.Add(-2 * time.Minute)
	collect := func(context.Context) (any, error) { return map[string]any{"ok": true}, nil }

	emitterA, err := webhook.NewSnapshotEmitter(webhook.SnapshotEmitterConfig{
		Enabled:               true,
		Endpoint:              srv.URL + "/v1/projects/p/provider-snapshots",
		Provider:              snapshotPushProvider,
		ScopeKey:              "prod",
		Secrets:               []string{secret},
		Timeout:               time.Second,
		AllowInsecureLoopback: true,
		Now:                   func() time.Time { return leaderTime },
		SequenceAllocator:     seqAlloc,
	})
	if err != nil {
		t.Fatal(err)
	}
	emitterB, err := webhook.NewSnapshotEmitter(webhook.SnapshotEmitterConfig{
		Enabled:               true,
		Endpoint:              srv.URL + "/v1/projects/p/provider-snapshots",
		Provider:              snapshotPushProvider,
		ScopeKey:              "prod",
		Secrets:               []string{secret},
		Timeout:               time.Second,
		AllowInsecureLoopback: true,
		Now:                   func() time.Time { return laggingTime },
		SequenceAllocator:     seqAlloc,
	})
	if err != nil {
		t.Fatal(err)
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	workersA := newBackgroundWorkerGroup(context.Background())
	startSnapshotPushMaintenance(workersA, logger, planeHandlers{
		snapshotPlaneHandlers: snapshotPlaneHandlers{
			snapshotEmitter:      emitterA,
			snapshotCollector:    collect,
			snapshotPushInterval: 5 * time.Millisecond,
		},
		controlMaintenanceHandlers: controlMaintenanceHandlers{
			workerLeaseStore:  store,
			workerLeaseWindow: 500 * time.Millisecond,
		},
	})

	select {
	case <-firstDone:
	case <-time.After(2 * time.Second):
		_ = workersA.Shutdown(context.Background())
		t.Fatal("leader A never pushed snapshot")
	}
	if err := workersA.Shutdown(context.Background()); err != nil {
		t.Fatalf("workersA.Shutdown: %v", err)
	}

	workersB := newBackgroundWorkerGroup(context.Background())
	startSnapshotPushMaintenance(workersB, logger, planeHandlers{
		snapshotPlaneHandlers: snapshotPlaneHandlers{
			snapshotEmitter:      emitterB,
			snapshotCollector:    collect,
			snapshotPushInterval: 5 * time.Millisecond,
		},
		controlMaintenanceHandlers: controlMaintenanceHandlers{
			workerLeaseStore:  store,
			workerLeaseWindow: 500 * time.Millisecond,
		},
	})
	select {
	case <-secondDone:
	case <-time.After(2 * time.Second):
		_ = workersB.Shutdown(context.Background())
		t.Fatal("standby B never took over snapshot push")
	}
	if err := workersB.Shutdown(context.Background()); err != nil {
		t.Fatalf("workersB.Shutdown: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(seqs) < 2 {
		t.Fatalf("expected >= 2 snapshots across failover, got %v", seqs)
	}
	for i := 1; i < len(seqs); i++ {
		if seqs[i] <= seqs[i-1] {
			t.Fatalf("sequence_id did not strictly increase across failover: %v", seqs)
		}
	}
}
