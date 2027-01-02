package serverapp

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redistest"
	"github.com/GroepOnline/Smart-load-orchestra/internal/retention"
	"github.com/GroepOnline/Smart-load-orchestra/internal/workerlease"
)

func TestResolveWorkerLeaseWindowBoundedFailoverTTL(t *testing.T) {
	defaultTTL := time.Duration(defaultScheduleLeaseWindowMS) * time.Millisecond
	if got := resolveWorkerLeaseWindow(10*time.Minute, defaultTTL); got != defaultTTL {
		t.Fatalf("resolveWorkerLeaseWindow(10m, 15s) = %v; want %v", got, defaultTTL)
	}
	if got := resolveWorkerLeaseWindow(10*time.Minute, 0); got != defaultTTL {
		t.Fatalf("resolveWorkerLeaseWindow(10m, 0) = %v; want %v", got, defaultTTL)
	}
	if got := resolveWorkerLeaseWindow(10*time.Minute, 5*time.Second); got != 5*time.Second {
		t.Fatalf("resolveWorkerLeaseWindow(10m, 5s) = %v; want 5s", got)
	}
}

func TestSlowIntervalLeaderCrashFailsOverWithinOneTTL(t *testing.T) {
	store := newMemLeaseStore()
	leaseWindow := 120 * time.Millisecond
	slowInterval := 10 * time.Minute
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	// Leader A acquires with a 10-minute interval and bounded 120ms failover TTL,
	// then "crashes" without calling Release.
	coordA, err := workerlease.New(store, workerlease.Config{
		Key:         workerlease.KeyControlRetention,
		HolderID:    "leader-a",
		LeaseWindow: resolveWorkerLeaseWindow(slowInterval, leaseWindow),
		Clock:       systemClock{},
		Logger:      logger,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !coordA.EnsureLeadership(context.Background()) {
		t.Fatal("leader-a failed to acquire initial lease")
	}

	// Standby B polls and must take over within one bounded TTL (well under slowInterval).
	var standbyRan atomic.Bool
	standbyGroup := newBackgroundWorkerGroup(context.Background())
	start := time.Now()
	runLeasedPeriodicWorker(standbyGroup, "retention_maintenance", workerlease.KeyControlRetention, 15*time.Millisecond, leaseWindow, store, logger, func(context.Context, func(context.Context) error) {
		standbyRan.Store(true)
	})
	defer func() { _ = standbyGroup.Shutdown(context.Background()) }()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && !standbyRan.Load() {
		time.Sleep(10 * time.Millisecond)
	}
	elapsed := time.Since(start)
	if !standbyRan.Load() {
		t.Fatal("standby failed to take over after leader crash")
	}
	if elapsed > time.Second {
		t.Fatalf("failover took %v; expected bounded failover near %v", elapsed, leaseWindow)
	}
}

type staticClock struct {
	now time.Time
}

func (c *staticClock) Now() time.Time { return c.now }

type countingReaper struct {
	eventCalls atomic.Int32
	traceCalls atomic.Int32
}

func (r *countingReaper) ReapEvents(_ context.Context, _ redisstore.EventRetentionConfig, _ int) (redisstore.EventReapResult, error) {
	r.eventCalls.Add(1)
	return redisstore.EventReapResult{}, nil
}

func (r *countingReaper) ReapDecisionTraces(_ context.Context, _ redisstore.DecisionTraceRetentionConfig, _ string, _ int) (int64, string, error) {
	r.traceCalls.Add(1)
	return 0, "", nil
}

func (r *countingReaper) Scan(_ context.Context, _ domain.EntityKind, _ string, _ int) ([]json.RawMessage, string, error) {
	return nil, "", nil
}

func TestStaleWorkerFenceRejectedInMaintenanceAndSnapshotPush(t *testing.T) {
	specs := make([]redistest.ScriptSpec, 0, len(redisstore.Scripts)+len(redisstore.ControlScripts))
	for _, s := range redisstore.Scripts {
		specs = append(specs, redistest.ScriptSpec{Name: s.Name, SHA: s.SHA})
	}
	for _, s := range redisstore.ControlScripts {
		specs = append(specs, redistest.ScriptSpec{Name: s.Name, SHA: s.SHA})
	}
	srv := redistest.NewServer(t, specs...)
	client := redis.NewClient(&redis.Options{Addr: srv.Addr})
	t.Cleanup(func() { _ = client.Close() })

	clk := &staticClock{now: time.Now().UTC()}
	pin := redisstore.NewStandalonePin(client)
	leaseStore, err := redisstore.NewExclusiveLeaseStore(pin, clk, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}

	metrics := workerlease.NewMetrics()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	ctx := context.Background()

	// Acquire fence N=1 for leader-a on retention, expire it, then let leader-b acquire N+1=2.
	acquireLeader := func(key string) *workerlease.Coordinator {
		t.Helper()
		c, err := workerlease.New(leaseStore, workerlease.Config{
			Key: key, HolderID: "leader-a", LeaseWindow: 15 * time.Second, Clock: clk, Logger: logger, Metrics: metrics,
		})
		if err != nil {
			t.Fatal(err)
		}
		if !c.EnsureLeadership(ctx) || c.FenceToken() != 1 {
			t.Fatalf("first leader failed to acquire %s", key)
		}
		return c
	}
	retCoord := acquireLeader(workerlease.KeyControlRetention)
	staleRetentionCtx := workerlease.WithFence(ctx, workerlease.Fence{
		Key:       workerlease.KeyControlRetention,
		HolderID:  "leader-a",
		Token:     retCoord.FenceToken(),
		ExpiresAt: clk.Now().Add(time.Minute),
	})
	clk.now = clk.now.Add(20 * time.Second)
	fence2, err := leaseStore.AcquireNext(ctx, workerlease.KeyControlRetention, "leader-b", clk.Now().Add(15*time.Second))
	if err != nil || fence2 != 2 {
		t.Fatalf("AcquireNext(retention, b) = (%d, %v)", fence2, err)
	}

	reaper := &countingReaper{}
	sweeper := retention.NewSweeper(reaper, nil, redisstore.Pin{}, retention.WorkerConfig{
		Interval:  time.Second,
		BatchSize: 10,
	}, observability.NewRetentionMetrics(), clk)
	sweeper.Configure(logger, nil)
	sweeper.RunPass(staleRetentionCtx, retCoord.NewFenceGuard(logger, "retention_maintenance"))

	if reaper.eventCalls.Load() != 0 || reaper.traceCalls.Load() != 0 {
		t.Fatalf("stale retention worker executed writes: events=%d traces=%d", reaper.eventCalls.Load(), reaper.traceCalls.Load())
	}

	// Same check for snapshot_push: stale fence N=1 rejected before sequence allocation & HTTP egress.
	snapCoord := acquireLeader(workerlease.KeySnapshotPush)
	staleSnapCtx := workerlease.WithFence(ctx, workerlease.Fence{
		Key:       workerlease.KeySnapshotPush,
		HolderID:  "leader-a",
		Token:     snapCoord.FenceToken(),
		ExpiresAt: clk.Now().Add(time.Minute),
	})
	clk.now = clk.now.Add(20 * time.Second)
	if _, err := leaseStore.AcquireNext(ctx, workerlease.KeySnapshotPush, "leader-b", clk.Now().Add(15*time.Second)); err != nil {
		t.Fatalf("AcquireNext(snapshot, b): %v", err)
	}

	var httpCalls atomic.Int32
	httpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		httpCalls.Add(1)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer httpSrv.Close()

	emitter, err := newSnapshotEmitterWithFence(snapshotPushConfig{
		Enabled:               true,
		Endpoint:              httpSrv.URL + "/v1/projects/prod/provider-snapshots",
		ScopeKey:              "prod",
		Secrets:               []string{testSnapshotSigningSecret("stale-fence-snapshot-secret-32b!")},
		Timeout:               time.Second,
		AllowInsecureLoopback: true,
	}, &sharedMonotonicSeqAlloc{}, snapCoord.NewFenceGuard(logger, "snapshot_push"))
	if err != nil {
		t.Fatal(err)
	}

	if _, err := emitter.Push(staleSnapCtx, map[string]any{"ok": true}); !errors.Is(err, workerlease.ErrLeaseLost) {
		t.Fatalf("stale snapshot Push err = %v; want ErrLeaseLost", err)
	}
	if httpCalls.Load() != 0 {
		t.Fatalf("stale snapshot worker sent %d HTTP requests", httpCalls.Load())
	}

	// Verify Prometheus exposition includes both fence rejection series.
	var prom strings.Builder
	metrics.WritePrometheus(ctx, &prom)
	body := prom.String()
	for _, want := range []string{
		`chef_orchestrator_worker_lease_fence_rejections_total{lease_key="worker:control:retention",boundary="retention_maintenance"}`,
		`chef_orchestrator_worker_lease_fence_rejections_total{lease_key="worker:snapshot:push",boundary="snapshot_push"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("missing metric %q in:\n%s", want, body)
		}
	}
}

type syncedClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *syncedClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *syncedClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func TestCoordinatorBoundGuardLongRenewedPassAndFailover(t *testing.T) {
	specs := make([]redistest.ScriptSpec, 0, len(redisstore.Scripts)+len(redisstore.ControlScripts))
	for _, s := range redisstore.Scripts {
		specs = append(specs, redistest.ScriptSpec{Name: s.Name, SHA: s.SHA})
	}
	for _, s := range redisstore.ControlScripts {
		specs = append(specs, redistest.ScriptSpec{Name: s.Name, SHA: s.SHA})
	}
	srv := redistest.NewServer(t, specs...)
	client := redis.NewClient(&redis.Options{Addr: srv.Addr})
	t.Cleanup(func() { _ = client.Close() })

	clk := &syncedClock{now: time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)}
	pin := redisstore.NewStandalonePin(client)
	leaseStore, err := redisstore.NewExclusiveLeaseStore(pin, clk, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}

	metrics := workerlease.NewMetrics()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	leaseWindow := 15 * time.Second

	coordA, err := workerlease.New(leaseStore, workerlease.Config{
		Key:         workerlease.KeyControlMaintenance,
		HolderID:    "leader-a",
		LeaseWindow: leaseWindow,
		Clock:       clk,
		Logger:      logger,
		Metrics:     metrics,
	})
	if err != nil {
		t.Fatal(err)
	}
	guard := coordA.NewFenceGuard(logger, "mutation_journal_maintenance")

	// Simulate a 6-step maintenance pass spanning 24s (> 15s initial LeaseWindow)
	// with explicit renewals keeping the lease alive in Valkey.
	var executedSteps atomic.Int32
	steps := make([]guardedMaintenanceStep, 6)
	for i := range steps {
		steps[i] = guardedMaintenanceStep{
			failMsg: "step failed",
			run: func(ctx context.Context) error {
				executedSteps.Add(1)
				clk.Advance(4 * time.Second)
				if !coordA.EnsureLeadership(ctx) {
					return errors.New("renewal failed")
				}
				return nil
			},
		}
	}

	if !coordA.RunIfLeader(context.Background(), func(passCtx context.Context) {
		runGuardedMaintenanceSteps(passCtx, guard, logger, steps)
	}) {
		t.Fatal("leader-a failed to run pass")
	}
	if got := executedSteps.Load(); got != 6 {
		t.Fatalf("executedSteps = %d; want 6 across 24s renewed pass", got)
	}

	// Verify retention Sweeper.RunPass succeeds past initial 15s expiry
	// and rejects trailing sub-pass after failover to leader-b.
	retCoord, err := workerlease.New(leaseStore, workerlease.Config{
		Key:         workerlease.KeyControlRetention,
		HolderID:    "leader-a",
		LeaseWindow: leaseWindow,
		Clock:       clk,
		Logger:      logger,
		Metrics:     metrics,
	})
	if err != nil {
		t.Fatal(err)
	}
	retGuard := retCoord.NewFenceGuard(logger, "retention_maintenance")
	reaper := &countingReaper{}
	sweeper := retention.NewSweeper(reaper, nil, redisstore.Pin{}, retention.WorkerConfig{
		Interval:  time.Second,
		BatchSize: 10,
	}, observability.NewRetentionMetrics(), clk)
	sweeper.Configure(logger, nil)

	if !retCoord.RunIfLeader(context.Background(), func(passCtx context.Context) {
		clk.Advance(10 * time.Second)
		if !retCoord.EnsureLeadership(passCtx) {
			t.Error("retention renewal failed")
			return
		}
		clk.Advance(10 * time.Second)
		if !retCoord.EnsureLeadership(passCtx) {
			t.Error("second retention renewal failed")
			return
		}
		// Now 20s past initial Fence.ExpiresAt (15s), but lease is renewed in Valkey.
		sweeper.RunPass(passCtx, retGuard)
	}) {
		t.Fatal("retention leader-a failed to run")
	}
	if reaper.eventCalls.Load() != 1 || reaper.traceCalls.Load() != 1 {
		t.Fatalf("renewed retention pass counts = (%d, %d); want (1, 1)", reaper.eventCalls.Load(), reaper.traceCalls.Load())
	}

	// Expire and fail over to leader-b; leader-a's coordinator guard must reject.
	staleFence, _ := retCoord.Fence()
	clk.Advance(20 * time.Second)
	if _, err := leaseStore.AcquireNext(context.Background(), workerlease.KeyControlRetention, "leader-b", clk.Now().Add(leaseWindow)); err != nil {
		t.Fatalf("leader-b AcquireNext: %v", err)
	}
	staleCtx := workerlease.WithFence(context.Background(), staleFence)
	sweeper.RunPass(staleCtx, retGuard)
	if reaper.eventCalls.Load() != 1 || reaper.traceCalls.Load() != 1 {
		t.Fatalf("stale leader-a executed after failover: counts = (%d, %d); want (1, 1)", reaper.eventCalls.Load(), reaper.traceCalls.Load())
	}
}

func TestRenewedWorkerPassExceedingTwoLeaseWindowsPassesFenceGuard(t *testing.T) {
	specs := make([]redistest.ScriptSpec, 0, len(redisstore.Scripts)+len(redisstore.ControlScripts))
	for _, s := range redisstore.Scripts {
		specs = append(specs, redistest.ScriptSpec{Name: s.Name, SHA: s.SHA})
	}
	for _, s := range redisstore.ControlScripts {
		specs = append(specs, redistest.ScriptSpec{Name: s.Name, SHA: s.SHA})
	}
	srv := redistest.NewServer(t, specs...)
	client := redis.NewClient(&redis.Options{Addr: srv.Addr})
	t.Cleanup(func() { _ = client.Close() })

	clk := &syncedClock{now: time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)}
	leaseStore, err := redisstore.NewExclusiveLeaseStore(redisstore.NewStandalonePin(client), clk, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	metrics := workerlease.NewMetrics()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	leaseWindow := 15 * time.Second

	coord, err := workerlease.New(leaseStore, workerlease.Config{
		Key:         workerlease.KeyControlMaintenance,
		HolderID:    "leader-a",
		LeaseWindow: leaseWindow,
		Clock:       clk,
		Logger:      logger,
		Metrics:     metrics,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = coord.Release(context.Background()) }()

	guard := coord.NewFenceGuard(logger, "mutation_journal_maintenance")
	var completedSteps atomic.Int32
	var initialExpiry, finalExpiry time.Time

	ran := coord.RunIfLeader(context.Background(), func(passCtx context.Context) {
		f0, ok := workerlease.FenceFromContext(passCtx)
		if !ok {
			t.Error("missing initial fence in passCtx")
			return
		}
		initialExpiry = f0.ExpiresAt
		steps := make([]guardedMaintenanceStep, 3)
		for i := range steps {
			steps[i] = guardedMaintenanceStep{
				failMsg: "step failed",
				run: func(stepCtx context.Context) error {
					// Heartbeat scheduling is covered by workerlease tests. Advance both
					// clocks deterministically and exercise the real backing store.
					clk.Advance(12 * time.Second)
					if !coord.EnsureLeadership(stepCtx) {
						return errors.New("renewal failed")
					}
					if !workerlease.CheckGuard(stepCtx, guard) {
						return workerlease.ErrLeaseLost
					}
					completedSteps.Add(1)
					return nil
				},
			}
		}
		runGuardedMaintenanceSteps(passCtx, guard, logger, steps)
		if !workerlease.CheckGuard(passCtx, guard) {
			t.Error("final CheckGuard failed after >2 renewed lease windows")
		}
		if fEnd, ok := workerlease.FenceFromContext(passCtx); ok {
			finalExpiry = fEnd.ExpiresAt
		}
	})
	if !ran {
		t.Fatal("leader-a failed to run guarded pass")
	}
	if got := completedSteps.Load(); got != 3 {
		t.Fatalf("completedSteps = %d; want 3", got)
	}
	if !finalExpiry.After(initialExpiry) {
		t.Fatalf("expected live fence expiry to advance: initial=%v final=%v", initialExpiry, finalExpiry)
	}

	var prom strings.Builder
	metrics.WritePrometheus(context.Background(), &prom)
	if strings.Contains(prom.String(), `chef_orchestrator_worker_lease_fence_rejections_total{lease_key="worker:control:maintenance",boundary="mutation_journal_maintenance"}`) {
		t.Fatalf("unexpected fence rejection recorded for actively renewed pass:\n%s", prom.String())
	}

	// Standalone verification still rejects an expired immutable fence. A released
	// coordinator rejects the old pass even if the embedded timestamp is extended.
	expiredCtx := workerlease.WithFence(context.Background(), workerlease.Fence{
		Key:       workerlease.KeyControlMaintenance,
		HolderID:  "leader-a",
		Token:     coord.FenceToken(),
		ExpiresAt: clk.Now().Add(-time.Second),
	})
	if err := workerlease.VerifyContextFence(expiredCtx, leaseStore, clk.Now()); !errors.Is(err, workerlease.ErrLeaseLost) {
		t.Fatalf("expired immutable fence: %v; want ErrLeaseLost", err)
	}
	staleFence, ok := coord.Fence()
	if !ok {
		t.Fatal("no fence before release")
	}
	staleFence.ExpiresAt = clk.Now().Add(time.Hour)
	if err := coord.Release(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := guard(workerlease.WithFence(context.Background(), staleFence)); !errors.Is(err, workerlease.ErrLeaseLost) {
		t.Fatalf("released coordinator: %v; want ErrLeaseLost", err)
	}
}
