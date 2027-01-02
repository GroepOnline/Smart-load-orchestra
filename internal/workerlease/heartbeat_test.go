package workerlease_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/workerlease"
)

func TestCoordinatorHeartbeatRenewsLongPassAndBlocksStandby(t *testing.T) {
	start := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)
	clk := newManualTimerClock(start)
	store := newHookedLeaseStore(start)
	advance := func(d time.Duration) {
		store.clock.Advance(d)
		clk.Advance(d)
	}

	leaseWindow := 15 * time.Second
	metrics := workerlease.NewMetrics()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	coordA, err := workerlease.New(store, workerlease.Config{
		Key:         workerlease.KeyControlRetention,
		HolderID:    "replica-a",
		LeaseWindow: leaseWindow,
		Clock:       clk,
		Logger:      logger,
		Metrics:     metrics,
	})
	if err != nil {
		t.Fatal(err)
	}
	coordB, err := workerlease.New(store, workerlease.Config{
		Key:         workerlease.KeyControlRetention,
		HolderID:    "replica-b",
		LeaseWindow: leaseWindow,
		Clock:       clk,
		Logger:      logger,
		Metrics:     metrics,
	})
	if err != nil {
		t.Fatal(err)
	}

	passStarted := make(chan workerlease.Fence, 1)
	passRelease := make(chan struct{})
	passDone := make(chan error, 1)

	go func() {
		ran := coordA.RunIfLeader(context.Background(), func(passCtx context.Context) {
			f, ok := workerlease.FenceFromContext(passCtx)
			if !ok {
				passDone <- errors.New("missing fence in pass context")
				return
			}
			passStarted <- f
			<-passRelease
			passDone <- passCtx.Err()
		})
		if !ran {
			passDone <- errors.New("coordA did not run")
		}
	}()

	var initialFence workerlease.Fence
	select {
	case initialFence = <-passStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("pass never started")
	}
	if initialFence.Token != 1 || initialFence.Key != workerlease.KeyControlRetention || initialFence.HolderID != "replica-a" {
		t.Fatalf("unexpected initial fence: %+v", initialFence)
	}

	// Simulate a pass lasting 3 * LeaseWindow (45s) in 5s heartbeat steps.
	for step := range 9 {
		advance(5 * time.Second)
		select {
		case <-store.renewDone:
		case <-time.After(2 * time.Second):
			t.Fatalf("heartbeat renewal did not fire on step %d", step+1)
		}
		if coordB.RunIfLeader(context.Background(), func(context.Context) {}) {
			t.Fatalf("replica-b acquired leadership during active pass on step %d", step+1)
		}
	}

	close(passRelease)
	select {
	case err := <-passDone:
		if err != nil {
			t.Fatalf("long pass failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("long pass did not finish")
	}
	if coordA.FenceToken() != 1 {
		t.Fatalf("coordA fence = %d; want 1", coordA.FenceToken())
	}
	if got := store.renewCalls.Load(); got < 9 {
		t.Fatalf("renewCalls = %d; want >= 9", got)
	}
}

func TestCoordinatorTransientRenewFailureSelfFencesBeforeExpiry(t *testing.T) {
	start := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)
	clk := newManualTimerClock(start)
	store := newHookedLeaseStore(start)
	advance := func(d time.Duration) {
		store.clock.Advance(d)
		clk.Advance(d)
	}

	leaseWindow := 15 * time.Second // safety margin = 3s, self-fence at +12s (< 15s expiry)
	metrics := workerlease.NewMetrics()
	coord, err := workerlease.New(store, workerlease.Config{
		Key:         workerlease.KeyControlBacklog,
		HolderID:    "replica-a",
		LeaseWindow: leaseWindow,
		Clock:       clk,
		Metrics:     metrics,
	})
	if err != nil {
		t.Fatal(err)
	}

	passStarted := make(chan struct{})
	passCause := make(chan error, 1)

	go func() {
		coord.RunIfLeader(context.Background(), func(passCtx context.Context) {
			close(passStarted)
			<-passCtx.Done()
			passCause <- context.Cause(passCtx)
		})
	}()

	select {
	case <-passStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("pass never started")
	}

	// Inject transient Valkey error on all subsequent Renew calls.
	store.mu.Lock()
	store.renewErr = errors.New("valkey network partition")
	store.mu.Unlock()

	// Advance 5s and 10s (both Renew calls fail transiently, still before 12s deadline).
	advance(5 * time.Second)
	<-store.renewDone
	advance(5 * time.Second)
	<-store.renewDone

	select {
	case cause := <-passCause:
		t.Fatalf("pass cancelled prematurely at +10s: %v", cause)
	default:
	}

	// Advance 2s to +12s (= expiresAt - safetyMargin, strictly before 15s expiry).
	advance(2 * time.Second)
	select {
	case cause := <-passCause:
		if !errors.Is(cause, workerlease.ErrLeaseLost) {
			t.Fatalf("pass cancellation cause = %v; want ErrLeaseLost", cause)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("pass was not self-fenced before expiresAt")
	}
	if !clk.Now().Before(start.Add(leaseWindow)) {
		t.Fatalf("self-fence did not happen before expiresAt: now=%v expiresAt=%v", clk.Now(), start.Add(leaseWindow))
	}
	if coord.FenceToken() != 0 {
		t.Fatalf("fence token after self-fence = %d; want 0", coord.FenceToken())
	}
}

func TestCoordinatorAuthoritativeLeaseLossCancelsImmediately(t *testing.T) {
	lossErrors := []struct {
		name string
		err  error
	}{
		{"ErrNoLease", redisstore.ErrNoLease},
		{"ErrFenceMismatch", redisstore.ErrFenceMismatch},
		{"ErrNotHolder", redisstore.ErrNotHolder},
		{"ErrLeaseHeld", redisstore.ErrLeaseHeld},
		{"ErrLeaseExpired", domain.ErrLeaseExpired},
	}

	for _, tc := range lossErrors {
		t.Run(tc.name, func(t *testing.T) {
			start := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)
			clk := newManualTimerClock(start)
			store := newHookedLeaseStore(start)

			coord, err := workerlease.New(store, workerlease.Config{
				Key:         workerlease.KeyControlMaintenance,
				HolderID:    "replica-a",
				LeaseWindow: 15 * time.Second,
				Clock:       clk,
			})
			if err != nil {
				t.Fatal(err)
			}

			passStarted := make(chan struct{})
			passCause := make(chan error, 1)

			go func() {
				coord.RunIfLeader(context.Background(), func(passCtx context.Context) {
					close(passStarted)
					<-passCtx.Done()
					passCause <- context.Cause(passCtx)
				})
			}()

			<-passStarted
			store.mu.Lock()
			store.renewErr = tc.err
			store.mu.Unlock()

			// First heartbeat at +5s sees authoritative loss and cancels immediately.
			store.clock.Advance(5 * time.Second)
			clk.Advance(5 * time.Second)

			select {
			case cause := <-passCause:
				if !errors.Is(cause, workerlease.ErrLeaseLost) {
					t.Fatalf("cause = %v; want ErrLeaseLost", cause)
				}
				if !errors.Is(cause, tc.err) {
					t.Fatalf("cause = %v; want wrapped %v", cause, tc.err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("pass was not cancelled immediately on authoritative lease loss")
			}
			if coord.FenceToken() != 0 {
				t.Fatalf("fence token = %d; want 0", coord.FenceToken())
			}
			if _, ok := coord.Fence(); ok {
				t.Fatal("expected Fence() to return false after authoritative loss")
			}
		})
	}
}

func TestCoordinatorRunEventLoopStopsHeartbeatBeforeRelease(t *testing.T) {
	start := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)
	clk := newManualTimerClock(start)
	store := newHookedLeaseStore(start)

	var renewInFlight atomic.Int32
	var releaseSawRenew atomic.Bool
	store.onRenew = func() {
		renewInFlight.Add(1)
		defer renewInFlight.Add(-1)
	}
	store.onRelease = func() {
		if renewInFlight.Load() > 0 {
			releaseSawRenew.Store(true)
		}
	}

	coord, err := workerlease.New(store, workerlease.Config{
		Key:         workerlease.KeyControlRetention,
		HolderID:    "replica-a",
		LeaseWindow: 15 * time.Second,
		Clock:       clk,
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	firstPass := make(chan struct{})
	loopDone := make(chan struct{})

	go func() {
		defer close(loopDone)
		coord.RunEventLoop(ctx, 10*time.Minute, nil, func(context.Context) {
			select {
			case <-firstPass:
			default:
				close(firstPass)
			}
		})
	}()

	<-firstPass
	// Between slow 10-minute ticks, background heartbeat keeps the 15s lease alive.
	for range 4 {
		store.clock.Advance(5 * time.Second)
		clk.Advance(5 * time.Second)
		select {
		case <-store.renewDone:
		case <-time.After(2 * time.Second):
			t.Fatal("expected heartbeat renewal between slow ticks")
		}
	}
	if coord.FenceToken() != 1 {
		t.Fatalf("fence token = %d; want 1", coord.FenceToken())
	}

	cancel()
	select {
	case <-loopDone:
	case <-time.After(2 * time.Second):
		t.Fatal("RunEventLoop did not exit cleanly")
	}
	if releaseSawRenew.Load() {
		t.Fatal("Release ran while a heartbeat Renew was still in flight")
	}
	if coord.FenceToken() != 0 {
		t.Fatalf("fence token after shutdown = %d; want 0", coord.FenceToken())
	}
}

func TestCoordinatorNewFenceGuardLongRenewedPassAndFailover(t *testing.T) {
	start := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)
	clk := newManualTimerClock(start)
	store := newHookedLeaseStore(start)
	advance := func(d time.Duration) {
		store.clock.Advance(d)
		clk.Advance(d)
	}

	leaseWindow := 15 * time.Second
	metrics := workerlease.NewMetrics()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	coordA, err := workerlease.New(store, workerlease.Config{
		Key:         workerlease.KeyControlMaintenance,
		HolderID:    "replica-a",
		LeaseWindow: leaseWindow,
		Clock:       clk,
		Logger:      logger,
		Metrics:     metrics,
	})
	if err != nil {
		t.Fatal(err)
	}
	guard := coordA.NewFenceGuard(logger, "mutation_journal_maintenance")

	stepReq := make(chan struct{})
	stepRes := make(chan error, 1)
	passDone := make(chan struct{})
	var initialFence workerlease.Fence

	go func() {
		defer close(passDone)
		coordA.RunIfLeader(context.Background(), func(passCtx context.Context) {
			f, ok := workerlease.FenceFromContext(passCtx)
			if !ok {
				stepRes <- errors.New("missing fence in pass context")
				return
			}
			initialFence = f
			stepRes <- guard(passCtx)
			for range stepReq {
				// Verify passCtx fence identity stays stable across renewals.
				cur, _ := workerlease.FenceFromContext(passCtx)
				if cur.Key != initialFence.Key || cur.HolderID != initialFence.HolderID || cur.Token != initialFence.Token {
					stepRes <- errors.New("passCtx fence identity changed during pass")
					return
				}
				stepRes <- guard(passCtx)
			}
		})
	}()

	if err := <-stepRes; err != nil {
		t.Fatalf("initial guard check failed: %v", err)
	}

	// Run 6 steps across 30s (> 15s initial LeaseWindow) with background renewals.
	for step := range 6 {
		advance(5 * time.Second)
		select {
		case <-store.renewDone:
		case <-time.After(2 * time.Second):
			t.Fatalf("heartbeat renewal did not fire on step %d", step+1)
		}
		stepReq <- struct{}{}
		if err := <-stepRes; err != nil {
			t.Fatalf("guard rejected valid renewed pass at +%ds: %v", (step+1)*5, err)
		}
	}
	if got := store.verifyCalls.Load(); got < 7 {
		t.Fatalf("verifyCalls = %d; want >= 7", got)
	}

	// Simulate failover in Valkey: standby replica overwrites the lease with fence 2.
	store.mu.Lock()
	rec := store.records[workerlease.KeyControlMaintenance]
	rec.holder = "replica-b"
	rec.fence = 2
	rec.lastFence = 2
	store.mu.Unlock()

	stepReq <- struct{}{}
	err = <-stepRes
	if !errors.Is(err, workerlease.ErrLeaseLost) || !errors.Is(err, redisstore.ErrFenceMismatch) {
		t.Fatalf("post-failover guard err = %v; want ErrLeaseLost + ErrFenceMismatch", err)
	}
	close(stepReq)
	<-passDone
	if coordA.FenceToken() != 0 {
		t.Fatalf("coordA fence after authoritative loss = %d; want 0", coordA.FenceToken())
	}
}

func TestCoordinatorNewFenceGuardRejectsBeforeValkeyOnSelfFence(t *testing.T) {
	start := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)
	clk := newManualTimerClock(start)
	store := newHookedLeaseStore(start)

	coord, err := workerlease.New(store, workerlease.Config{
		Key:         workerlease.KeyNodeReaper,
		HolderID:    "replica-a",
		LeaseWindow: 15 * time.Second,
		Clock:       clk,
		Metrics:     workerlease.NewMetrics(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if !coord.EnsureLeadership(context.Background()) {
		t.Fatal("failed to acquire initial leadership")
	}
	fence, ok := coord.Fence()
	if !ok {
		t.Fatal("expected active fence")
	}
	guard := coord.NewFenceGuard(nil, "node_reaper_maintenance")

	// Advance past the 12s local safety deadline without renewing so coordinator
	// self-fences locally on guard evaluation without making a Valkey Verify call.
	clk.Advance(12 * time.Second)
	staleCtx := workerlease.WithFence(context.Background(), fence)
	if err := guard(staleCtx); !errors.Is(err, workerlease.ErrLeaseLost) {
		t.Fatalf("guard after local deadline err = %v; want ErrLeaseLost", err)
	}
	if got := store.verifyCalls.Load(); got != 0 {
		t.Fatalf("verifyCalls = %d; want 0 (coordinator must reject locally before Valkey)", got)
	}
	if coord.FenceToken() != 0 {
		t.Fatalf("fence token after local self-fence = %d; want 0", coord.FenceToken())
	}
}

func TestCoordinatorLiveContextFencePropagatesRenewals(t *testing.T) {
	start := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)
	clk := newManualTimerClock(start)
	store := newHookedLeaseStore(start)
	advance := func(d time.Duration) {
		store.clock.Advance(d)
		clk.Advance(d)
	}

	leaseWindow := 15 * time.Second
	coord, err := workerlease.New(store, workerlease.Config{
		Key:         workerlease.KeyControlMaintenance,
		HolderID:    "replica-a",
		LeaseWindow: leaseWindow,
		Clock:       clk,
	})
	if err != nil {
		t.Fatal(err)
	}

	passCtxCh := make(chan context.Context, 1)
	passRelease := make(chan struct{})
	passDone := make(chan struct{})
	go func() {
		defer close(passDone)
		coord.RunIfLeader(context.Background(), func(passCtx context.Context) {
			passCtxCh <- passCtx
			<-passRelease
		})
	}()

	passCtx := <-passCtxCh
	initial, ok := workerlease.FenceFromContext(passCtx)
	if !ok || !initial.ExpiresAt.Equal(start.Add(leaseWindow)) {
		t.Fatalf("initial FenceFromContext = (%+v, %v); want ExpiresAt=%v", initial, ok, start.Add(leaseWindow))
	}

	// Advance through 7 heartbeat steps (35s > 2 * 15s lease windows).
	for step := range 7 {
		advance(5 * time.Second)
		select {
		case <-store.renewDone:
		case <-time.After(2 * time.Second):
			t.Fatalf("heartbeat renewal did not fire on step %d", step+1)
		}
		wantExpiry := clk.Now().Add(leaseWindow)
		waitForContextFenceExpiry(passCtx, t, wantExpiry)
		if err := workerlease.VerifyContextFence(passCtx, store, clk.Now()); err != nil {
			t.Fatalf("step %d: VerifyContextFence failed after renewal: %v", step+1, err)
		}
	}

	// Explicit EnsureLeadership renewal (tryRenewExisting) also updates active passCtx.
	advance(2 * time.Second)
	if !coord.EnsureLeadership(context.Background()) {
		t.Fatal("EnsureLeadership renewal failed during active pass")
	}
	wantManualExpiry := clk.Now().Add(leaseWindow)
	if got, ok := workerlease.FenceFromContext(passCtx); !ok || !got.ExpiresAt.Equal(wantManualExpiry) {
		t.Fatalf("after EnsureLeadership: FenceFromContext = (%+v, %v); want ExpiresAt=%v", got, ok, wantManualExpiry)
	}

	close(passRelease)
	<-passDone

	// Renewals after pass completion must not mutate the finished pass carrier.
	advance(3 * time.Second)
	if !coord.EnsureLeadership(context.Background()) {
		t.Fatal("EnsureLeadership renewal failed after pass finished")
	}
	if got, ok := workerlease.FenceFromContext(passCtx); !ok || !got.ExpiresAt.Equal(wantManualExpiry) {
		t.Fatalf("finished pass carrier mutated: got=%v want=%v", got.ExpiresAt, wantManualExpiry)
	}
}

func TestCoordinatorLiveContextFenceStopsOnLossAndRejectsUnrenewed(t *testing.T) {
	start := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)
	clk := newManualTimerClock(start)
	store := newHookedLeaseStore(start)
	leaseWindow := 15 * time.Second

	coord, err := workerlease.New(store, workerlease.Config{
		Key:         workerlease.KeyNodeReaper,
		HolderID:    "replica-a",
		LeaseWindow: leaseWindow,
		Clock:       clk,
	})
	if err != nil {
		t.Fatal(err)
	}

	passCtxCh := make(chan context.Context, 1)
	passDone := make(chan struct{})
	go func() {
		defer close(passDone)
		coord.RunIfLeader(context.Background(), func(passCtx context.Context) {
			passCtxCh <- passCtx
			<-passCtx.Done()
		})
	}()

	passCtx := <-passCtxCh
	initial, ok := workerlease.FenceFromContext(passCtx)
	if !ok {
		t.Fatal("expected active fence in passCtx")
	}

	// Unrenewed check past ExpiresAt fails closed with ErrLeaseLost.
	if err := workerlease.VerifyContextFence(passCtx, store, initial.ExpiresAt.Add(time.Second)); !errors.Is(err, workerlease.ErrLeaseLost) {
		t.Fatalf("unrenewed expired check err = %v; want ErrLeaseLost", err)
	}

	// Release cancels passCtx with ErrLeaseLost and detaches the finished pass carrier.
	if err := coord.Release(context.Background()); err != nil {
		t.Fatalf("Release: %v", err)
	}
	<-passDone

	if err := workerlease.VerifyContextFence(passCtx, store, clk.Now()); !errors.Is(err, workerlease.ErrLeaseLost) {
		t.Fatalf("VerifyContextFence after Release = %v; want ErrLeaseLost", err)
	}

	// Re-acquiring later must not mutate the released pass carrier.
	store.clock.Advance(5 * time.Second)
	clk.Advance(5 * time.Second)
	if !coord.EnsureLeadership(context.Background()) {
		t.Fatal("expected re-acquire after Release")
	}
	if got, _ := workerlease.FenceFromContext(passCtx); !got.ExpiresAt.Equal(initial.ExpiresAt) {
		t.Fatalf("released pass carrier mutated: got=%v want=%v", got.ExpiresAt, initial.ExpiresAt)
	}
}
