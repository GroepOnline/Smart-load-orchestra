package workerlease

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

const (
	// KeyControlScheduler coordinates singleton leadership for the control-plane schedule ticker.
	KeyControlScheduler = "worker:control:scheduler"
	// KeyControlMaintenance coordinates singleton leadership for control-plane mutation journal and reconciliation maintenance.
	KeyControlMaintenance = "worker:control:maintenance"
	// KeyNodeReaper coordinates singleton leadership for node-plane expired lease reaping and budget reconciliation.
	KeyNodeReaper = "worker:node:reaper"
	// KeySnapshotPush coordinates singleton leadership for periodic ChefStatus fleet snapshot pushes.
	KeySnapshotPush = "worker:snapshot:push"
	// KeyControlRetention coordinates singleton leadership for periodic Valkey retention sweeping.
	KeyControlRetention = "worker:control:retention"
	// KeyControlBacklog coordinates singleton leadership for the event-driven pool backlog dispatcher.
	KeyControlBacklog = "worker:control:backlog"
	// KeyControlILBWatchdog coordinates singleton leadership for ILB SLO auto-rollback evaluation.
	KeyControlILBWatchdog = "worker:control:ilb_watchdog"
	// KeyControlILBAutoresearch coordinates singleton leadership for in-process Go ILB autoresearch.
	KeyControlILBAutoresearch = "worker:control:ilb_autoresearch"
)

// LeaseStore is the minimal Valkey exclusive-lease surface needed for worker
// leader election; *redisstore.ExclusiveLeaseStore satisfies it directly.
type LeaseStore interface {
	AcquireNext(ctx context.Context, key, holderID string, expiresAt time.Time) (int64, error)
	Renew(ctx context.Context, key, holderID string, fenceToken int64, expiresAt time.Time) error
	Release(ctx context.Context, key, holderID string, fenceToken int64) error
}

// Config configures one fenced worker lease Coordinator.
type Config struct {
	Key          string
	HolderID     string
	LeaseWindow  time.Duration
	SafetyMargin time.Duration
	Clock        domain.Clock
	Logger       *slog.Logger
	Metrics      *Metrics
}

type utcClock struct{}

func (utcClock) Now() time.Time { return clock.NowUTC() }

// NewHolderID generates a process-unique holder identifier prefixed with prefix.
func NewHolderID(prefix string) string {
	p := strings.TrimSpace(prefix)
	if p == "" {
		p = "chef-server"
	}
	host, err := os.Hostname()
	if err != nil || strings.TrimSpace(host) == "" {
		host = p
	}
	var suffix [6]byte
	_, _ = rand.Read(suffix[:])
	return fmt.Sprintf("%s:%s:%d:%s", p, host, os.Getpid(), hex.EncodeToString(suffix[:]))
}

// ValidKey reports whether key matches the canonical worker:<component>:<duty> format.
func ValidKey(key string) bool {
	prefix, rest, ok := strings.Cut(key, ":")
	if !ok || prefix != "worker" {
		return false
	}
	component, duty, found := strings.Cut(rest, ":")
	return found && component != "" && duty != "" && !strings.Contains(duty, ":")
}

// Coordinator manages fenced Valkey leader election for one periodic background worker.
type Coordinator struct {
	store        LeaseStore
	cfg          Config
	clock        domain.Clock
	useMonoClock bool
	renewEvery   time.Duration
	safetyMargin time.Duration

	mu                  sync.Mutex
	held                bool
	fence               int64
	expiresAt           time.Time
	localDeadline       time.Time
	deadlineGen         uint64
	deadlineTimer       Timer
	activePass          *passGuard
	loopHeartbeatActive bool
}

// New validates cfg and returns a plane-agnostic worker lease Coordinator.
func New(store LeaseStore, cfg Config) (*Coordinator, error) {
	if store == nil {
		return nil, fmt.Errorf("workerlease: lease store is required")
	}
	if !ValidKey(cfg.Key) {
		return nil, fmt.Errorf("workerlease: key %q must match worker:<component>:<duty>", cfg.Key)
	}
	if strings.TrimSpace(cfg.HolderID) == "" {
		return nil, fmt.Errorf("workerlease: holder_id is required")
	}
	if cfg.LeaseWindow < time.Millisecond {
		return nil, fmt.Errorf("workerlease: lease window must be >= 1ms")
	}
	safetyMargin, err := resolveSafetyMargin(cfg.LeaseWindow, cfg.SafetyMargin)
	if err != nil {
		return nil, err
	}
	useMonoClock := cfg.Clock == nil
	clk := cfg.Clock
	if clk == nil {
		clk = utcClock{}
	}
	return &Coordinator{
		store:        store,
		cfg:          cfg,
		clock:        clk,
		useMonoClock: useMonoClock,
		renewEvery:   resolveRenewPeriod(cfg.LeaseWindow),
		safetyMargin: safetyMargin,
	}, nil
}

// Key returns the coordinated lease key.
func (c *Coordinator) Key() string { return c.cfg.Key }

// HolderID returns this replica's holder identity.
func (c *Coordinator) HolderID() string { return c.cfg.HolderID }

// FenceToken returns the active fence token, or 0 when this replica does not hold the lease.
func (c *Coordinator) FenceToken() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.held {
		return 0
	}
	return c.fence
}

// Fence returns the active Fence metadata and true when this replica currently holds the lease.
func (c *Coordinator) Fence() (Fence, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.held || c.fence < 1 {
		return Fence{}, false
	}
	return Fence{
		Key:       c.cfg.Key,
		HolderID:  c.cfg.HolderID,
		Token:     c.fence,
		ExpiresAt: c.expiresAt,
	}, true
}

// NewFenceGuard returns a coordinator-bound boundary guard that verifies ctx,
// checks that this Coordinator still holds the matching fence token within its
// live deadline, and confirms leadership via FenceVerifier.Verify when supported
// by the lease store.
func (c *Coordinator) NewFenceGuard(logger *slog.Logger, boundary string) func(context.Context) error {
	if c == nil {
		return func(ctx context.Context) error { return VerifyContextFence(ctx, nil, time.Time{}) }
	}
	log := logger
	if log == nil {
		log = c.cfg.Logger
	}
	verifier, _ := c.store.(FenceVerifier)
	return func(ctx context.Context) error {
		return c.checkCoordinatorFence(ctx, verifier, log, boundary)
	}
}

// EnsureLeadership renews an already-held lease or attempts to acquire the
// lease when unheld, returning true only when this replica holds a valid fence.
func (c *Coordinator) EnsureLeadership(ctx context.Context) bool {
	c.mu.Lock()
	held := c.held
	fence := c.fence
	c.mu.Unlock()

	if held && fence > 0 {
		ok, lost := c.tryRenewExisting(ctx, fence)
		if ok {
			return true
		}
		if !lost {
			return false
		}
	}

	return c.tryAcquireNext(ctx)
}

func (c *Coordinator) tryRenewExisting(ctx context.Context, fence int64) (ok, lost bool) {
	now := c.clock.Now().UTC()
	monoNow := clock.Now()
	expiresAt := now.Add(c.cfg.LeaseWindow)
	err := c.store.Renew(ctx, c.cfg.Key, c.cfg.HolderID, fence, expiresAt)
	if err == nil {
		c.mu.Lock()
		if c.held && c.fence == fence {
			c.expiresAt = expiresAt
			c.localDeadline = c.computeLocalDeadline(monoNow, expiresAt)
			c.updateActivePassExpiryLocked(fence, expiresAt)
			if c.loopHeartbeatActive || c.activePass != nil {
				c.armDeadlineTimerLocked()
			}
		}
		c.mu.Unlock()
		c.cfg.Metrics.RecordRenewal(c.cfg.Key, "ok")
		return true, false
	}
	if !isLeaseLost(err) {
		c.cfg.Metrics.RecordRenewal(c.cfg.Key, "transient_error")
		if ctx.Err() == nil && c.cfg.Logger != nil {
			c.cfg.Logger.Warn("worker lease renewal failed transiently; preserving lease handle",
				"lease_key", c.cfg.Key,
				"holder_id", c.cfg.HolderID,
				"fence_token", fence,
				"error", err,
			)
		}
		return false, false
	}
	c.cfg.Metrics.RecordRenewal(c.cfg.Key, "lost")
	c.mu.Lock()
	if c.fence == fence {
		c.held = false
		c.fence = 0
		c.expiresAt = time.Time{}
		c.localDeadline = time.Time{}
		c.stopDeadlineTimerLocked()
		if c.activePass != nil {
			c.activePass.cancel(fmt.Errorf("%w: %w", ErrLeaseLost, err))
			c.activePass = nil
		}
	}
	c.mu.Unlock()
	c.cfg.Metrics.RecordFailoverTransition(c.cfg.Key, "lost")
	if ctx.Err() == nil && c.cfg.Logger != nil {
		c.cfg.Logger.Warn("worker lease lost; retrying acquisition",
			"lease_key", c.cfg.Key,
			"holder_id", c.cfg.HolderID,
			"fence_token", fence,
			"error", err,
		)
	}
	return false, true
}

func (c *Coordinator) tryAcquireNext(ctx context.Context) bool {
	now := c.clock.Now().UTC()
	monoNow := clock.Now()
	expiresAt := now.Add(c.cfg.LeaseWindow)
	allocated, err := c.store.AcquireNext(ctx, c.cfg.Key, c.cfg.HolderID, expiresAt)
	if err != nil {
		if !isLeaseContention(err) && ctx.Err() == nil && c.cfg.Logger != nil {
			c.cfg.Logger.Warn("worker lease acquire failed",
				"lease_key", c.cfg.Key,
				"holder_id", c.cfg.HolderID,
				"error", err,
			)
		}
		return false
	}
	c.mu.Lock()
	c.held = true
	c.fence = allocated
	c.expiresAt = expiresAt
	c.localDeadline = c.computeLocalDeadline(monoNow, expiresAt)
	if c.loopHeartbeatActive || c.activePass != nil {
		c.armDeadlineTimerLocked()
	}
	c.mu.Unlock()
	c.cfg.Metrics.RecordFailoverTransition(c.cfg.Key, "acquired")
	if c.cfg.Logger != nil {
		c.cfg.Logger.Info("worker lease acquired",
			"lease_key", c.cfg.Key,
			"holder_id", c.cfg.HolderID,
			"fence_token", allocated,
			"expires_at", expiresAt,
		)
	}
	return true
}

// RunIfLeader ensures this replica holds its worker lease, attaches the active
// Fence to a self-fencing derived context, renews the lease in the background
// while pass executes, and cancels pass with ErrLeaseLost if leadership is lost
// or the local safety deadline is reached.
func (c *Coordinator) RunIfLeader(ctx context.Context, pass func(context.Context)) bool {
	if !c.EnsureLeadership(ctx) {
		return false
	}
	if pass == nil {
		return true
	}

	passCtx, cancelPass := context.WithCancelCause(ctx)
	defer cancelPass(nil)

	c.mu.Lock()
	if !c.held || c.fence < 1 {
		c.mu.Unlock()
		return false
	}
	fence := Fence{
		Key:       c.cfg.Key,
		HolderID:  c.cfg.HolderID,
		Token:     c.fence,
		ExpiresAt: c.expiresAt,
	}
	live := newLiveFence(fence)
	guard := &passGuard{fence: fence.Token, cancel: cancelPass, live: live}
	c.activePass = guard
	needScopedHB := !c.loopHeartbeatActive
	c.armDeadlineTimerLocked()
	c.mu.Unlock()

	defer func() {
		c.mu.Lock()
		if c.activePass == guard {
			c.activePass = nil
		}
		if !c.loopHeartbeatActive {
			c.stopDeadlineTimerLocked()
		}
		c.mu.Unlock()
	}()

	if needScopedHB {
		stopHB := c.startHeartbeat(passCtx)
		defer stopHB()
	}

	pass(withLiveFence(passCtx, live))
	return true
}

// Release relinquishes the currently held worker lease on graceful shutdown.
// Already-expired or superseded leases are treated as converged.
func (c *Coordinator) Release(ctx context.Context) error {
	c.mu.Lock()
	held := c.held
	fence := c.fence
	c.held = false
	c.fence = 0
	c.expiresAt = time.Time{}
	c.localDeadline = time.Time{}
	c.stopDeadlineTimerLocked()
	if c.activePass != nil {
		c.activePass.cancel(ErrLeaseLost)
		c.activePass = nil
	}
	c.mu.Unlock()

	if !held || fence < 1 {
		return nil
	}
	err := c.store.Release(ctx, c.cfg.Key, c.cfg.HolderID, fence)
	if err != nil && isLeaseLost(err) {
		c.cfg.Metrics.RecordFailoverTransition(c.cfg.Key, "lost")
		return nil
	}
	if err == nil {
		c.cfg.Metrics.RecordFailoverTransition(c.cfg.Key, "released")
		if c.cfg.Logger != nil {
			c.cfg.Logger.Info("worker lease released",
				"lease_key", c.cfg.Key,
				"holder_id", c.cfg.HolderID,
				"fence_token", fence,
			)
		}
	}
	return err
}

func isLeaseContention(err error) bool {
	return errors.Is(err, redisstore.ErrLeaseHeld) || errors.Is(err, redisstore.ErrFenceMismatch)
}

func isLeaseLost(err error) bool {
	return errors.Is(err, redisstore.ErrNoLease) ||
		errors.Is(err, redisstore.ErrFenceMismatch) ||
		errors.Is(err, redisstore.ErrNotHolder) ||
		errors.Is(err, redisstore.ErrLeaseHeld) ||
		errors.Is(err, domain.ErrLeaseExpired)
}

// RunEventLoop executes pass immediately and then on every wakeCh signal or
// fallbackInterval tick until ctx is cancelled.
func RunEventLoop(ctx context.Context, fallbackInterval time.Duration, wakeCh <-chan struct{}, pass func(context.Context)) {
	if ctx.Err() != nil {
		return
	}
	pass(ctx)
	ticker := time.NewTicker(fallbackInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-wakeCh:
			if ctx.Err() != nil {
				return
			}
			pass(ctx)
		case <-ticker.C:
			if ctx.Err() != nil {
				return
			}
			pass(ctx)
		}
	}
}

// RunEventLoop runs pass under leader election on every wakeCh signal or
// fallbackInterval tick, maintains lease liveness in the background between and
// during passes, stops the heartbeat cleanly on exit, and releases the lease.
func (c *Coordinator) RunEventLoop(ctx context.Context, fallbackInterval time.Duration, wakeCh <-chan struct{}, pass func(context.Context)) {
	c.mu.Lock()
	c.loopHeartbeatActive = true
	c.mu.Unlock()

	stopHB := c.startHeartbeat(ctx)
	defer func() {
		stopHB()
		c.mu.Lock()
		c.loopHeartbeatActive = false
		c.mu.Unlock()
		releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		if err := c.Release(releaseCtx); err != nil && c.cfg.Logger != nil {
			c.cfg.Logger.Warn("worker lease release failed", "lease_key", c.cfg.Key, "error", err)
		}
	}()
	RunEventLoop(ctx, fallbackInterval, wakeCh, func(callCtx context.Context) {
		c.RunIfLeader(callCtx, pass)
	})
}
