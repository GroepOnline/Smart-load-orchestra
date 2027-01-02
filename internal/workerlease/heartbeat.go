package workerlease

import (
	"context"
	"fmt"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

const (
	defaultRenewDivisor  = 3
	defaultMarginDivisor = 5
)

// Timer is a stoppable one-shot timer used for self-fencing deadlines.
type Timer interface {
	Stop() bool
}

// Ticker is a stoppable periodic ticker used for background lease renewals.
type Ticker interface {
	Chan() <-chan time.Time
	Stop()
}

// TimerClock optionally extends domain.Clock with injectable timers and tickers
// for deterministic testing. Clocks that only implement domain.Clock fall back
// to monotonic OS timers via the standard library time package.
type TimerClock interface {
	domain.Clock
	AfterFunc(d time.Duration, f func()) Timer
	NewTicker(d time.Duration) Ticker
}

type osTicker struct {
	*time.Ticker
}

func (t osTicker) Chan() <-chan time.Time { return t.C }

func afterFunc(c domain.Clock, d time.Duration, f func()) Timer {
	if tc, ok := c.(TimerClock); ok {
		return tc.AfterFunc(d, f)
	}
	return time.AfterFunc(d, f)
}

func newTicker(c domain.Clock, d time.Duration) Ticker {
	if tc, ok := c.(TimerClock); ok {
		return tc.NewTicker(d)
	}
	return osTicker{Ticker: time.NewTicker(d)}
}

type passGuard struct {
	fence  int64
	cancel context.CancelCauseFunc
	live   *liveFence
}

func (c *Coordinator) updateActivePassExpiryLocked(fence int64, expiresAt time.Time) {
	if c.activePass != nil && c.activePass.fence == fence {
		c.activePass.live.updateExpiry(fence, expiresAt)
	}
}

func resolveRenewPeriod(leaseWindow time.Duration) time.Duration {
	return max(leaseWindow/defaultRenewDivisor, time.Millisecond)
}

func resolveSafetyMargin(leaseWindow, configured time.Duration) (time.Duration, error) {
	if configured < 0 {
		return 0, fmt.Errorf("workerlease: safety margin must be non-negative")
	}
	if configured >= leaseWindow {
		return 0, fmt.Errorf("workerlease: safety margin must be less than lease window")
	}
	if configured > 0 {
		return configured, nil
	}
	return leaseWindow / defaultMarginDivisor, nil
}

func (c *Coordinator) computeLocalDeadline(monoNow, expiresAt time.Time) time.Time {
	if c.useMonoClock {
		return monoNow.Add(c.cfg.LeaseWindow - c.safetyMargin)
	}
	return expiresAt.Add(-c.safetyMargin)
}

func (c *Coordinator) remainingUntilDeadlineLocked() time.Duration {
	if c.localDeadline.IsZero() {
		return 0
	}
	if c.useMonoClock {
		return c.localDeadline.Sub(clock.Now())
	}
	return c.localDeadline.Sub(c.clock.Now().UTC())
}

func (c *Coordinator) stopDeadlineTimerLocked() {
	if c.deadlineTimer != nil {
		c.deadlineTimer.Stop()
		c.deadlineTimer = nil
	}
	c.deadlineGen++
}

func (c *Coordinator) armDeadlineTimerLocked() {
	c.stopDeadlineTimerLocked()
	if !c.held || c.fence < 1 || c.localDeadline.IsZero() {
		return
	}
	remaining := c.remainingUntilDeadlineLocked()
	if remaining <= 0 {
		c.selfFenceLocked("deadline_margin", nil)
		return
	}
	gen := c.deadlineGen
	fence := c.fence
	c.deadlineTimer = afterFunc(c.clock, remaining, func() {
		c.handleDeadlineTimeout(gen, fence)
	})
}

func (c *Coordinator) handleDeadlineTimeout(gen uint64, fence int64) {
	c.mu.Lock()
	if c.deadlineGen != gen || !c.held || c.fence != fence {
		c.mu.Unlock()
		return
	}
	c.selfFenceLocked("deadline_margin", nil)
	c.mu.Unlock()
}

func (c *Coordinator) selfFenceLocked(reason string, cause error) {
	fence := c.fence
	expiresAt := c.expiresAt
	c.held = false
	c.fence = 0
	c.expiresAt = time.Time{}
	c.localDeadline = time.Time{}
	c.stopDeadlineTimerLocked()

	cancelCause := ErrLeaseLost
	if cause != nil {
		cancelCause = fmt.Errorf("%w: %w", ErrLeaseLost, cause)
	}
	hadPass := c.activePass != nil
	if hadPass {
		c.activePass.cancel(cancelCause)
		c.activePass = nil
	}

	c.cfg.Metrics.RecordSelfFence(c.cfg.Key, reason)
	c.cfg.Metrics.RecordFailoverTransition(c.cfg.Key, "lost")
	if c.cfg.Logger != nil {
		c.cfg.Logger.Warn("worker lease self-fenced",
			"lease_key", c.cfg.Key,
			"holder_id", c.cfg.HolderID,
			"fence_token", fence,
			"reason", reason,
			"had_active_pass", hadPass,
			"expires_at", expiresAt,
			"error", cause,
		)
	}
}

func (c *Coordinator) renewHeld(ctx context.Context) {
	c.mu.Lock()
	if !c.held || c.fence < 1 {
		c.mu.Unlock()
		return
	}
	if c.remainingUntilDeadlineLocked() <= 0 {
		c.selfFenceLocked("deadline_margin", nil)
		c.mu.Unlock()
		return
	}
	fence := c.fence
	c.mu.Unlock()

	now := c.clock.Now().UTC()
	monoNow := clock.Now()
	newExpiresAt := now.Add(c.cfg.LeaseWindow)
	err := c.store.Renew(ctx, c.cfg.Key, c.cfg.HolderID, fence, newExpiresAt)
	if err == nil {
		c.recordRenewalSuccess(fence, monoNow, newExpiresAt)
		return
	}
	c.handleRenewalError(ctx, fence, err)
}

func (c *Coordinator) recordRenewalSuccess(fence int64, monoNow, newExpiresAt time.Time) {
	c.mu.Lock()
	if c.held && c.fence == fence {
		c.expiresAt = newExpiresAt
		c.localDeadline = c.computeLocalDeadline(monoNow, newExpiresAt)
		c.updateActivePassExpiryLocked(fence, newExpiresAt)
		c.armDeadlineTimerLocked()
	}
	c.mu.Unlock()
	c.cfg.Metrics.RecordRenewal(c.cfg.Key, "ok")
	if c.cfg.Logger != nil {
		c.cfg.Logger.Debug("worker lease renewed",
			"lease_key", c.cfg.Key,
			"holder_id", c.cfg.HolderID,
			"fence_token", fence,
			"expires_at", newExpiresAt,
		)
	}
}

func (c *Coordinator) handleRenewalError(ctx context.Context, fence int64, err error) {
	if isLeaseLost(err) {
		c.cfg.Metrics.RecordRenewal(c.cfg.Key, "lost")
		c.mu.Lock()
		if c.held && c.fence == fence {
			c.selfFenceLocked("authoritative_loss", err)
		}
		c.mu.Unlock()
		return
	}

	c.cfg.Metrics.RecordRenewal(c.cfg.Key, "transient_error")
	if ctx.Err() == nil && c.cfg.Logger != nil {
		c.cfg.Logger.Warn("worker lease heartbeat renewal failed transiently",
			"lease_key", c.cfg.Key,
			"holder_id", c.cfg.HolderID,
			"fence_token", fence,
			"error", err,
		)
	}
	c.mu.Lock()
	if c.held && c.fence == fence && c.remainingUntilDeadlineLocked() <= 0 {
		c.selfFenceLocked("deadline_margin", err)
	}
	c.mu.Unlock()
}

func (c *Coordinator) startHeartbeat(ctx context.Context) func() {
	stopCh := make(chan struct{})
	done := make(chan struct{})
	ticker := newTicker(c.clock, c.renewEvery)
	go func() {
		defer close(done)
		defer ticker.Stop()
		for {
			select {
			case <-stopCh:
				return
			case <-ctx.Done():
				return
			case <-ticker.Chan():
				if ctx.Err() != nil {
					return
				}
				c.renewHeld(ctx)
			}
		}
	}()
	return func() {
		close(stopCh)
		<-done
		c.mu.Lock()
		c.stopDeadlineTimerLocked()
		c.mu.Unlock()
	}
}
