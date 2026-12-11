package runtime

import (
	"context"
	"errors"
	"math"
	"sync"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// FenceEvent reports that the self-fence margin was reached: the runner must
// cancel the attempt before the control plane can reassign it.
type FenceEvent struct {
	LeaseExpiresAt time.Time
	SelfFenceAt    time.Time
	FiredAt        time.Time
}

// SelfFence is the monotonic self-fencing watchdog from the offline contract.
//
// Arm converts the server-issued lease_expires_at_ms into a remaining TTL
// exactly once, using the wall clock at that instant. The countdown itself is
// a pure time.Duration handed to the runtime timer, so once armed the fence is
// driven exclusively by the monotonic clock and cannot be moved by wall-clock
// steps, NTP corrections or manual clock changes.
type SelfFence struct {
	policy  RuntimePolicy
	clock   domain.Clock
	onFence func(FenceEvent)

	mu          sync.Mutex
	timer       *time.Timer
	gen         uint64
	armed       bool
	leaseExp    time.Time
	fenceAt     time.Time
	deadline    time.Time // monotonic, independent of the injected wall clock
	fenced      chan struct{}
	fenceClosed bool
	cancel      context.CancelFunc
}

// NewSelfFence validates policy and returns a watchdog. clock must not be nil.
//
// When an armed deadline passes the watchdog closes the channel returned by
// Fenced. The optional onFence observer runs asynchronously, so it cannot
// delay cancellation or a later fence.
func NewSelfFence(policy RuntimePolicy, clock domain.Clock, onFence func(FenceEvent)) (*SelfFence, error) {
	if err := policy.Validate(); err != nil {
		return nil, err
	}
	if clock == nil {
		return nil, errors.New("runtime: clock is required")
	}
	return &SelfFence{policy: policy, clock: clock, onFence: onFence, fenced: make(chan struct{})}, nil
}

// Fenced returns a channel that is closed when the current arm self-fences.
// Arm called after a fence starts a new epoch with a fresh channel; Disarm
// never closes it. Prefer the channel returned by Arm: a channel read before
// the arm belongs to the previous epoch and may already be closed.
func (w *SelfFence) Fenced() <-chan struct{} {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.fenced
}

// Arm registers a claim's lease expiry given as server epoch milliseconds.
// It returns the fence channel to observe for that claim. A renewal must
// use renew, so an expired claim cannot be mistaken for a new one.
func (w *SelfFence) Arm(leaseExpiresAtUnixMs int64) <-chan struct{} {
	return w.armAttempt(leaseExpiresAtUnixMs, nil)
}

func (w *SelfFence) armAttempt(leaseExpiresAtUnixMs int64, cancel context.CancelFunc) <-chan struct{} {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.fenceClosed {
		w.fenced = make(chan struct{})
		w.fenceClosed = false
	}
	w.cancel = cancel
	w.setDeadlineLocked(leaseExpiresAtUnixMs, time.Now(), w.clock.Now())
	return w.fenced
}

func (w *SelfFence) renew(leaseExpiresAtUnixMs int64) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.armed {
		return false
	}
	monotonicNow, wallNow := time.Now(), w.clock.Now()
	if w.expireIfDueLocked() {
		return false
	}
	w.setDeadlineLocked(leaseExpiresAtUnixMs, monotonicNow, wallNow)
	return !w.fenceClosed
}

// finish serializes cmd.Wait's result with expiry and renewal. The watchdog
// must not fence a finished process while the control-plane loop is blocked.
func (w *SelfFence) finish() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.armed || w.expireIfDueLocked() {
		return
	}
	w.disarmLocked()
}

func (w *SelfFence) expireIfDueLocked() bool {
	// Consult the held deadline even if its timer hasn't acquired the lock.
	if time.Now().Before(w.deadline) {
		return false
	}
	w.fenceLocked()
	return true
}

func (w *SelfFence) setDeadlineLocked(leaseExpiresAtUnixMs int64, monotonicNow, now time.Time) {
	ttl := msDuration(saturatingSub(leaseExpiresAtUnixMs, now.UnixMilli()))
	if ttl > 0 {
		ttl -= now.Sub(time.UnixMilli(now.UnixMilli()))
	}
	margin := msDuration(w.policy.SelfFenceMarginMs)
	var fenceIn time.Duration
	if ttl > margin {
		fenceIn = ttl - margin
	}
	w.leaseExp = now.Add(ttl)
	w.fenceAt = now.Add(fenceIn)
	w.deadline = monotonicNow.Add(fenceIn)
	w.armed = true
	w.gen++
	if w.timer != nil {
		w.timer.Stop()
		w.timer = nil
	}
	remaining := time.Until(w.deadline)
	if remaining <= 0 {
		w.fenceLocked()
		return
	}
	gen := w.gen
	w.timer = time.AfterFunc(remaining, func() { w.fire(gen) })
}

// Disarm cancels any pending fence, e.g. when the attempt completed, failed
// or was cancelled by the runner.
func (w *SelfFence) Disarm() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.disarmLocked()
}

func (w *SelfFence) disarmLocked() {
	w.armed = false
	w.cancel = nil
	w.gen++
	if w.timer != nil {
		w.timer.Stop()
		w.timer = nil
	}
}

// Deadlines returns the armed lease expiry and self-fence deadline.
func (w *SelfFence) Deadlines() (leaseExpiresAt, selfFenceAt time.Time, armed bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.leaseExp, w.fenceAt, w.armed
}

func (w *SelfFence) fire(gen uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.armed || gen != w.gen {
		return
	}
	w.fenceLocked()
}

func (w *SelfFence) fenceLocked() {
	w.armed = false
	if w.timer != nil {
		w.timer.Stop()
		w.timer = nil
	}
	// Publish the fence before cancellation wakes the process wait path.
	close(w.fenced)
	w.fenceClosed = true
	if w.cancel != nil {
		w.cancel()
		w.cancel = nil
	}
	if w.onFence != nil {
		go w.onFence(FenceEvent{LeaseExpiresAt: w.leaseExp, SelfFenceAt: w.fenceAt, FiredAt: w.clock.Now()})
	}
}

// saturatingSub returns a-b clamped to the int64 range. An absurd
// lease_expires_at_ms far in the past must read as "expired", never wrap
// around into a lease that lies far in the future.
func saturatingSub(a, b int64) int64 {
	d := a - b
	if (a >= 0) != (b >= 0) && (d >= 0) != (a >= 0) {
		if a >= 0 {
			return math.MaxInt64
		}
		return math.MinInt64
	}
	return d
}

// msDuration converts milliseconds to a Duration, saturating at the Duration
// range instead of wrapping. Without the bound a mis-scaled timestamp (for
// example microseconds sent as milliseconds) could multiply into an
// arbitrary positive countdown.
func msDuration(ms int64) time.Duration {
	limit := int64(math.MaxInt64) / int64(time.Millisecond)
	switch {
	case ms > limit:
		return math.MaxInt64
	case ms < -limit:
		return math.MinInt64
	}
	return time.Duration(ms) * time.Millisecond
}
