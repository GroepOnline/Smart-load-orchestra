package runtime

import (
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

	mu       sync.Mutex
	timer    *time.Timer
	gen      uint64
	armed    bool
	leaseExp time.Time
	fenceAt  time.Time
}

type systemClock struct{}

func (systemClock) Now() time.Time { return time.Now() }

// NewSelfFence validates policy and returns a watchdog. clock may be nil to
// use the system clock; onFence is invoked once per arm when the self-fence
// deadline passes and must not block.
func NewSelfFence(policy RuntimePolicy, clock domain.Clock, onFence func(FenceEvent)) (*SelfFence, error) {
	if err := policy.Validate(); err != nil {
		return nil, err
	}
	if clock == nil {
		clock = systemClock{}
	}
	if onFence == nil {
		return nil, errors.New("runtime: nil fence callback")
	}
	return &SelfFence{policy: policy, clock: clock, onFence: onFence}, nil
}

// Arm (re)registers a lease expiry given as server epoch milliseconds. Safe to
// call on every claim and every successful renew; each call replaces the
// pending fence.
func (w *SelfFence) Arm(leaseExpiresAtUnixMs int64) {
	now := w.clock.Now()
	remainingMs := leaseExpiresAtUnixMs - now.UnixMilli()
	ttl := time.Duration(remainingMs) * time.Millisecond
	if remainingMs > 0 && ttl <= 0 {
		ttl = time.Duration(math.MaxInt64)
	}
	margin := time.Duration(w.policy.SelfFenceMarginMs) * time.Millisecond
	fenceIn := ttl - margin
	if fenceIn < 0 {
		fenceIn = 0
	}

	w.mu.Lock()
	w.leaseExp = now.Add(ttl)
	w.fenceAt = now.Add(fenceIn)
	w.armed = true
	w.gen++
	gen := w.gen
	if w.timer != nil {
		w.timer.Stop()
	}
	w.timer = time.AfterFunc(fenceIn, func() { w.fire(gen) })
	w.mu.Unlock()
}

// Disarm cancels any pending fence, e.g. when the attempt completed, failed
// or was cancelled by the runner.
func (w *SelfFence) Disarm() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.armed = false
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
	if !w.armed || gen != w.gen {
		w.mu.Unlock()
		return
	}
	w.armed = false
	event := FenceEvent{
		LeaseExpiresAt: w.leaseExp,
		SelfFenceAt:    w.fenceAt,
		FiredAt:        w.clock.Now(),
	}
	callback := w.onFence
	w.mu.Unlock()
	callback(event)
}
