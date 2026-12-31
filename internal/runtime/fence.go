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

	mu          sync.Mutex
	timer       runtimeTimer
	gen         uint64
	armed       bool
	leaseExp    time.Time
	fenceAt     time.Time
	fenced      chan struct{}
	fenceClosed bool
}

// NewSelfFence validates policy and returns a watchdog. clock must not be nil.
//
// When an armed deadline passes the watchdog first closes the channel
// returned by Fenced, then invokes onFence exactly once for that arm in a
// goroutine of its own with no lock held. A slow or blocking onFence therefore
// never delays the fence signal, Arm, Disarm, Deadlines or a later fence;
// callbacks of successive arms may run concurrently.
func NewSelfFence(policy RuntimePolicy, clock domain.Clock, onFence func(FenceEvent)) (*SelfFence, error) {
	if err := policy.Validate(); err != nil {
		return nil, err
	}
	if clock == nil {
		return nil, errors.New("runtime: clock is required")
	}
	if onFence == nil {
		return nil, errors.New("runtime: nil fence callback")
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

// Arm (re)registers a lease expiry given as server epoch milliseconds and
// returns the fence channel of the epoch it starts. Safe to call on every
// claim and every successful renew; each call replaces the pending fence.
//
// Callers must select on the returned channel: re-arming after a fence starts
// a new epoch, so a channel read before the arm may already be closed and
// would report an immediate fence.
func (w *SelfFence) Arm(leaseExpiresAtUnixMs int64) <-chan struct{} {
	now := w.clock.Now()
	ttl := msDuration(saturatingSub(leaseExpiresAtUnixMs, now.UnixMilli()))
	margin := msDuration(w.policy.SelfFenceMarginMs)
	var fenceIn time.Duration
	if ttl > margin {
		fenceIn = ttl - margin
	}

	w.mu.Lock()
	if w.fenceClosed {
		w.fenced = make(chan struct{})
		w.fenceClosed = false
	}
	w.leaseExp = now.Add(ttl)
	w.fenceAt = now.Add(fenceIn)
	w.armed = true
	w.gen++
	gen := w.gen
	if w.timer != nil {
		w.timer.Stop()
	}
	w.timer = afterFunc(w.clock, fenceIn, func() { w.fire(gen) })
	epoch := w.fenced
	w.mu.Unlock()
	return epoch
}

// Rearm extends the active fence epoch only when expectedEpoch is still armed
// and unfenced. If the fence has already fired, was disarmed, or belongs to a
// different epoch, Rearm does not start a new epoch and returns
// (expectedEpoch, false).
func (w *SelfFence) Rearm(expectedEpoch <-chan struct{}, leaseExpiresAtUnixMs int64) (<-chan struct{}, bool) {
	now := w.clock.Now()
	ttl := msDuration(saturatingSub(leaseExpiresAtUnixMs, now.UnixMilli()))
	margin := msDuration(w.policy.SelfFenceMarginMs)
	var fenceIn time.Duration
	if ttl > margin {
		fenceIn = ttl - margin
	}

	w.mu.Lock()
	if !w.armed || w.fenceClosed || w.fenced != expectedEpoch {
		w.mu.Unlock()
		return expectedEpoch, false
	}
	w.leaseExp = now.Add(ttl)
	w.fenceAt = now.Add(fenceIn)
	w.gen++
	gen := w.gen
	if w.timer != nil {
		w.timer.Stop()
	}
	w.timer = afterFunc(w.clock, fenceIn, func() { w.fire(gen) })
	epoch := w.fenced
	w.mu.Unlock()
	return epoch, true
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
	close(w.fenced)
	w.fenceClosed = true
	event := FenceEvent{
		LeaseExpiresAt: w.leaseExp,
		SelfFenceAt:    w.fenceAt,
		FiredAt:        w.clock.Now(),
	}
	callback := w.onFence
	w.mu.Unlock()
	callback(event)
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
