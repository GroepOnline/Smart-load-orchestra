package runtime

import (
	"context"
	"sync"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type onceSignal struct {
	ch   chan struct{}
	once sync.Once
}

func newOnceSignal() onceSignal {
	return onceSignal{ch: make(chan struct{})}
}

func (s *onceSignal) trigger() {
	s.once.Do(func() {
		close(s.ch)
	})
}

type inFlightSignals struct {
	cancelCh <-chan struct{}
	evictCh  <-chan struct{}
}

func (a *inFlightAttempt) evict() {
	a.evictSig.trigger()
}

func (f *daemonInFlight) evictAll() {
	f.inFlightMu.Lock()
	f.evicted = true
	entries := make([]*inFlightAttempt, 0, len(f.inFlight))
	for _, entry := range f.inFlight {
		if entry != nil {
			entries = append(entries, entry)
		}
	}
	f.inFlightMu.Unlock()
	for _, entry := range entries {
		entry.evict()
	}
}

// drainController dynamically enforces drain deadlines and force escalations
// received over the push WebSocket while in-flight attempts are draining.
type drainController struct {
	attemptCtx context.Context
	clock      domain.Clock
	inFlight   *daemonInFlight

	mu      sync.Mutex
	closed  bool
	evicted bool
	timer   *time.Timer
	gen     uint64
}

func newDrainController(attemptCtx context.Context, clock domain.Clock, inFlight *daemonInFlight) *drainController {
	return &drainController{
		attemptCtx: attemptCtx,
		clock:      clock,
		inFlight:   inFlight,
	}
}

// Apply updates the active drain deadline or triggers immediate eviction when
// force is set or the deadline has already elapsed.
func (c *drainController) Apply(frame NodeFrame) {
	if c == nil || frame.Type != "drain" {
		return
	}
	c.mu.Lock()
	if c.closed || c.evicted {
		c.mu.Unlock()
		return
	}
	c.stopTimerLocked()
	if frame.Force {
		c.evicted = true
		c.mu.Unlock()
		c.inFlight.evictAll()
		return
	}
	if frame.DrainDeadlineAt == nil {
		c.gen++
		c.mu.Unlock()
		return
	}
	remaining := frame.DrainDeadlineAt.Sub(c.clock.Now())
	if remaining <= 0 {
		c.evicted = true
		c.mu.Unlock()
		c.inFlight.evictAll()
		return
	}
	c.gen++
	gen := c.gen
	c.timer = time.AfterFunc(remaining, func() {
		c.fire(gen)
	})
	c.mu.Unlock()
}

func (c *drainController) fire(gen uint64) {
	c.mu.Lock()
	if c.closed || c.evicted || c.gen != gen {
		c.mu.Unlock()
		return
	}
	if c.attemptCtx != nil && c.attemptCtx.Err() != nil {
		c.mu.Unlock()
		return
	}
	c.evicted = true
	c.timer = nil
	c.mu.Unlock()
	c.inFlight.evictAll()
}

func (c *drainController) stopTimerLocked() {
	if c.timer != nil {
		c.timer.Stop()
		c.timer = nil
	}
}

// Stop cancels any pending drain deadline timer.
func (c *drainController) Stop() {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.closed = true
	c.stopTimerLocked()
	c.mu.Unlock()
}

func offerStreamCtx(waitCtx, drainDoneCtx context.Context, d *Daemon) context.Context {
	if d.draining.Load() {
		return drainDoneCtx
	}
	return waitCtx
}

func shouldStopOfferStream(waitCtx, drainDoneCtx context.Context, d *Daemon) bool {
	if drainDoneCtx.Err() != nil || d.fatalError() != nil {
		return true
	}
	return waitCtx.Err() != nil && !d.draining.Load()
}

func handleDrainFrame(
	attemptCtx context.Context,
	d *Daemon,
	cancelWait context.CancelFunc,
	drainCtrl *drainController,
	frame NodeFrame,
) {
	wasDraining := d.draining.Swap(true)
	if !wasDraining {
		d.logErr("chef-runner: remote drain requested; draining active attempts\n")
	} else {
		d.logErr("chef-runner: remote drain updated; applying new drain policy\n")
	}
	d.notifyHeartbeat()
	if cancelWait != nil {
		cancelWait()
	}
	if drainCtrl != nil {
		drainCtrl.Apply(frame)
	} else if attemptCtx != nil && attemptCtx.Err() == nil && (frame.Force || (frame.DrainDeadlineAt != nil && !frame.DrainDeadlineAt.After(d.cfg.Clock.Now()))) {
		d.evictAll()
	}
}
