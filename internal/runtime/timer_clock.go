package runtime

import (
	"context"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// runtimeTimer is a stoppable one-shot timer used by SelfFence and runtime timeouts.
type runtimeTimer interface {
	Stop() bool
}

// runtimeTicker is a stoppable periodic ticker used by lease renewal and heartbeat loops.
type runtimeTicker interface {
	Chan() <-chan time.Time
	Stop()
}

// timerClock optionally extends domain.Clock with injectable timers, tickers,
// and timeout contexts. Production clocks that only implement domain.Clock fall
// back directly to monotonic OS timers via the stdlib time package.
type timerClock interface {
	domain.Clock
	AfterFunc(d time.Duration, f func()) runtimeTimer
	NewTicker(d time.Duration) runtimeTicker
	WithTimeout(parent context.Context, d time.Duration) (context.Context, context.CancelFunc)
}

type osTicker struct {
	*time.Ticker
}

func (t osTicker) Chan() <-chan time.Time {
	return t.C
}

func runnerClock(r *AttemptRunner) domain.Clock {
	if r != nil {
		if r.cfg.Clock != nil {
			return r.cfg.Clock
		}
		if r.fence != nil && r.fence.clock != nil {
			return r.fence.clock
		}
	}
	return clock.System{}
}

func afterFunc(c domain.Clock, d time.Duration, f func()) runtimeTimer {
	if tc, ok := c.(timerClock); ok {
		return tc.AfterFunc(d, f)
	}
	return time.AfterFunc(d, f)
}

func newTicker(c domain.Clock, d time.Duration) runtimeTicker {
	if tc, ok := c.(timerClock); ok {
		return tc.NewTicker(d)
	}
	return osTicker{Ticker: time.NewTicker(d)}
}

func withTimeout(parent context.Context, c domain.Clock, d time.Duration) (context.Context, context.CancelFunc) {
	if tc, ok := c.(timerClock); ok {
		return tc.WithTimeout(parent, d)
	}
	return context.WithTimeout(parent, d)
}
