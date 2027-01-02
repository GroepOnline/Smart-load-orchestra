package workerlease_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/workerlease"
)

type manualTimer struct {
	clk     *manualTimerClock
	at      time.Time
	fn      func()
	stopped bool
}

func (t *manualTimer) Stop() bool {
	t.clk.mu.Lock()
	defer t.clk.mu.Unlock()
	if t.stopped {
		return false
	}
	t.stopped = true
	return true
}

type manualTicker struct {
	clk     *manualTimerClock
	period  time.Duration
	next    time.Time
	ch      chan time.Time
	stopped bool
}

func (t *manualTicker) Chan() <-chan time.Time { return t.ch }

func (t *manualTicker) Stop() {
	t.clk.mu.Lock()
	defer t.clk.mu.Unlock()
	t.stopped = true
}

type manualTimerClock struct {
	mu      sync.Mutex
	now     time.Time
	timers  []*manualTimer
	tickers []*manualTicker
}

func newManualTimerClock(start time.Time) *manualTimerClock {
	return &manualTimerClock{now: start}
}

func (c *manualTimerClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *manualTimerClock) AfterFunc(d time.Duration, f func()) workerlease.Timer {
	c.mu.Lock()
	t := &manualTimer{clk: c, at: c.now.Add(d), fn: f}
	c.timers = append(c.timers, t)
	c.mu.Unlock()
	return t
}

func (c *manualTimerClock) NewTicker(d time.Duration) workerlease.Ticker {
	c.mu.Lock()
	tk := &manualTicker{clk: c, period: d, next: c.now.Add(d), ch: make(chan time.Time, 8)}
	c.tickers = append(c.tickers, tk)
	c.mu.Unlock()
	return tk
}

func (c *manualTimerClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	now := c.now
	var fire []func()
	keptTimers := c.timers[:0]
	for _, t := range c.timers {
		if t.stopped {
			continue
		}
		if !t.at.After(now) {
			t.stopped = true
			fire = append(fire, t.fn)
			continue
		}
		keptTimers = append(keptTimers, t)
	}
	c.timers = keptTimers

	keptTickers := c.tickers[:0]
	for _, tk := range c.tickers {
		if tk.stopped {
			continue
		}
		if !tk.next.After(now) {
			for !tk.next.After(now) {
				tk.next = tk.next.Add(tk.period)
			}
			select {
			case tk.ch <- now:
			default:
			}
		}
		keptTickers = append(keptTickers, tk)
	}
	c.tickers = keptTickers
	c.mu.Unlock()

	for _, fn := range fire {
		fn()
	}
}

type hookedLeaseStore struct {
	*fakeLeaseStore
	renewCalls  atomic.Int32
	verifyCalls atomic.Int32
	verifyErr   error
	renewDone   chan struct{}
	onRenew     func()
	onRelease   func()
	releaseDone chan struct{}
}

func newHookedLeaseStore(start time.Time) *hookedLeaseStore {
	return &hookedLeaseStore{
		fakeLeaseStore: &fakeLeaseStore{
			clock:   &fakeClock{now: start},
			records: make(map[string]*fakeLeaseRecord),
		},
		renewDone:   make(chan struct{}, 32),
		releaseDone: make(chan struct{}, 4),
	}
}

func (s *hookedLeaseStore) AcquireNext(_ context.Context, key, holderID string, expiresAt time.Time) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.acqErr != nil {
		return 0, s.acqErr
	}
	rec := s.records[key]
	if rec == nil {
		rec = &fakeLeaseRecord{}
		s.records[key] = rec
	}
	if rec.held && rec.expiresAt.After(s.clock.Now()) {
		return 0, redisstore.ErrLeaseHeld
	}
	rec.lastFence++
	rec.fence = rec.lastFence
	rec.holder = holderID
	rec.expiresAt = expiresAt
	rec.held = true
	return rec.fence, nil
}

func (s *hookedLeaseStore) Renew(_ context.Context, key, holderID string, fenceToken int64, expiresAt time.Time) error {
	if s.onRenew != nil {
		s.onRenew()
	}
	s.mu.Lock()
	defer func() {
		s.mu.Unlock()
		s.renewCalls.Add(1)
		select {
		case s.renewDone <- struct{}{}:
		default:
		}
	}()
	if s.renewErr != nil {
		return s.renewErr
	}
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
	if !rec.expiresAt.After(s.clock.Now()) {
		return domain.ErrLeaseExpired
	}
	rec.expiresAt = expiresAt
	return nil
}

func (s *hookedLeaseStore) Release(_ context.Context, key, holderID string, fenceToken int64) error {
	if s.onRelease != nil {
		s.onRelease()
	}
	s.mu.Lock()
	defer func() {
		s.mu.Unlock()
		select {
		case s.releaseDone <- struct{}{}:
		default:
		}
	}()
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

func (s *hookedLeaseStore) Verify(_ context.Context, key, holderID string, fenceToken int64) error {
	s.verifyCalls.Add(1)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.verifyErr != nil {
		return s.verifyErr
	}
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
	if !rec.expiresAt.After(s.clock.Now()) {
		return domain.ErrLeaseExpired
	}
	return nil
}

func waitForContextFenceExpiry(ctx context.Context, t testing.TB, want time.Time) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if got, ok := workerlease.FenceFromContext(ctx); ok && got.ExpiresAt.Equal(want) {
			return
		}
		time.Sleep(time.Millisecond)
	}
	got, ok := workerlease.FenceFromContext(ctx)
	t.Fatalf("FenceFromContext = (%+v, %v); want ExpiresAt=%v", got, ok, want)
}
