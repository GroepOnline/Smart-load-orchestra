package runtime

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const harnessWaitTimeout = 5 * time.Second

type fakeTimer struct {
	clock    *fakeTimerClock
	deadline time.Time
	fn       func()
	active   bool
}

func (t *fakeTimer) Stop() bool {
	if t.clock == nil {
		return false
	}
	t.clock.mu.Lock()
	defer t.clock.mu.Unlock()
	if !t.active {
		return false
	}
	t.active = false
	t.clock.notifyLocked()
	return true
}

type fakeTicker struct {
	clock    *fakeTimerClock
	interval time.Duration
	next     time.Time
	ch       chan time.Time
	active   bool
}

func (t *fakeTicker) Chan() <-chan time.Time {
	return t.ch
}

func (t *fakeTicker) Stop() {
	t.clock.mu.Lock()
	defer t.clock.mu.Unlock()
	if !t.active {
		return
	}
	t.active = false
	t.clock.notifyLocked()
}

type fakeDeadlineContext struct {
	parent   context.Context
	deadline time.Time
	done     chan struct{}

	mu         sync.Mutex
	err        error
	stopTimer  func() bool
	stopParent func() bool
}

func (c *fakeDeadlineContext) Deadline() (time.Time, bool) {
	return c.deadline, true
}

func (c *fakeDeadlineContext) Done() <-chan struct{} {
	return c.done
}

func (c *fakeDeadlineContext) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.err
}

func (c *fakeDeadlineContext) Value(key any) any {
	return c.parent.Value(key)
}

func (c *fakeDeadlineContext) finish(err error) {
	if err == nil {
		err = context.Canceled
	}
	c.mu.Lock()
	if c.err != nil {
		c.mu.Unlock()
		return
	}
	c.err = err
	close(c.done)
	stopTimer := c.stopTimer
	stopParent := c.stopParent
	c.stopTimer = nil
	c.stopParent = nil
	c.mu.Unlock()
	if stopTimer != nil {
		stopTimer()
	}
	if stopParent != nil {
		stopParent()
	}
}

// fakeTimerClock is a deterministic timerClock for internal/runtime tests.
// Virtual time only moves when Advance is called; tickers can also be triggered
// explicitly via TriggerTicks.
type fakeTimerClock struct {
	mu             sync.Mutex
	now            time.Time
	timers         []*fakeTimer
	tickers        []*fakeTicker
	changed        chan struct{}
	afterFuncCount *countBarrier
}

func newFakeTimerClock(start time.Time) *fakeTimerClock {
	if start.IsZero() {
		start = time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	}
	return &fakeTimerClock{
		now:            start,
		changed:        make(chan struct{}),
		afterFuncCount: newCountBarrier(),
	}
}

func (c *fakeTimerClock) notifyLocked() {
	close(c.changed)
	c.changed = make(chan struct{})
}

func (c *fakeTimerClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeTimerClock) AfterFunc(d time.Duration, f func()) runtimeTimer {
	if d <= 0 {
		c.afterFuncCount.Inc()
		go f()
		return &fakeTimer{}
	}
	c.mu.Lock()
	t := &fakeTimer{
		clock:    c,
		deadline: c.now.Add(d),
		fn:       f,
		active:   true,
	}
	c.timers = append(c.timers, t)
	c.notifyLocked()
	c.mu.Unlock()
	c.afterFuncCount.Inc()
	return t
}

func (c *fakeTimerClock) AfterFuncCount() int64 {
	return c.afterFuncCount.Load()
}

func (c *fakeTimerClock) WaitForAfterFuncCount(t testing.TB, target int64, desc string) {
	t.Helper()
	c.afterFuncCount.WaitAtLeast(t, target, desc)
}

func (c *fakeTimerClock) NewTicker(d time.Duration) runtimeTicker {
	if d <= 0 {
		d = time.Nanosecond
	}
	c.mu.Lock()
	tk := &fakeTicker{
		clock:    c,
		interval: d,
		next:     c.now.Add(d),
		ch:       make(chan time.Time, 1),
		active:   true,
	}
	c.tickers = append(c.tickers, tk)
	c.notifyLocked()
	c.mu.Unlock()
	return tk
}

func (c *fakeTimerClock) WithTimeout(parent context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	if err := parent.Err(); err != nil {
		fctx := &fakeDeadlineContext{
			parent:   parent,
			deadline: c.Now().Add(d),
			done:     make(chan struct{}),
		}
		fctx.finish(err)
		return fctx, func() {}
	}
	if d <= 0 {
		fctx := &fakeDeadlineContext{
			parent:   parent,
			deadline: c.Now().Add(d),
			done:     make(chan struct{}),
		}
		fctx.finish(context.DeadlineExceeded)
		return fctx, func() {}
	}
	fctx := &fakeDeadlineContext{
		parent: parent,
		done:   make(chan struct{}),
	}
	c.mu.Lock()
	deadline := c.now.Add(d)
	fctx.deadline = deadline
	timer := &fakeTimer{
		clock:    c,
		deadline: deadline,
		fn: func() {
			fctx.finish(context.DeadlineExceeded)
		},
		active: true,
	}
	c.timers = append(c.timers, timer)
	c.notifyLocked()
	c.mu.Unlock()
	c.afterFuncCount.Inc()

	stopParent := context.AfterFunc(parent, func() {
		fctx.finish(parent.Err())
	})
	fctx.mu.Lock()
	if fctx.err != nil {
		fctx.mu.Unlock()
		timer.Stop()
		stopParent()
	} else {
		fctx.stopTimer = timer.Stop
		fctx.stopParent = stopParent
		fctx.mu.Unlock()
	}
	return fctx, func() {
		fctx.finish(context.Canceled)
	}
}

func (c *fakeTimerClock) Advance(d time.Duration) {
	if d < 0 {
		return
	}
	c.mu.Lock()
	c.now = c.now.Add(d)
	now := c.now

	var due []func()
	keptTimers := c.timers[:0]
	for _, t := range c.timers {
		if !t.active {
			continue
		}
		if !t.deadline.After(now) {
			t.active = false
			due = append(due, t.fn)
			continue
		}
		keptTimers = append(keptTimers, t)
	}
	c.timers = keptTimers

	keptTickers := c.tickers[:0]
	for _, tk := range c.tickers {
		if !tk.active {
			continue
		}
		if !tk.next.After(now) {
			select {
			case tk.ch <- now:
			default:
			}
			tk.next = now.Add(tk.interval)
		}
		keptTickers = append(keptTickers, tk)
	}
	c.tickers = keptTickers
	if len(due) > 0 {
		c.notifyLocked()
	}
	c.mu.Unlock()

	for _, fn := range due {
		go fn()
	}
}

func (c *fakeTimerClock) TriggerTicks() {
	c.mu.Lock()
	now := c.now
	keptTickers := c.tickers[:0]
	for _, tk := range c.tickers {
		if !tk.active {
			continue
		}
		select {
		case tk.ch <- now:
		default:
		}
		tk.next = now.Add(tk.interval)
		keptTickers = append(keptTickers, tk)
	}
	c.tickers = keptTickers
	c.mu.Unlock()
}

func (c *fakeTimerClock) activeCountsLocked() (timers, tickers int) {
	for _, t := range c.timers {
		if t.active {
			timers++
		}
	}
	for _, tk := range c.tickers {
		if tk.active {
			tickers++
		}
	}
	return timers, tickers
}

func (c *fakeTimerClock) waitForCount(t testing.TB, want int, pick func(timers, tickers int) int, label string) {
	t.Helper()
	deadline := time.NewTimer(harnessWaitTimeout)
	defer deadline.Stop()
	for {
		c.mu.Lock()
		timers, tickers := c.activeCountsLocked()
		ch := c.changed
		c.mu.Unlock()
		if pick(timers, tickers) >= want {
			return
		}
		select {
		case <-ch:
		case <-deadline.C:
			t.Fatalf("timed out waiting for %d active %s (timers=%d tickers=%d)", want, label, timers, tickers)
		}
	}
}

func (c *fakeTimerClock) WaitForTickers(t testing.TB, n int) {
	t.Helper()
	c.waitForCount(t, n, func(_, tickers int) int { return tickers }, "tickers")
}

func (c *fakeTimerClock) WaitForTimers(t testing.TB, n int) {
	t.Helper()
	c.waitForCount(t, n, func(timers, _ int) int { return timers }, "timers")
}

// stageBarrier coordinates a one-shot transition (e.g. prepare entered, release
// prepare) between test code and background runtime goroutines.
type stageBarrier struct {
	once sync.Once
	ch   chan struct{}
}

func newStageBarrier() *stageBarrier {
	return &stageBarrier{ch: make(chan struct{})}
}

func (b *stageBarrier) Signal() {
	b.once.Do(func() { close(b.ch) })
}

func (b *stageBarrier) Wait(t testing.TB, desc string) {
	t.Helper()
	timer := time.NewTimer(harnessWaitTimeout)
	defer timer.Stop()
	select {
	case <-b.ch:
	case <-timer.C:
		t.Fatalf("timed out waiting for barrier: %s", desc)
	}
}

// countBarrier tracks monotonic stage counts (such as lease claims or renewals)
// and wakes waiters without polling sleeps.
type countBarrier struct {
	count atomic.Int64
	mu    sync.Mutex
	ch    chan struct{}
}

func newCountBarrier() *countBarrier {
	return &countBarrier{ch: make(chan struct{})}
}

func (b *countBarrier) Inc() int64 {
	n := b.count.Add(1)
	b.mu.Lock()
	close(b.ch)
	b.ch = make(chan struct{})
	b.mu.Unlock()
	return n
}

func (b *countBarrier) Load() int64 {
	return b.count.Load()
}

func (b *countBarrier) WaitAtLeast(t testing.TB, target int64, desc string) {
	t.Helper()
	deadline := time.NewTimer(harnessWaitTimeout)
	defer deadline.Stop()
	for {
		if b.count.Load() >= target {
			return
		}
		b.mu.Lock()
		ch := b.ch
		b.mu.Unlock()
		if b.count.Load() >= target {
			return
		}
		select {
		case <-ch:
		case <-deadline.C:
			t.Fatalf("timed out waiting for %s >= %d (got %d)", desc, target, b.count.Load())
		}
	}
}

func TestFakeTimerClockTimersTickersAndTimeout(t *testing.T) {
	clk := newFakeTimerClock(time.Time{})

	fired := newStageBarrier()
	timer := clk.AfterFunc(100*time.Millisecond, fired.Signal)
	clk.WaitForTimers(t, 1)
	clk.Advance(50 * time.Millisecond)
	select {
	case <-fired.ch:
		t.Fatal("timer fired before deadline")
	default:
	}
	clk.Advance(50 * time.Millisecond)
	fired.Wait(t, "fake timer fire")
	if timer.Stop() {
		t.Fatal("Stop() after fire returned true")
	}

	ticker := clk.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	clk.WaitForTickers(t, 1)
	clk.Advance(25 * time.Millisecond)
	select {
	case <-ticker.Chan():
	default:
		t.Fatal("expected ticker fire after Advance")
	}
	clk.TriggerTicks()
	select {
	case <-ticker.Chan():
	default:
		t.Fatal("expected ticker fire after TriggerTicks")
	}

	ctx, cancel := clk.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	clk.Advance(40 * time.Millisecond)
	select {
	case <-ctx.Done():
		if !errors.Is(ctx.Err(), context.DeadlineExceeded) {
			t.Fatalf("ctx.Err() = %v, want DeadlineExceeded", ctx.Err())
		}
	case <-time.After(time.Second):
		t.Fatal("fake timeout context did not expire")
	}
}

func TestFakeTimerClockWithTimeoutDeadlineMatchesTimerUnderConcurrentAdvance(t *testing.T) {
	clk := newFakeTimerClock(time.Time{})
	stopAdvance := make(chan struct{})
	advDone := make(chan struct{})
	go func() {
		defer close(advDone)
		for {
			select {
			case <-stopAdvance:
				return
			default:
				clk.Advance(time.Millisecond)
			}
		}
	}()

	for range 200 {
		ctx, cancel := clk.WithTimeout(context.Background(), 50*time.Millisecond)
		dl, ok := ctx.Deadline()
		if !ok {
			cancel()
			close(stopAdvance)
			<-advDone
			t.Fatal("expected deadline from fakeTimerClock.WithTimeout")
		}
		clk.mu.Lock()
		matched := !clk.now.Before(dl)
		if !matched {
			for _, tm := range clk.timers {
				if tm.active && tm.deadline.Equal(dl) {
					matched = true
					break
				}
			}
		}
		clk.mu.Unlock()
		cancel()
		if !matched {
			close(stopAdvance)
			<-advDone
			t.Fatalf("WithTimeout deadline %v diverged from scheduled timer", dl)
		}
	}
	close(stopAdvance)
	<-advDone
}

type runnerResult struct {
	code int
	err  error
}

func startAttemptRunnerAsync(runner *AttemptRunner, attemptID string) <-chan runnerResult {
	done := make(chan runnerResult, 1)
	go func() {
		code, err := runner.Run(context.Background(), attemptID)
		done <- runnerResult{code: code, err: err}
	}()
	return done
}
