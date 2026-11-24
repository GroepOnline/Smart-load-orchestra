package runtime

import (
	"sync"
	"testing"
	"time"
)

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }

func tinyPolicy() RuntimePolicy {
	return RuntimePolicy{
		HeartbeatIntervalMs:   1,
		AcceptTTLMs:           1,
		RunningLeaseTTLMs:     3,
		ReaperIntervalMs:      1,
		FailoverBudgetMs:      0,
		SelfFenceMarginMs:     1,
		OfflineLogBufferBytes: 1,
	}
}

func fenceChan() (chan FenceEvent, func(FenceEvent)) {
	ch := make(chan FenceEvent, 4)
	return ch, func(ev FenceEvent) { ch <- ev }
}

func TestNewSelfFenceValidation(t *testing.T) {
	_, cb := fenceChan()
	if _, err := NewSelfFence(RuntimePolicy{}, nil, cb); err == nil {
		t.Fatal("invalid policy accepted")
	}
	if _, err := NewSelfFence(tinyPolicy(), nil, nil); err == nil {
		t.Fatal("nil callback accepted")
	}
	if _, err := NewSelfFence(tinyPolicy(), realClock{}, cb); err != nil {
		t.Fatalf("valid construction failed: %v", err)
	}
}

func TestSelfFenceFiresBeforeLeaseExpiry(t *testing.T) {
	policy := tinyPolicy()
	policy.SelfFenceMarginMs = 40
	ch, cb := fenceChan()
	w, err := NewSelfFence(policy, realClock{}, cb)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Disarm()

	expiresAt := time.Now().Add(200 * time.Millisecond).UnixMilli()
	start := time.Now()
	w.Arm(expiresAt)

	select {
	case ev := <-ch:
		if ev.SelfFenceAt.After(ev.LeaseExpiresAt) {
			t.Fatalf("self-fence %v after lease expiry %v", ev.SelfFenceAt, ev.LeaseExpiresAt)
		}
		if got := ev.LeaseExpiresAt.Sub(ev.SelfFenceAt); got != 40*time.Millisecond {
			t.Fatalf("fence margin = %v; want %v", got, 40*time.Millisecond)
		}
		if elapsed := time.Since(start); elapsed < 100*time.Millisecond || elapsed > 500*time.Millisecond {
			t.Fatalf("fired at %v; want ~160ms (200ms ttl - 40ms margin)", elapsed)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("fence callback never fired")
	}
}

func TestSelfFenceDeadlines(t *testing.T) {
	_, cb := fenceChan()
	w, err := NewSelfFence(tinyPolicy(), realClock{}, cb)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, armed := w.Deadlines(); armed {
		t.Fatal("deadlines armed before Arm")
	}
	expiresAt := time.Now().Add(time.Hour).UnixMilli()
	w.Arm(expiresAt)
	defer w.Disarm()
	leaseExp, fenceAt, armed := w.Deadlines()
	if !armed {
		t.Fatal("not armed after Arm")
	}
	if leaseExp.Sub(fenceAt) != time.Duration(tinyPolicy().SelfFenceMarginMs)*time.Millisecond {
		t.Fatalf("deadline gap = %v; want margin", leaseExp.Sub(fenceAt))
	}
}

func TestSelfFenceDisarm(t *testing.T) {
	ch, cb := fenceChan()
	w, err := NewSelfFence(tinyPolicy(), realClock{}, cb)
	if err != nil {
		t.Fatal(err)
	}
	w.Arm(time.Now().Add(30 * time.Millisecond).UnixMilli())
	w.Disarm()
	select {
	case <-ch:
		t.Fatal("fence fired after Disarm")
	case <-time.After(80 * time.Millisecond):
	}
	if _, _, armed := w.Deadlines(); armed {
		t.Fatal("still armed after Disarm")
	}
}

func TestSelfFenceRearmPushesDeadline(t *testing.T) {
	ch, cb := fenceChan()
	w, err := NewSelfFence(tinyPolicy(), realClock{}, cb)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Disarm()
	w.Arm(time.Now().Add(40 * time.Millisecond).UnixMilli())
	w.Arm(time.Now().Add(10 * time.Second).UnixMilli())
	select {
	case <-ch:
		t.Fatal("stale fence fired after re-arm")
	case <-time.After(90 * time.Millisecond):
	}
}

func TestSelfFenceImmediateOnExpiredLease(t *testing.T) {
	ch, cb := fenceChan()
	w, err := NewSelfFence(tinyPolicy(), realClock{}, cb)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Disarm()
	w.Arm(time.Now().Add(-time.Hour).UnixMilli())
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatal("already-expired lease did not fence immediately")
	}
}

type jumpClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *jumpClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *jumpClock) set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = t
}

func TestSelfFenceImmuneToWallClockJump(t *testing.T) {
	ch, cb := fenceChan()
	clk := &jumpClock{t: time.Now()}
	w, err := NewSelfFence(tinyPolicy(), clk, cb)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Disarm()

	w.Arm(clk.Now().Add(80 * time.Millisecond).UnixMilli())
	// Simulate a wall-clock jump forward after arming. The armed countdown is
	// monotonic, so the fence must still fire on the original schedule.
	clk.set(clk.Now().Add(365 * 24 * time.Hour))

	start := time.Now()
	select {
	case ev := <-ch:
		elapsed := time.Since(start)
		if elapsed > 500*time.Millisecond {
			t.Fatalf("fence fired %v after arm; wall jump affected countdown", elapsed)
		}
		if ev.FiredAt.Before(clk.Now().Add(-time.Hour)) {
			t.Fatal("fired timestamp inconsistent with injected clock")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("fence did not fire on monotonic schedule after wall jump")
	}
}

func TestSelfFenceFireOncePerArm(t *testing.T) {
	var mu sync.Mutex
	count := 0
	w, err := NewSelfFence(tinyPolicy(), realClock{}, func(FenceEvent) {
		mu.Lock()
		count++
		mu.Unlock()
	})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Disarm()
	w.Arm(time.Now().Add(30 * time.Millisecond).UnixMilli())
	time.Sleep(80 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	if count != 1 {
		t.Fatalf("callback fired %d times; want exactly 1", count)
	}
}
