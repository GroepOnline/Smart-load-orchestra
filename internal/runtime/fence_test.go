package runtime

import (
	"math"
	"sync"
	"sync/atomic"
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
		OutputDrainTimeoutMs:  1,
		OfflineLogBufferBytes: 1,
		NodeMaxResponseBytes:  4096,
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
	deadline := time.Now().Add(2 * time.Second)
	for {
		mu.Lock()
		fired := count
		mu.Unlock()
		if fired >= 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("callback fired %d times; want exactly 1", fired)
		}
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(100 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	if count != 1 {
		t.Fatalf("callback fired %d times; want exactly 1", count)
	}
}

func TestSaturatingSub(t *testing.T) {
	for _, tt := range []struct {
		name string
		a, b int64
		want int64
	}{
		{"ordinary", 1500, 500, 1000},
		{"negative result", 500, 1500, -1000},
		{"underflow saturates", math.MinInt64, 1_800_000_000_000, math.MinInt64},
		{"overflow saturates", math.MaxInt64, -1, math.MaxInt64},
		{"exact min", math.MinInt64 + 1, 1, math.MinInt64},
		{"exact max", math.MaxInt64 - 1, -1, math.MaxInt64},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := saturatingSub(tt.a, tt.b); got != tt.want {
				t.Fatalf("saturatingSub(%d, %d) = %d; want %d", tt.a, tt.b, got, tt.want)
			}
		})
	}
}

func TestMsDurationSaturates(t *testing.T) {
	limit := int64(math.MaxInt64) / int64(time.Millisecond)
	for _, tt := range []struct {
		name string
		ms   int64
		want time.Duration
	}{
		{"zero", 0, 0},
		{"ordinary", 1500, 1500 * time.Millisecond},
		{"largest exact", limit, time.Duration(limit) * time.Millisecond},
		{"one past limit", limit + 1, math.MaxInt64},
		// 2*limit+3 ms used to wrap back to a small positive Duration.
		{"wraps positive without bound", 2*limit + 3, math.MaxInt64},
		{"microseconds sent as ms", 1_800_000_000_000_000, math.MaxInt64},
		{"max int64", math.MaxInt64, math.MaxInt64},
		{"most negative exact", -limit, time.Duration(-limit) * time.Millisecond},
		{"one below negative limit", -limit - 1, math.MinInt64},
		{"min int64", math.MinInt64, math.MinInt64},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := msDuration(tt.ms); got != tt.want {
				t.Fatalf("msDuration(%d) = %d; want %d", tt.ms, got, tt.want)
			}
		})
	}
}

func TestSelfFenceArmExtremeExpiries(t *testing.T) {
	for _, tt := range []struct {
		name      string
		expiresAt int64
		wantFire  bool
	}{
		{"far future max int64", math.MaxInt64, false},
		{"far future past ms range", time.Now().UnixMilli() + int64(math.MaxInt64)/int64(time.Millisecond) + 1, false},
		{"mis-scaled nanoseconds", time.Now().UnixNano(), false},
		{"far past min int64", math.MinInt64, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ch, cb := fenceChan()
			w, err := NewSelfFence(tinyPolicy(), realClock{}, cb)
			if err != nil {
				t.Fatal(err)
			}
			defer w.Disarm()
			w.Arm(tt.expiresAt)
			leaseExp, fenceAt, armed := w.Deadlines()
			if !tt.wantFire {
				if !armed || !leaseExp.After(time.Now().Add(100*365*24*time.Hour)) || fenceAt.After(leaseExp) {
					t.Fatalf("deadlines = %v/%v armed=%v; want a far-future fence", leaseExp, fenceAt, armed)
				}
			}
			select {
			case <-ch:
				if !tt.wantFire {
					t.Fatal("far-future lease fenced immediately")
				}
			case <-time.After(60 * time.Millisecond):
				if tt.wantFire {
					t.Fatal("far-past lease did not fence immediately")
				}
			}
		})
	}
}

func TestSelfFenceHugeMarginFencesImmediately(t *testing.T) {
	policy := tinyPolicy()
	policy.SelfFenceMarginMs = math.MaxInt64
	ch, cb := fenceChan()
	w, err := NewSelfFence(policy, realClock{}, cb)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Disarm()
	w.Arm(time.Now().Add(time.Hour).UnixMilli())
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatal("margin beyond lease did not fence immediately")
	}
}

// TestSelfFenceBlockingCallback pins the self-fencing semantics: the fence
// signal is delivered by the watchdog itself, and a callback that never
// returns cannot delay it, the watchdog API, or the next arm's fence.
func TestSelfFenceBlockingCallback(t *testing.T) {
	release := make(chan struct{})
	entered := make(chan struct{}, 4)
	var calls atomic.Int32
	w, err := NewSelfFence(tinyPolicy(), realClock{}, func(FenceEvent) {
		calls.Add(1)
		entered <- struct{}{}
		<-release
	})
	if err != nil {
		t.Fatal(err)
	}
	defer close(release)
	defer w.Disarm()

	first := w.Fenced()
	w.Arm(time.Now().Add(-time.Second).UnixMilli())
	waitClosed(t, first, "first fence signal")
	waitEntered(t, entered)

	apiDone := make(chan struct{})
	go func() {
		defer close(apiDone)
		w.Deadlines()
		w.Arm(time.Now().Add(time.Hour).UnixMilli())
		w.Disarm()
	}()
	waitClosed(t, apiDone, "Arm/Disarm/Deadlines while callback blocks")

	second := w.Fenced()
	if second == first {
		t.Fatal("re-arm after fence reused the closed fence channel")
	}
	select {
	case <-second:
		t.Fatal("new epoch fence channel closed before its deadline")
	default:
	}
	w.Arm(time.Now().Add(-time.Second).UnixMilli())
	waitClosed(t, second, "second fence signal behind a blocked callback")
	waitEntered(t, entered)

	time.Sleep(30 * time.Millisecond)
	if got := calls.Load(); got != 2 {
		t.Fatalf("callback ran %d times; want exactly once per fenced arm (2)", got)
	}
}

func TestSelfFenceFencedStableAcrossRenew(t *testing.T) {
	_, cb := fenceChan()
	w, err := NewSelfFence(tinyPolicy(), realClock{}, cb)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Disarm()
	before := w.Fenced()
	w.Arm(time.Now().Add(time.Hour).UnixMilli())
	w.Arm(time.Now().Add(2 * time.Hour).UnixMilli())
	w.Disarm()
	w.Arm(time.Now().Add(time.Hour).UnixMilli())
	if w.Fenced() != before {
		t.Fatal("renew or disarm replaced an unfenced epoch channel")
	}
	select {
	case <-before:
		t.Fatal("fence channel closed without a fence")
	default:
	}
}

func waitClosed(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatalf("%s did not complete promptly", what)
	}
}

func waitEntered(t *testing.T, entered <-chan struct{}) {
	t.Helper()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("fence callback never ran")
	}
}

// TestSelfFenceArmReturnsEpochChannel pins the safer API: Arm hands back the
// channel of the epoch it starts, so a caller can never select on a channel
// read before the arm (which belongs to the previous epoch and may already be
// closed).
func TestSelfFenceArmReturnsEpochChannel(t *testing.T) {
	_, cb := fenceChan()
	w, err := NewSelfFence(tinyPolicy(), realClock{}, cb)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Disarm()

	first := w.Arm(time.Now().Add(-time.Second).UnixMilli())
	waitClosed(t, first, "first epoch fence signal")

	// A channel read before the next arm is the closed previous epoch: the
	// returned channel must be a different, still-open epoch.
	stale := w.Fenced()
	second := w.Arm(time.Now().Add(time.Hour).UnixMilli())
	if second == stale {
		t.Fatal("Arm returned the closed channel of the previous epoch")
	}
	if second != w.Fenced() {
		t.Fatal("Arm return value is not the current epoch channel")
	}
	select {
	case <-second:
		t.Fatal("new epoch closed before its deadline")
	default:
	}
}

func TestSelfFenceRearmActiveAndRefusesFencedOrDisarmed(t *testing.T) {
	ch, cb := fenceChan()
	clk := &jumpClock{t: time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)}
	w, err := NewSelfFence(tinyPolicy(), clk, cb)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Disarm()

	// Active epoch can be extended in place.
	active := w.Arm(clk.Now().Add(time.Hour).UnixMilli())
	wantExp := clk.Now().Add(2 * time.Hour)
	rearmed, ok := w.Rearm(active, wantExp.UnixMilli())
	if !ok {
		t.Fatal("Rearm returned false for active unfenced epoch")
	}
	if rearmed != active {
		t.Fatal("Rearm changed channel for active epoch")
	}
	gotExp, _, armed := w.Deadlines()
	if !armed || !gotExp.Equal(wantExp) {
		t.Fatalf("Deadlines after Rearm = (%v, armed=%v), want (%v, armed=true)", gotExp, armed, wantExp)
	}

	// Mismatched epoch must be rejected without disarming the active epoch.
	other := make(chan struct{})
	if got, ok := w.Rearm(other, clk.Now().Add(3*time.Hour).UnixMilli()); ok || got != other {
		t.Fatalf("Rearm(wrongEpoch) = (%v, %v), want (wrongEpoch, false)", got, ok)
	}

	// Disarmed fence must reject Rearm.
	w.Disarm()
	if _, ok := w.Rearm(active, clk.Now().Add(3*time.Hour).UnixMilli()); ok {
		t.Fatal("Rearm succeeded after Disarm")
	}

	// Already-fenced epoch must never be resurrected by Rearm.
	fencedEpoch := w.Arm(clk.Now().Add(-time.Second).UnixMilli())
	waitClosed(t, fencedEpoch, "expired epoch fence signal")
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatal("expected fence callback")
	}
	if got, ok := w.Rearm(fencedEpoch, clk.Now().Add(time.Hour).UnixMilli()); ok || got != fencedEpoch {
		t.Fatalf("Rearm(fencedEpoch) = (%v, %v), want (fencedEpoch, false)", got, ok)
	}
	if _, _, armed := w.Deadlines(); armed {
		t.Fatal("Rearm resurrected an already-fenced epoch")
	}
}
