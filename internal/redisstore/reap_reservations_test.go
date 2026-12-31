package redisstore

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

type reapSpyPin struct {
	rangeCalls int
	rangeKey   string
	rangeMax   int64
	rangeLimit int
	rangeRes   []string
	rangeErr   error

	runCalls  int
	runScript *Script
	runKeys   []string
	runArgs   []any
	runPin    Pin
	runRes    any
	runErr    error
}

func (p *reapSpyPin) RangeByScore(_ context.Context, key string, maxScore int64, limit int) ([]string, error) {
	p.rangeCalls++
	p.rangeKey = key
	p.rangeMax = maxScore
	p.rangeLimit = limit
	return p.rangeRes, p.rangeErr
}

func (p *reapSpyPin) Run(_ context.Context, script *Script, keys []string, args []any, pin Pin) (any, error) {
	p.runCalls++
	p.runScript = script
	p.runKeys = slices.Clone(keys)
	p.runArgs = slices.Clone(args)
	p.runPin = pin
	return p.runRes, p.runErr
}

func TestReapExpiredReservationsPrecheckSpy(t *testing.T) {
	ctx := t.Context()
	wantPin := Pin{Local: 1, Replicas: 1, Timeout: 2 * time.Second}
	wantExpKey, err := BudgetReservationExpiryKey("b-spy")
	if err != nil {
		t.Fatal(err)
	}

	t.Run("idle budget skips Run", func(t *testing.T) {
		spy := &reapSpyPin{rangeRes: []string{}}
		clock := newTestClock()
		store, err := NewStore(spy, clock)
		if err != nil {
			t.Fatal(err)
		}
		got, err := store.ReapExpiredReservations(ctx, "b-spy", 25, wantPin)
		if err != nil {
			t.Fatalf("unexpected err: %v", err)
		}
		if got != 0 {
			t.Fatalf("reaped=%d, want 0", got)
		}
		if spy.rangeCalls != 1 {
			t.Fatalf("RangeByScore calls=%d, want 1", spy.rangeCalls)
		}
		if spy.rangeKey != wantExpKey || spy.rangeMax != clock.Now().UnixMilli() || spy.rangeLimit != 1 {
			t.Fatalf("RangeByScore=(%q, %d, %d), want (%q, %d, 1)",
				spy.rangeKey, spy.rangeMax, spy.rangeLimit, wantExpKey, clock.Now().UnixMilli())
		}
		if spy.runCalls != 0 {
			t.Fatalf("Run calls=%d, want 0 for idle budget", spy.runCalls)
		}
	})

	t.Run("expired entry invokes Run with same timestamp batch and pin", func(t *testing.T) {
		spy := &reapSpyPin{rangeRes: []string{"r1"}, runRes: int64(3)}
		clock := newTestClock()
		wantNow := clock.Now().UnixMilli()
		store, err := NewStore(spy, clock)
		if err != nil {
			t.Fatal(err)
		}
		got, err := store.ReapExpiredReservations(ctx, "b-spy", 10, wantPin)
		if err != nil {
			t.Fatalf("unexpected err: %v", err)
		}
		if got != 3 {
			t.Fatalf("reaped=%d, want 3", got)
		}
		if spy.rangeCalls != 1 || spy.runCalls != 1 {
			t.Fatalf("calls range=%d run=%d, want 1/1", spy.rangeCalls, spy.runCalls)
		}
		if spy.runScript != ReapExpiredReservations {
			t.Fatalf("script=%v, want ReapExpiredReservations", spy.runScript)
		}
		wantKeys, err := budgetKeys("b-spy")
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(spy.runKeys, wantKeys[:3]) {
			t.Fatalf("keys=%v, want %v", spy.runKeys, wantKeys[:3])
		}
		if len(spy.runArgs) != 2 || spy.runArgs[0] != wantNow || spy.runArgs[1] != 10 {
			t.Fatalf("args=%v, want [%d 10]", spy.runArgs, wantNow)
		}
		if spy.runPin != wantPin {
			t.Fatalf("pin=%+v, want %+v", spy.runPin, wantPin)
		}
	})
}

func TestReapExpiredReservationsPrecheckErrors(t *testing.T) {
	ctx := t.Context()
	wantPin := Pin{Local: 1, Replicas: 1, Timeout: 2 * time.Second}
	errRangeBoom := errors.New("range boom")
	spy := &reapSpyPin{rangeErr: errRangeBoom}
	store, err := NewStore(spy, newTestClock())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.ReapExpiredReservations(ctx, "b-spy", 0, wantPin); !errors.Is(err, ErrBadInput) {
		t.Fatalf("batch=0 err=%v, want ErrBadInput", err)
	}
	if _, err := store.ReapExpiredReservations(ctx, "{bad}", 5, wantPin); !errors.Is(err, ErrKey) {
		t.Fatalf("bad budgetID err=%v, want ErrKey", err)
	}
	if _, err := store.ReapExpiredReservations(ctx, "b-spy", 5, Pin{Local: 2, Timeout: time.Second}); !errors.Is(err, ErrPinConfig) {
		t.Fatalf("bad pin err=%v, want ErrPinConfig", err)
	}
	if spy.rangeCalls != 0 || spy.runCalls != 0 {
		t.Fatalf("calls after bad pin range=%d run=%d, want 0/0", spy.rangeCalls, spy.runCalls)
	}
	if _, err := store.ReapExpiredReservations(ctx, "b-spy", 5, wantPin); !errors.Is(err, errRangeBoom) {
		t.Fatalf("range err=%v, want %v", err, errRangeBoom)
	}
	if spy.runCalls != 0 {
		t.Fatalf("Run calls=%d after RangeByScore error, want 0", spy.runCalls)
	}
	errRunBoom := errors.New("run boom")
	spy.rangeErr = nil
	spy.rangeRes = []string{"r1"}
	spy.runErr = errRunBoom
	if _, err := store.ReapExpiredReservations(ctx, "b-spy", 5, wantPin); !errors.Is(err, errRunBoom) {
		t.Fatalf("run err=%v, want %v", err, errRunBoom)
	}
}

type reapCmdCounters struct {
	zrangeByScore atomic.Int64
	evalSHA       atomic.Int64
	waitAOF       atomic.Int64
}

func (c *reapCmdCounters) reset() {
	c.zrangeByScore.Store(0)
	c.evalSHA.Store(0)
	c.waitAOF.Store(0)
}

func (c *reapCmdCounters) record(args []string) {
	if len(args) == 0 {
		return
	}
	switch strings.ToUpper(args[0]) {
	case "ZRANGE", "ZRANGEBYSCORE":
		c.zrangeByScore.Add(1)
	case "EVALSHA":
		c.evalSHA.Add(1)
	case "WAITAOF":
		c.waitAOF.Add(1)
	}
}

func TestReapExpiredReservationsIdleSkipsWaitAOF(t *testing.T) {
	env := newEnv(t, nil)
	ctx := t.Context()
	pin := Pin{Local: 1, Timeout: time.Second}

	var counters reapCmdCounters
	env.fake.Mu.Lock()
	env.fake.WaitAOF = func(local, replicas int, _ int64) []int64 {
		return []int64{int64(local), int64(replicas)}
	}
	env.fake.OnCommand = counters.record
	env.fake.Mu.Unlock()

	env.seedBudget(t, "b-idle", 100)
	counters.reset()

	n, err := env.store.ReapExpiredReservations(ctx, "b-idle", 10, pin)
	if err != nil || n != 0 {
		t.Fatalf("empty idle reap=(%d, %v), want (0, nil)", n, err)
	}
	if counters.zrangeByScore.Load() != 1 || counters.evalSHA.Load() != 0 || counters.waitAOF.Load() != 0 {
		t.Fatalf("empty idle cmds zrange=%d evalsha=%d waitaof=%d, want 1/0/0",
			counters.zrangeByScore.Load(), counters.evalSHA.Load(), counters.waitAOF.Load())
	}

	if _, _, err := env.reserveWithTTL(ctx, "b-idle", "r1", 25, 10*time.Second); err != nil {
		t.Fatal(err)
	}
	counters.reset()

	n, err = env.store.ReapExpiredReservations(ctx, "b-idle", 10, pin)
	if err != nil || n != 0 {
		t.Fatalf("unexpired idle reap=(%d, %v), want (0, nil)", n, err)
	}
	if counters.zrangeByScore.Load() != 1 || counters.evalSHA.Load() != 0 || counters.waitAOF.Load() != 0 {
		t.Fatalf("unexpired idle cmds zrange=%d evalsha=%d waitaof=%d, want 1/0/0",
			counters.zrangeByScore.Load(), counters.evalSHA.Load(), counters.waitAOF.Load())
	}

	env.clock.Advance(11 * time.Second)
	counters.reset()

	n, err = env.store.ReapExpiredReservations(ctx, "b-idle", 10, pin)
	if err != nil || n != 1 {
		t.Fatalf("expired reap=(%d, %v), want (1, nil)", n, err)
	}
	if counters.zrangeByScore.Load() != 1 || counters.evalSHA.Load() != 1 || counters.waitAOF.Load() != 1 {
		t.Fatalf("expired cmds zrange=%d evalsha=%d waitaof=%d, want 1/1/1",
			counters.zrangeByScore.Load(), counters.evalSHA.Load(), counters.waitAOF.Load())
	}
	budKey, _ := BudgetKey("b-idle")
	if got := env.hashField(t, budKey, "reserved"); got != "0" {
		t.Fatalf("reserved=%q, want 0", got)
	}

	// Sweep 20 idle budgets to verify zero EVALSHA / WAITAOF across a reaper pass.
	budgetIDs := make([]string, 20)
	for i := range budgetIDs {
		budgetIDs[i] = fmt.Sprintf("b-sweep-%d", i)
		env.seedBudget(t, budgetIDs[i], 100)
	}
	counters.reset()
	for _, bid := range budgetIDs {
		released, err := env.store.ReapExpiredReservations(ctx, bid, 10, pin)
		if err != nil || released != 0 {
			t.Fatalf("sweep(%s)=(%d, %v), want (0, nil)", bid, released, err)
		}
	}
	t.Logf("20-budget idle sweep: zrangebyscore=%d evalsha=%d waitaof=%d",
		counters.zrangeByScore.Load(), counters.evalSHA.Load(), counters.waitAOF.Load())
	if counters.zrangeByScore.Load() != 20 || counters.evalSHA.Load() != 0 || counters.waitAOF.Load() != 0 {
		t.Fatalf("20-budget idle sweep cmds zrange=%d evalsha=%d waitaof=%d, want 20/0/0",
			counters.zrangeByScore.Load(), counters.evalSHA.Load(), counters.waitAOF.Load())
	}
}

func BenchmarkReapExpiredReservationsIdle(b *testing.B) {
	fake := newFakeServerTB(b)
	client := redis.NewClient(&redis.Options{Addr: fake.Addr})
	b.Cleanup(func() { _ = client.Close() })

	var counters reapCmdCounters
	fake.Mu.Lock()
	fake.WaitAOF = func(local, replicas int, _ int64) []int64 {
		return []int64{int64(local), int64(replicas)}
	}
	fake.OnCommand = counters.record
	fake.Mu.Unlock()

	store, err := NewStore(NewStandalonePin(client), newTestClock())
	if err != nil {
		b.Fatal(err)
	}
	const idleBudgets = 20
	budgetIDs := make([]string, idleBudgets)
	for i := range budgetIDs {
		budgetIDs[i] = fmt.Sprintf("bench-bud-%d", i)
	}
	ctx := b.Context()
	pin := Pin{Local: 1, Timeout: time.Second}

	counters.reset()
	b.ResetTimer()
	for range b.N {
		for _, bid := range budgetIDs {
			if _, err := store.ReapExpiredReservations(ctx, bid, 50, pin); err != nil {
				b.Fatal(err)
			}
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(counters.zrangeByScore.Load())/float64(b.N), "zrangebyscore/op")
	b.ReportMetric(float64(counters.evalSHA.Load())/float64(b.N), "evalsha/op")
	b.ReportMetric(float64(counters.waitAOF.Load())/float64(b.N), "waitaof/op")
}
