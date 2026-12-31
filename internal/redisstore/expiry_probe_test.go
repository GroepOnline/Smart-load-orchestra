package redisstore

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

type pipelineCountHook struct {
	singleCmds atomic.Int64
	pipelines  atomic.Int64
}

func (h *pipelineCountHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *pipelineCountHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if strings.EqualFold(cmd.Name(), "zrangebyscore") || strings.EqualFold(cmd.Name(), "zrange") {
			h.singleCmds.Add(1)
		}
		return next(ctx, cmd)
	}
}

func (h *pipelineCountHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		for _, cmd := range cmds {
			if strings.EqualFold(cmd.Name(), "zrangebyscore") || strings.EqualFold(cmd.Name(), "zrange") {
				h.pipelines.Add(1)
				break
			}
		}
		return next(ctx, cmds)
	}
}

type customRangeOnlyPin struct {
	runCalls   atomic.Int64
	rangeCalls atomic.Int64
	results    map[string][]string
	errs       map[string]error
}

func (p *customRangeOnlyPin) Run(context.Context, *Script, []string, []any, Pin) (any, error) {
	p.runCalls.Add(1)
	return int64(0), nil
}

func (p *customRangeOnlyPin) RangeByScore(_ context.Context, key string, _ int64, _ int) ([]string, error) {
	p.rangeCalls.Add(1)
	if err, ok := p.errs[key]; ok {
		return nil, err
	}
	return p.results[key], nil
}

type mapMasterResolver struct {
	byKey map[string]*redis.Client
	errs  map[string]error
}

func (r *mapMasterResolver) MasterForKey(_ context.Context, key string) (*redis.Client, error) {
	if err, ok := r.errs[key]; ok {
		return nil, err
	}
	if c, ok := r.byKey[key]; ok {
		return c, nil
	}
	return nil, errors.New("unknown key")
}

func TestStandalonePinBatchHasExpiredMembers(t *testing.T) {
	ctx := t.Context()

	t.Run("empty and nil client contracts", func(t *testing.T) {
		var nilPin *StandalonePin
		if exp, errs := nilPin.BatchHasExpiredMembers(ctx, nil, 100); exp != nil || errs != nil {
			t.Fatalf("empty keys: got (%v, %v), want (nil, nil)", exp, errs)
		}
		exp, errs := nilPin.BatchHasExpiredMembers(ctx, []string{"k1", "k2"}, 100)
		if len(exp) != 2 || len(errs) != 2 {
			t.Fatalf("nil client lengths=(%d,%d), want (2,2)", len(exp), len(errs))
		}
		for i, err := range errs {
			if !errors.Is(err, ErrPinConfig) {
				t.Fatalf("errs[%d]=%v, want ErrPinConfig", i, err)
			}
		}
	})

	t.Run("single pipeline batch and per-key error isolation", func(t *testing.T) {
		srv := newFakeServer(t)
		client := newClient(t, srv.Addr)
		hook := &pipelineCountHook{}
		client.AddHook(hook)
		pin := NewStandalonePin(client)

		kIdle, _ := BudgetReservationExpiryKey("b-idle")
		kExpired, _ := BudgetReservationExpiryKey("b-exp")
		kFail, _ := BudgetReservationExpiryKey("b-fail")
		kExpired2, _ := BudgetReservationExpiryKey("b-exp2")

		srv.Mu.Lock()
		srv.ZSet(kIdle)["r1"] = 200
		srv.ZSet(kExpired)["r2"] = 90
		srv.ZSet(kExpired2)["r3"] = 100
		srv.CommandError = func(args []string) *replyError {
			if strings.EqualFold(args[0], "ZRANGEBYSCORE") && len(args) > 1 && args[1] == kFail {
				return errReply("ERR simulated key failure")
			}
			return nil
		}
		srv.Mu.Unlock()

		got, errs := pin.BatchHasExpiredMembers(ctx, []string{kIdle, kExpired, kFail, kExpired2}, 100)
		if hook.pipelines.Load() != 1 {
			t.Fatalf("pipelines=%d, want 1", hook.pipelines.Load())
		}
		if hook.singleCmds.Load() != 0 {
			t.Fatalf("singleCmds=%d, want 0", hook.singleCmds.Load())
		}
		if !slices.Equal(got, []bool{false, true, false, true}) {
			t.Fatalf("expired=%v, want [false true false true]", got)
		}
		if errs[0] != nil || errs[1] != nil || errs[3] != nil {
			t.Fatalf("unexpected errors on healthy keys: %v", errs)
		}
		if errs[2] == nil || !strings.Contains(errs[2].Error(), "simulated key failure") {
			t.Fatalf("errs[2]=%v, want simulated key failure", errs[2])
		}
	})
}

func TestClusterPinBatchHasExpiredMembers(t *testing.T) {
	ctx := t.Context()

	t.Run("nil cluster pin", func(t *testing.T) {
		var nilPin *ClusterPin
		exp, errs := nilPin.BatchHasExpiredMembers(ctx, []string{"k1"}, 100)
		if len(exp) != 1 || len(errs) != 1 || !errors.Is(errs[0], ErrPinConfig) {
			t.Fatalf("got (%v, %v), want ErrPinConfig", exp, errs)
		}
	})

	t.Run("multi-shard cluster isolates single-shard failure", func(t *testing.T) {
		shard1 := newFakeServer(t)
		shard2 := newFakeServer(t)

		// Find two budget keys landing on shard 1 (slots 0..8191) and two on shard 2 (8192..16383).
		var s1Keys, s2Keys []string
		for i := 0; len(s1Keys) < 2 || len(s2Keys) < 2; i++ {
			k, err := BudgetReservationExpiryKey(fmt.Sprintf("bud-%d", i))
			if err != nil {
				t.Fatal(err)
			}
			if Slot(k) <= 8191 && len(s1Keys) < 2 {
				s1Keys = append(s1Keys, k)
			} else if Slot(k) > 8191 && len(s2Keys) < 2 {
				s2Keys = append(s2Keys, k)
			}
		}

		// Shard 1 fails ZRANGEBYSCORE; shard 2 has one expired and one idle key.
		shard1.Mu.Lock()
		shard1.CommandError = func(args []string) *replyError {
			if strings.EqualFold(args[0], "ZRANGEBYSCORE") {
				return errReply("ERR shard1 unavailable")
			}
			return nil
		}
		shard1.Mu.Unlock()

		var s2Cmds atomic.Int64
		shard2.Mu.Lock()
		shard2.ZSet(s2Keys[0])["r-exp"] = 50
		shard2.ZSet(s2Keys[1])["r-live"] = 500
		shard2.OnCommand = func(args []string) {
			if strings.EqualFold(args[0], "ZRANGEBYSCORE") {
				s2Cmds.Add(1)
			}
		}
		shard2.Mu.Unlock()

		cluster := redis.NewClusterClient(&redis.ClusterOptions{
			Addrs:        []string{shard1.Addr, shard2.Addr},
			MaxRedirects: 1,
			ClusterSlots: func(context.Context) ([]redis.ClusterSlot, error) {
				return []redis.ClusterSlot{
					{Start: 0, End: 8191, Nodes: []redis.ClusterNode{{ID: "n1", Addr: shard1.Addr}}},
					{Start: 8192, End: 16383, Nodes: []redis.ClusterNode{{ID: "n2", Addr: shard2.Addr}}},
				}, nil
			},
		})
		t.Cleanup(func() { _ = cluster.Close() })

		pin := NewClusterPin(cluster)
		keys := []string{s1Keys[0], s2Keys[0], s1Keys[1], s2Keys[1]}
		got, errs := pin.BatchHasExpiredMembers(ctx, keys, 100)

		if errs[0] == nil || !strings.Contains(errs[0].Error(), "shard1 unavailable") {
			t.Fatalf("errs[0]=%v, want shard1 unavailable", errs[0])
		}
		if errs[2] == nil || !strings.Contains(errs[2].Error(), "shard1 unavailable") {
			t.Fatalf("errs[2]=%v, want shard1 unavailable", errs[2])
		}
		if errs[1] != nil || errs[3] != nil {
			t.Fatalf("unexpected shard2 errors: errs[1]=%v errs[3]=%v", errs[1], errs[3])
		}
		if !got[1] || got[3] {
			t.Fatalf("shard2 expired=(%v,%v), want (true,false)", got[1], got[3])
		}
		if s2Cmds.Load() != 2 {
			t.Fatalf("shard2 ZRANGEBYSCORE count=%d, want 2", s2Cmds.Load())
		}
	})

	t.Run("resolver-only groups by master and isolates resolver errors", func(t *testing.T) {
		srv1 := newFakeServer(t)
		srv2 := newFakeServer(t)
		c1 := newClient(t, srv1.Addr)
		c2 := newClient(t, srv2.Addr)
		h1 := &pipelineCountHook{}
		h2 := &pipelineCountHook{}
		c1.AddHook(h1)
		c2.AddHook(h2)

		k1, _ := BudgetReservationExpiryKey("r-1")
		k2, _ := BudgetReservationExpiryKey("r-2")
		k3, _ := BudgetReservationExpiryKey("r-3")
		kBad, _ := BudgetReservationExpiryKey("r-bad")

		srv1.Mu.Lock()
		srv1.ZSet(k1)["a"] = 50
		srv1.ZSet(k2)["b"] = 200
		srv1.Mu.Unlock()
		srv2.Mu.Lock()
		srv2.ZSet(k3)["c"] = 100
		srv2.Mu.Unlock()

		pin := &ClusterPin{
			resolver: &mapMasterResolver{
				byKey: map[string]*redis.Client{k1: c1, k2: c1, k3: c2},
				errs:  map[string]error{kBad: errors.New("slot unowned")},
			},
		}
		got, errs := pin.BatchHasExpiredMembers(ctx, []string{k1, kBad, k2, k3}, 100)
		if h1.pipelines.Load() != 1 || h2.pipelines.Load() != 1 {
			t.Fatalf("pipelines=(%d,%d), want (1,1)", h1.pipelines.Load(), h2.pipelines.Load())
		}
		if !slices.Equal(got, []bool{true, false, false, true}) {
			t.Fatalf("expired=%v, want [true false false true]", got)
		}
		if errs[1] == nil || !strings.Contains(errs[1].Error(), "slot unowned") {
			t.Fatalf("errs[1]=%v, want slot unowned", errs[1])
		}
		if errs[0] != nil || errs[2] != nil || errs[3] != nil {
			t.Fatalf("unexpected healthy errors: %v", errs)
		}
	})
}

func TestStoreFilterBudgetsWithExpiredReservations(t *testing.T) {
	ctx := t.Context()

	t.Run("pipelined standalone pin isolates invalid and failing budgets", func(t *testing.T) {
		env := newEnv(t, nil)
		now := env.clock.Now().UnixMilli()
		kExp, _ := BudgetReservationExpiryKey("b-exp")
		kIdle, _ := BudgetReservationExpiryKey("b-idle")
		kErr, _ := BudgetReservationExpiryKey("b-err")

		env.fake.Mu.Lock()
		env.fake.ZSet(kExp)["r1"] = now - 10
		env.fake.ZSet(kIdle)["r2"] = now + 10_000
		env.fake.CommandError = func(args []string) *replyError {
			if strings.EqualFold(args[0], "ZRANGEBYSCORE") && len(args) > 1 && args[1] == kErr {
				return errReply("ERR probe boom")
			}
			return nil
		}
		env.fake.Mu.Unlock()

		expired, err := env.store.FilterBudgetsWithExpiredReservations(ctx, []string{"", "b-idle", "b-err", "b-exp", "bad{id}"})
		if !slices.Equal(expired, []string{"b-exp"}) {
			t.Fatalf("expired=%v, want [b-exp]", expired)
		}
		if err == nil {
			t.Fatal("expected joined probe error")
		}
		if !errors.Is(err, ErrKey) {
			t.Fatalf("err=%v, want wrapped ErrKey", err)
		}
		if !strings.Contains(err.Error(), "b-err") || !strings.Contains(err.Error(), "probe boom") {
			t.Fatalf("err=%q, want b-err probe boom", err.Error())
		}
	})

	t.Run("fallback to RangeByScore for custom DurabilityPin", func(t *testing.T) {
		k1, _ := BudgetReservationExpiryKey("b1")
		k2, _ := BudgetReservationExpiryKey("b2")
		k3, _ := BudgetReservationExpiryKey("b3")
		errProbeFail := errors.New("custom pin read failed")
		pin := &customRangeOnlyPin{
			results: map[string][]string{
				k1: {"r1"},
				k2: {},
			},
			errs: map[string]error{
				k3: errProbeFail,
			},
		}
		store, err := NewStore(pin, newTestClock())
		if err != nil {
			t.Fatal(err)
		}

		expired, err := store.FilterBudgetsWithExpiredReservations(ctx, []string{"b1", "b2", "b3", ""})
		if !slices.Equal(expired, []string{"b1"}) {
			t.Fatalf("expired=%v, want [b1]", expired)
		}
		if pin.rangeCalls.Load() != 3 {
			t.Fatalf("rangeCalls=%d, want 3", pin.rangeCalls.Load())
		}
		if !errors.Is(err, errProbeFail) || !errors.Is(err, ErrKey) {
			t.Fatalf("err=%v, want both errProbeFail and ErrKey", err)
		}
	})

	t.Run("empty and all-invalid inputs do not touch pin", func(t *testing.T) {
		pin := &customRangeOnlyPin{}
		store, err := NewStore(pin, newTestClock())
		if err != nil {
			t.Fatal(err)
		}
		if exp, err := store.FilterBudgetsWithExpiredReservations(ctx, nil); err != nil || len(exp) != 0 {
			t.Fatalf("empty: got (%v, %v), want ([], nil)", exp, err)
		}
		if exp, err := store.FilterBudgetsWithExpiredReservations(ctx, []string{""}); !errors.Is(err, ErrKey) || len(exp) != 0 {
			t.Fatalf("invalid: got (%v, %v), want ([], ErrKey)", exp, err)
		}
		if pin.rangeCalls.Load() != 0 {
			t.Fatalf("rangeCalls=%d, want 0", pin.rangeCalls.Load())
		}
	})
}

func TestReapExpiredReservationsShortCircuitsWhenIdle(t *testing.T) {
	ctx := t.Context()
	env := newEnv(t, nil)
	env.seedBudget(t, "b1", 100)
	if _, _, err := env.reserveWithTTL(ctx, "b1", "r1", 25, 10*time.Second); err != nil {
		t.Fatal(err)
	}

	var evals, waitAOFs atomic.Int64
	env.fake.Mu.Lock()
	env.fake.WaitAOF = func(local, replicas int, _ int64) []int64 {
		return []int64{int64(local), int64(replicas)}
	}
	env.fake.OnCommand = func(args []string) {
		switch strings.ToUpper(args[0]) {
		case "EVALSHA", "EVAL":
			evals.Add(1)
		case "WAITAOF":
			waitAOFs.Add(1)
		}
	}
	env.fake.Mu.Unlock()

	writePin := Pin{Local: 1, Timeout: time.Second}
	n, err := env.store.ReapExpiredReservations(ctx, "b1", 10, writePin)
	if err != nil || n != 0 {
		t.Fatalf("idle reap=(%d, %v), want (0, nil)", n, err)
	}
	if evals.Load() != 0 || waitAOFs.Load() != 0 {
		t.Fatalf("idle reap commands evals=%d waitAOFs=%d, want 0/0", evals.Load(), waitAOFs.Load())
	}

	env.clock.Advance(11 * time.Second)
	n, err = env.store.ReapExpiredReservations(ctx, "b1", 10, writePin)
	if err != nil || n != 1 {
		t.Fatalf("expired reap=(%d, %v), want (1, nil)", n, err)
	}
	if evals.Load() != 1 || waitAOFs.Load() != 1 {
		t.Fatalf("expired reap commands evals=%d waitAOFs=%d, want 1/1", evals.Load(), waitAOFs.Load())
	}
}

func BenchmarkBudgetExpiryProbe(b *testing.B) {
	ctx := b.Context()
	for _, count := range []int{10, 50, 200} {
		srv := newFakeServerTB(b)
		client := redis.NewClient(&redis.Options{
			Addr: srv.Addr,
			Dialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
				return (&net.Dialer{Timeout: time.Second}).DialContext(ctx, network, addr)
			},
		})
		b.Cleanup(func() { _ = client.Close() })

		clock := newTestClock()
		pin := NewStandalonePin(client)
		store, err := NewStore(pin, clock)
		if err != nil {
			b.Fatal(err)
		}
		ids := make([]string, count)
		keys := make([]string, count)
		future := clock.Now().Add(time.Hour).UnixMilli()
		srv.Mu.Lock()
		for i := range count {
			id := fmt.Sprintf("bench-bud-%04d", i)
			ids[i] = id
			k, err := BudgetReservationExpiryKey(id)
			if err != nil {
				srv.Mu.Unlock()
				b.Fatal(err)
			}
			keys[i] = k
			srv.ZSet(k)["r-active"] = future
		}
		srv.Mu.Unlock()

		b.Run(fmt.Sprintf("serial_N=%d", count), func(b *testing.B) {
			now := clock.Now().UnixMilli()
			b.ResetTimer()
			for b.Loop() {
				for _, k := range keys {
					if _, err := pin.RangeByScore(ctx, k, now, 1); err != nil {
						b.Fatal(err)
					}
				}
			}
		})

		b.Run(fmt.Sprintf("pipelined_N=%d", count), func(b *testing.B) {
			b.ResetTimer()
			for b.Loop() {
				if _, err := store.FilterBudgetsWithExpiredReservations(ctx, ids); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
