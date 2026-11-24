package redisstore

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestStandalonePinNOSCRIPTReload(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	env.seedSystem(t, "p1", "s1", "online")
	env.seedAttempt(t, "p1", "a1", "offered", "cd")

	if _, _, err := env.store.ClaimAttempt(ctx, "p1", "s1", "a1", time.Second, Pin{}); err != nil {
		t.Fatal(err)
	}
	env.fake.mu.Lock()
	before := env.fake.loads[ClaimAttempt.SHA]
	env.fake.mu.Unlock()

	// SCRIPT FLUSH wipes the script cache; the pin must reload and retry once.
	client := newClient(t, env.fake.addr)
	if err := client.ScriptFlush(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	env.seedAttempt(t, "p1", "a2", "offered", "cd")
	if _, _, err := env.store.ClaimAttempt(ctx, "p1", "s1", "a2", time.Second, Pin{}); err != nil {
		t.Fatalf("claim after flush: %v", err)
	}
	env.fake.mu.Lock()
	after := env.fake.loads[ClaimAttempt.SHA]
	env.fake.mu.Unlock()
	if after != before+1 {
		t.Fatalf("script loads=%d, want %d (one reload)", after, before+1)
	}
}

func TestStandalonePinNOSCRIPTPropagates(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	env.seedSystem(t, "p1", "s1", "online")
	env.seedAttempt(t, "p1", "a1", "offered", "cd")

	env.fake.mu.Lock()
	env.fake.dropLoads = true
	for sha := range env.fake.scripts {
		delete(env.fake.scripts, sha)
	}
	env.fake.mu.Unlock()

	_, _, err := env.store.ClaimAttempt(ctx, "p1", "s1", "a1", time.Second, Pin{})
	if err == nil || !strings.Contains(err.Error(), "NOSCRIPT") {
		t.Fatalf("err=%v, want NOSCRIPT", err)
	}
}

func TestStandalonePinWaitAOF(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	env.seedSystem(t, "p1", "s1", "online")
	env.seedAttempt(t, "p1", "a1", "offered", "cd")

	t.Run("acked", func(t *testing.T) {
		env.fake.mu.Lock()
		env.fake.waitAOF = func(local, replicas int, timeout int64) []int64 {
			return []int64{int64(local), int64(replicas)}
		}
		env.fake.mu.Unlock()
		_, _, err := env.store.ClaimAttempt(ctx, "p1", "s1", "a1", time.Second,
			Pin{Local: 1, Replicas: 0, Timeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
	})

	t.Run("shortfall", func(t *testing.T) {
		env.fake.mu.Lock()
		env.fake.waitAOF = func(_, _ int, _ int64) []int64 { return []int64{0, 0} }
		env.fake.mu.Unlock()
		env.seedAttempt(t, "p1", "a2", "offered", "cd")
		_, _, err := env.store.ClaimAttempt(ctx, "p1", "s1", "a2", time.Second,
			Pin{Local: 1, Timeout: time.Second})
		if !errors.Is(err, ErrDurabilityNotMet) {
			t.Fatalf("err=%v, want ErrDurabilityNotMet", err)
		}
	})

	t.Run("error", func(t *testing.T) {
		env.fake.mu.Lock()
		env.fake.failWaitAOF = true
		env.fake.waitAOF = nil
		env.fake.mu.Unlock()
		env.seedAttempt(t, "p1", "a3", "offered", "cd")
		_, _, err := env.store.ClaimAttempt(ctx, "p1", "s1", "a3", time.Second,
			Pin{Local: 1, Timeout: time.Second})
		if err == nil || !strings.Contains(err.Error(), "WAITAOF") {
			t.Fatalf("err=%v, want WAITAOF failure", err)
		}
	})
}

func TestPinValidation(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	for _, pin := range []Pin{
		{Local: -1, Timeout: time.Second},
		{Replicas: -1, Timeout: time.Second},
		{Local: 1},
		{Replicas: 2},
	} {
		_, _, err := env.store.ClaimAttempt(ctx, "p1", "s1", "a1", time.Second, pin)
		if !errors.Is(err, ErrPinConfig) {
			t.Fatalf("pin=%+v err=%v, want ErrPinConfig", pin, err)
		}
	}
}

// WAITAOF numlocal above 1 can never be acknowledged, so such a pin must be
// rejected before the script mutates anything on the server.
func TestPinRejectsUnmeetableLocalBeforeWrite(t *testing.T) {
	ctx := context.Background()
	pin := Pin{Local: 2, Timeout: time.Second}

	t.Run("standalone", func(t *testing.T) {
		env := newEnv(t, nil)
		env.seedSystem(t, "p1", "s1", "online")
		env.seedAttempt(t, "p1", "a1", "offered", "cd")
		writes := 0
		env.fake.mu.Lock()
		env.fake.onCommand = func(args []string) {
			switch strings.ToUpper(args[0]) {
			case "EVALSHA", "EVAL", "WAITAOF":
				writes++
			}
		}
		env.fake.mu.Unlock()
		_, _, err := env.store.ClaimAttempt(ctx, "p1", "s1", "a1", time.Second, pin)
		if !errors.Is(err, ErrPinConfig) {
			t.Fatalf("err=%v, want ErrPinConfig", err)
		}
		env.fake.mu.Lock()
		n := writes
		env.fake.mu.Unlock()
		if n != 0 {
			t.Fatalf("%d script/WAITAOF commands reached the server", n)
		}
		if state, _ := env.attemptField(t, "p1", "a1", "state"); state != "offered" {
			t.Fatalf("state=%q, want offered", state)
		}
	})

	t.Run("cluster", func(t *testing.T) {
		r := &countingResolver{}
		key, _ := PoolCtrKey("p1")
		if _, err := (&ClusterPin{resolver: r}).Run(ctx, ClaimAttempt, []string{key}, nil, pin); !errors.Is(err, ErrPinConfig) {
			t.Fatalf("err=%v, want ErrPinConfig", err)
		}
		if r.calls != 0 {
			t.Fatalf("MasterForKey called %d times before pin validation", r.calls)
		}
	})
}

func TestClusterPin(t *testing.T) {
	f := newFakeServer(t)
	ctx := context.Background()
	cluster := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs: []string{f.addr},
		ClusterSlots: func(context.Context) ([]redis.ClusterSlot, error) {
			return []redis.ClusterSlot{{
				Start: 0, End: 16383,
				Nodes: []redis.ClusterNode{{ID: "n1", Addr: f.addr}},
			}}, nil
		},
	})
	t.Cleanup(func() { _ = cluster.Close() })

	clock := newTestClock()
	store, err := NewStore(NewClusterPin(cluster), clock)
	if err != nil {
		t.Fatal(err)
	}
	env := &env{fake: f, store: store, clock: clock}
	env.seedSystem(t, "p1", "s1", "online")
	env.seedAttempt(t, "p1", "a1", "offered", "cd")

	fence, _, err := env.store.ClaimAttempt(ctx, "p1", "s1", "a1", time.Second, Pin{Local: 1, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if fence != 1 {
		t.Fatalf("fence=%d, want 1", fence)
	}
}

func TestClusterPinResolverError(t *testing.T) {
	pin := &ClusterPin{resolver: stubResolver{err: errors.New("no slots")}}
	_, err := pin.Run(context.Background(), ClaimAttempt, []string{"{p}:k"}, nil, Pin{})
	if err == nil || !strings.Contains(err.Error(), "resolve master") {
		t.Fatalf("err=%v", err)
	}
}

func TestPinsRejectMixedSlots(t *testing.T) {
	ctx := context.Background()
	a, _ := PoolCtrKey("p1")
	b, _ := PoolCtrKey("p2")
	if SameSlot(a, b) {
		t.Fatal("fixture keys share a slot")
	}

	t.Run("standalone", func(t *testing.T) {
		env := newEnv(t, nil)
		evals := 0
		env.fake.mu.Lock()
		env.fake.onCommand = func(args []string) {
			if strings.EqualFold(args[0], "EVALSHA") || strings.EqualFold(args[0], "EVAL") {
				evals++
			}
		}
		env.fake.mu.Unlock()
		_, err := env.store.pin.Run(ctx, ReapExpiredLeases, []string{a, b}, []any{int64(1)}, Pin{})
		if !errors.Is(err, ErrKey) {
			t.Fatalf("err=%v, want ErrKey", err)
		}
		env.fake.mu.Lock()
		defer env.fake.mu.Unlock()
		if evals != 0 {
			t.Fatalf("script reached the server %d times", evals)
		}
	})

	t.Run("cluster", func(t *testing.T) {
		r := &countingResolver{}
		pin := &ClusterPin{resolver: r}
		_, err := pin.Run(ctx, ClaimAttempt, []string{a, b}, nil, Pin{})
		if !errors.Is(err, ErrKey) {
			t.Fatalf("err=%v, want ErrKey", err)
		}
		if r.calls != 0 {
			t.Fatalf("MasterForKey called %d times before slot preflight", r.calls)
		}
	})
}

func TestRangeByScoreContracts(t *testing.T) {
	ctx := context.Background()
	env := newEnv(t, nil)
	leases, _ := PoolLeasesKey("p1")
	if _, err := env.store.pin.RangeByScore(ctx, leases, 1, 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("standalone limit 0 err=%v", err)
	}
	pin := &ClusterPin{resolver: stubResolver{err: errors.New("no slots")}}
	if _, err := pin.RangeByScore(ctx, leases, 1, 1); err == nil || !strings.Contains(err.Error(), "resolve master") {
		t.Fatalf("cluster resolver err=%v", err)
	}
	env.fake.mu.Lock()
	env.fake.zset(leases)["a"] = 5
	env.fake.zset(leases)["b"] = 7
	env.fake.zset(leases)["c"] = 9
	env.fake.mu.Unlock()
	got, err := env.store.pin.RangeByScore(ctx, leases, 8, 1)
	if err != nil || len(got) != 1 || got[0] != "a" {
		t.Fatalf("range=%v err=%v, want [a]", got, err)
	}
	got, err = env.store.pin.RangeByScore(ctx, leases, 8, 10)
	if err != nil || len(got) != 2 || got[1] != "b" {
		t.Fatalf("range=%v err=%v, want [a b]", got, err)
	}
}

type countingResolver struct{ calls int }

func (r *countingResolver) MasterForKey(context.Context, string) (*redis.Client, error) {
	r.calls++
	return nil, errors.New("unexpected resolve")
}

type stubResolver struct{ err error }

func (r stubResolver) MasterForKey(context.Context, string) (*redis.Client, error) {
	return nil, r.err
}

func TestPinNoKeys(t *testing.T) {
	env := newEnv(t, nil)
	_, err := env.store.pin.Run(context.Background(), ClaimAttempt, nil, nil, Pin{})
	if !errors.Is(err, ErrPinConfig) {
		t.Fatalf("err=%v, want ErrPinConfig", err)
	}
}
