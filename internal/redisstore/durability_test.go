package redisstore_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisfake"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func TestStandalonePinNOSCRIPTReload(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	env.seedSystem(t, "p1", "s1", "online")
	env.seedAttempt(t, "p1", "a1", "offered", "cd")

	if _, _, err := env.store.ClaimAttempt(ctx, "p1", "s1", "a1", time.Second, redisstore.Pin{}); err != nil {
		t.Fatal(err)
	}
	before := env.fake.ScriptLoadCount(redisstore.ClaimAttempt.SHA)

	// SCRIPT FLUSH wipes the script cache; the pin must reload and retry once.
	client := newClient(t, env.fake.Addr())
	if err := client.ScriptFlush(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	env.seedAttempt(t, "p1", "a2", "offered", "cd")
	if _, _, err := env.store.ClaimAttempt(ctx, "p1", "s1", "a2", time.Second, redisstore.Pin{}); err != nil {
		t.Fatalf("claim after flush: %v", err)
	}
	after := env.fake.ScriptLoadCount(redisstore.ClaimAttempt.SHA)
	if after != before+1 {
		t.Fatalf("script loads=%d, want %d (one reload)", after, before+1)
	}
}

func TestStandalonePinNOSCRIPTPropagates(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	env.seedSystem(t, "p1", "s1", "online")
	env.seedAttempt(t, "p1", "a1", "offered", "cd")

	env.fake.SetDropLoads(true)
	env.fake.FlushScripts()

	_, _, err := env.store.ClaimAttempt(ctx, "p1", "s1", "a1", time.Second, redisstore.Pin{})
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
		env.fake.SetWaitAOF(func(local, replicas int, timeout int64) []int64 {
			return []int64{int64(local), int64(replicas)}
		})
		_, _, err := env.store.ClaimAttempt(ctx, "p1", "s1", "a1", time.Second,
			redisstore.Pin{Local: 1, Replicas: 0, Timeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
	})

	t.Run("shortfall", func(t *testing.T) {
		env.fake.SetWaitAOF(func(_, _ int, _ int64) []int64 { return []int64{0, 0} })
		env.seedAttempt(t, "p1", "a2", "offered", "cd")
		_, _, err := env.store.ClaimAttempt(ctx, "p1", "s1", "a2", time.Second,
			redisstore.Pin{Local: 1, Timeout: time.Second})
		if !errors.Is(err, redisstore.ErrDurabilityNotMet) {
			t.Fatalf("err=%v, want ErrDurabilityNotMet", err)
		}
	})

	t.Run("error", func(t *testing.T) {
		env.fake.SetFailWaitAOF(true)
		env.fake.SetWaitAOF(nil)
		env.seedAttempt(t, "p1", "a3", "offered", "cd")
		_, _, err := env.store.ClaimAttempt(ctx, "p1", "s1", "a3", time.Second,
			redisstore.Pin{Local: 1, Timeout: time.Second})
		if err == nil || !strings.Contains(err.Error(), "WAITAOF") {
			t.Fatalf("err=%v, want WAITAOF failure", err)
		}
	})
}

func TestPinValidation(t *testing.T) {
	env := newEnv(t, nil)
	ctx := context.Background()
	for _, pin := range []redisstore.Pin{
		{Local: -1, Timeout: time.Second},
		{Replicas: -1, Timeout: time.Second},
		{Local: 1},
		{Replicas: 2},
	} {
		_, _, err := env.store.ClaimAttempt(ctx, "p1", "s1", "a1", time.Second, pin)
		if !errors.Is(err, redisstore.ErrPinConfig) {
			t.Fatalf("pin=%+v err=%v, want ErrPinConfig", pin, err)
		}
	}
}

// WAITAOF numlocal above 1 can never be acknowledged, so such a pin must be
// rejected before the script mutates anything on the server.
func TestPinRejectsUnmeetableLocalBeforeWrite(t *testing.T) {
	ctx := context.Background()
	pin := redisstore.Pin{Local: 2, Timeout: time.Second}

	t.Run("standalone", func(t *testing.T) {
		env := newEnv(t, nil)
		env.seedSystem(t, "p1", "s1", "online")
		env.seedAttempt(t, "p1", "a1", "offered", "cd")
		var writes atomic.Int64
		env.fake.SetOnCommand(func(args []string) {
			switch strings.ToUpper(args[0]) {
			case "EVALSHA", "EVAL", "WAITAOF":
				writes.Add(1)
			}
		})
		_, _, err := env.store.ClaimAttempt(ctx, "p1", "s1", "a1", time.Second, pin)
		if !errors.Is(err, redisstore.ErrPinConfig) {
			t.Fatalf("err=%v, want ErrPinConfig", err)
		}
		if n := writes.Load(); n != 0 {
			t.Fatalf("%d script/WAITAOF commands reached the server", n)
		}
		if state, _ := env.attemptField(t, "p1", "a1", "state"); state != "offered" {
			t.Fatalf("state=%q, want offered", state)
		}
	})
}

func TestClusterPin(t *testing.T) {
	f := redisfake.NewServer(t)
	ctx := context.Background()
	cluster := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs: []string{f.Addr()},
		ClusterSlots: func(context.Context) ([]redis.ClusterSlot, error) {
			return []redis.ClusterSlot{{
				Start: 0, End: 16383,
				Nodes: []redis.ClusterNode{{ID: "n1", Addr: f.Addr()}},
			}}, nil
		},
	})
	t.Cleanup(func() { _ = cluster.Close() })

	clock := newTestClock()
	pin := redisstore.NewClusterPin(cluster)
	store, err := redisstore.NewStore(pin, clock)
	if err != nil {
		t.Fatal(err)
	}
	env := &env{fake: f, pin: pin, store: store, clock: clock}
	env.seedSystem(t, "p1", "s1", "online")
	env.seedAttempt(t, "p1", "a1", "offered", "cd")

	fence, _, err := env.store.ClaimAttempt(ctx, "p1", "s1", "a1", time.Second, redisstore.Pin{Local: 1, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if fence != 1 {
		t.Fatalf("fence=%d, want 1", fence)
	}
}

func TestPinsRejectMixedSlots(t *testing.T) {
	ctx := context.Background()
	a, _ := redisstore.PoolCtrKey("p1")
	b, _ := redisstore.PoolCtrKey("p2")
	if redisstore.SameSlot(a, b) {
		t.Fatal("fixture keys share a slot")
	}

	t.Run("standalone", func(t *testing.T) {
		env := newEnv(t, nil)
		var evals atomic.Int64
		env.fake.SetOnCommand(func(args []string) {
			if strings.EqualFold(args[0], "EVALSHA") || strings.EqualFold(args[0], "EVAL") {
				evals.Add(1)
			}
		})
		_, err := env.pin.Run(ctx, redisstore.ReapExpiredLeases, []string{a, b}, []any{int64(1)}, redisstore.Pin{})
		if !errors.Is(err, redisstore.ErrKey) {
			t.Fatalf("err=%v, want ErrKey", err)
		}
		if n := evals.Load(); n != 0 {
			t.Fatalf("script reached the server %d times", n)
		}
	})
}

func TestRangeByScoreContracts(t *testing.T) {
	ctx := context.Background()
	env := newEnv(t, nil)
	leases, _ := redisstore.PoolLeasesKey("p1")
	if _, err := env.pin.RangeByScore(ctx, leases, 1, 0); !errors.Is(err, redisstore.ErrBadInput) {
		t.Fatalf("standalone limit 0 err=%v", err)
	}
	env.fake.SetZSetScore(leases, "a", 5)
	env.fake.SetZSetScore(leases, "b", 7)
	env.fake.SetZSetScore(leases, "c", 9)
	got, err := env.pin.RangeByScore(ctx, leases, 8, 1)
	if err != nil || len(got) != 1 || got[0] != "a" {
		t.Fatalf("range=%v err=%v, want [a]", got, err)
	}
	got, err = env.pin.RangeByScore(ctx, leases, 8, 10)
	if err != nil || len(got) != 2 || got[1] != "b" {
		t.Fatalf("range=%v err=%v, want [a b]", got, err)
	}
}

func TestPinNoKeys(t *testing.T) {
	env := newEnv(t, nil)
	_, err := env.pin.Run(context.Background(), redisstore.ClaimAttempt, nil, nil, redisstore.Pin{})
	if !errors.Is(err, redisstore.ErrPinConfig) {
		t.Fatalf("err=%v, want ErrPinConfig", err)
	}
}
