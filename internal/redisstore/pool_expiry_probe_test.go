package redisstore

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestStoreFilterPoolsWithExpiredLeases(t *testing.T) {
	ctx := t.Context()

	t.Run("pipelined standalone pin", func(t *testing.T) {
		env := newEnv(t, nil)
		hook := &pipelineCountHook{}
		env.store.pin.(*StandalonePin).client.AddHook(hook)

		kIdle, _ := PoolLeasesKey("p-idle")
		kExp, _ := PoolLeasesKey("p-exp")
		kErr, _ := PoolLeasesKey("p-err")

		now := env.clock.Now().UnixMilli()
		env.fake.Mu.Lock()
		env.fake.ZSet(kIdle)["att-live"] = now + 60_000
		env.fake.ZSet(kExp)["att-expired"] = now - 1
		env.fake.CommandError = func(args []string) *replyError {
			if strings.EqualFold(args[0], "ZRANGEBYSCORE") && len(args) > 1 && args[1] == kErr {
				return errReply("ERR pool probe failed")
			}
			return nil
		}
		env.fake.Mu.Unlock()

		expired, err := env.store.FilterPoolsWithExpiredLeases(ctx, []string{"", "p-idle", "p-err", "p-exp", "bad{id}"})
		if !slices.Equal(expired, []string{"p-exp"}) {
			t.Fatalf("expired=%v, want [p-exp]", expired)
		}
		if hook.pipelines.Load() != 1 || hook.singleCmds.Load() != 0 {
			t.Fatalf("pipelines=%d singleCmds=%d, want 1/0", hook.pipelines.Load(), hook.singleCmds.Load())
		}
		if err == nil {
			t.Fatal("expected joined probe error, got nil")
		}
		if !strings.Contains(err.Error(), `probe pool ""`) ||
			!strings.Contains(err.Error(), `probe pool "p-err"`) ||
			!strings.Contains(err.Error(), `probe pool "bad{id}"`) {
			t.Fatalf("unexpected joined error: %v", err)
		}
		if !errors.Is(err, ErrKey) {
			t.Fatalf("expected ErrKey in joined error, got %v", err)
		}
		probeErr, ok := errors.AsType[*PoolExpiryProbeError](err)
		if !ok || probeErr == nil {
			t.Fatalf("expected *PoolExpiryProbeError in joined error, got %v", err)
		}
	})

	t.Run("fallback to RangeByScore when pin does not implement ExpiryBatchProber", func(t *testing.T) {
		k1, _ := PoolLeasesKey("p1")
		k2, _ := PoolLeasesKey("p2")
		k3, _ := PoolLeasesKey("p3")
		pin := &customRangeOnlyPin{
			results: map[string][]string{
				k1: nil,
				k2: {"att-1"},
			},
			errs: map[string]error{
				k3: errors.New("range failure"),
			},
		}
		store, err := NewStore(pin, newTestClock())
		if err != nil {
			t.Fatal(err)
		}
		expired, err := store.FilterPoolsWithExpiredLeases(ctx, []string{"p1", "p2", "p3", ""})
		if !slices.Equal(expired, []string{"p2"}) {
			t.Fatalf("expired=%v, want [p2]", expired)
		}
		if pin.rangeCalls.Load() != 3 {
			t.Fatalf("rangeCalls=%d, want 3", pin.rangeCalls.Load())
		}
		if err == nil || !strings.Contains(err.Error(), `probe pool "p3"`) || !strings.Contains(err.Error(), `probe pool ""`) {
			t.Fatalf("unexpected fallback error: %v", err)
		}
	})

	t.Run("empty and all-invalid pool ids perform zero Valkey calls", func(t *testing.T) {
		pin := &customRangeOnlyPin{}
		store, err := NewStore(pin, newTestClock())
		if err != nil {
			t.Fatal(err)
		}
		if exp, err := store.FilterPoolsWithExpiredLeases(ctx, nil); err != nil || len(exp) != 0 {
			t.Fatalf("empty: got (%v, %v), want ([], nil)", exp, err)
		}
		if exp, err := store.FilterPoolsWithExpiredLeases(ctx, []string{""}); !errors.Is(err, ErrKey) || len(exp) != 0 {
			t.Fatalf("all-invalid: got (%v, %v), want ([], ErrKey)", exp, err)
		}
		if pin.rangeCalls.Load() != 0 {
			t.Fatalf("rangeCalls=%d, want 0", pin.rangeCalls.Load())
		}
	})
}

func BenchmarkPoolLeaseExpiryProbe(b *testing.B) {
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
			id := fmt.Sprintf("bench-pool-%04d", i)
			ids[i] = id
			k, err := PoolLeasesKey(id)
			if err != nil {
				srv.Mu.Unlock()
				b.Fatal(err)
			}
			keys[i] = k
			srv.ZSet(k)["att-active"] = future
		}
		srv.Mu.Unlock()

		b.Run(fmt.Sprintf("serial_N=%d", count), func(b *testing.B) {
			now := clock.Now().UnixMilli()
			b.ReportAllocs()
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
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if _, err := store.FilterPoolsWithExpiredLeases(ctx, ids); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
