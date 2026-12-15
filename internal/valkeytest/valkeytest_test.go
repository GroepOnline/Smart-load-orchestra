package valkeytest

import (
	"bufio"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestMain(m *testing.M) {
	Main(m)
}

func TestStartAndIsolation(t *testing.T) {
	ctx := context.Background()
	s1 := Start(t)
	s2 := Start(t)

	c1 := redis.NewClient(&redis.Options{Addr: s1.Addr()})
	t.Cleanup(func() { _ = c1.Close() })
	c2 := redis.NewClient(&redis.Options{Addr: s2.Addr()})
	t.Cleanup(func() { _ = c2.Close() })

	if err := c1.Set(ctx, "k", "v1", 0).Err(); err != nil {
		t.Fatalf("set s1: %v", err)
	}
	if err := c2.Get(ctx, "k").Err(); !errors.Is(err, redis.Nil) {
		t.Fatalf("s2 saw s1 key: err=%v", err)
	}
	if got, err := s1.DirectClient().Get(ctx, "k").Result(); err != nil || got != "v1" {
		t.Fatalf("direct client got=%q err=%v", got, err)
	}
}

func TestTrackWritesAndHooks(t *testing.T) {
	ctx := context.Background()
	srv := Start(t)
	writes := srv.TrackWrites()

	c := redis.NewClient(&redis.Options{Addr: srv.Addr()})
	t.Cleanup(func() { _ = c.Close() })

	if err := c.Ping(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, "missing").Err(); !errors.Is(err, redis.Nil) {
		t.Fatalf("get missing: %v", err)
	}
	if writes.Load() != 0 {
		t.Fatalf("writes=%d after reads, want 0", writes.Load())
	}
	if err := c.HSet(ctx, "h", "f", "v").Err(); err != nil {
		t.Fatal(err)
	}
	if writes.Load() != 1 {
		t.Fatalf("writes=%d after HSET, want 1", writes.Load())
	}

	srv.SetCommandError(func(args []string) error {
		if strings.EqualFold(args[0], "GET") {
			return errors.New("ERR injected")
		}
		return nil
	})
	if err := c.Get(ctx, "h").Err(); err == nil || !strings.Contains(err.Error(), "ERR injected") {
		t.Fatalf("injected err=%v", err)
	}
	srv.SetCommandError(nil)

	srv.SetCommandReply(func(args []string) (any, bool) {
		switch strings.ToUpper(args[0]) {
		case "GET":
			return "synthetic", true
		case "MGET":
			return []any{"a", nil, int64(3)}, true
		case "LRANGE":
			return []string{"x", "y"}, true
		case "INCR":
			return 42, true
		}
		return nil, false
	})
	if got, err := c.Get(ctx, "anything").Result(); err != nil || got != "synthetic" {
		t.Fatalf("synthetic GET got=%q err=%v", got, err)
	}
	if got, err := c.MGet(ctx, "a", "b", "c").Result(); err != nil || len(got) != 3 {
		t.Fatalf("synthetic MGET got=%v err=%v", got, err)
	}
	if got, err := c.LRange(ctx, "l", 0, -1).Result(); err != nil || len(got) != 2 {
		t.Fatalf("synthetic LRANGE got=%v err=%v", got, err)
	}
	if got, err := c.Incr(ctx, "n").Result(); err != nil || got != 42 {
		t.Fatalf("synthetic INCR got=%d err=%v", got, err)
	}
	srv.SetCommandReply(nil)

	srv.SetWaitAOF(func(local, replicas int, _ int64) ([]int64, error) {
		return []int64{int64(local), int64(replicas)}, nil
	})
	if got, err := c.WaitAOF(ctx, 1, 0, time.Second).Result(); err != nil || len(got) != 2 || got[0] != 1 {
		t.Fatalf("waitaof ok got=%v err=%v", got, err)
	}
	srv.SetWaitAOF(func(_, _ int, _ int64) ([]int64, error) {
		return nil, errors.New("ERR WAITAOF injected")
	})
	if err := c.WaitAOF(ctx, 1, 0, time.Second).Err(); err == nil || !strings.Contains(err.Error(), "WAITAOF injected") {
		t.Fatalf("waitaof err=%v", err)
	}
	srv.SetWaitAOF(nil)

	sha, err := c.ScriptLoad(ctx, "return 1").Result()
	if err != nil {
		t.Fatal(err)
	}
	if srv.ScriptLoads(sha) != 1 {
		t.Fatalf("script loads=%d, want 1", srv.ScriptLoads(sha))
	}
	if err := c.ScriptFlush(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	srv.SetDropLoads(true)
	if _, err := c.ScriptLoad(ctx, "return 1").Result(); err != nil {
		t.Fatalf("dropped load err=%v", err)
	}
	if err := c.EvalSha(ctx, sha, nil).Err(); err == nil || !strings.Contains(err.Error(), "NOSCRIPT") {
		t.Fatalf("evalsha after dropped load err=%v, want NOSCRIPT", err)
	}
	srv.SetDropLoads(false)

	// Exercise array reply forwarding (HGETALL / SCAN) through the proxy.
	gotHash, err := c.HGetAll(ctx, "h").Result()
	if err != nil || gotHash["f"] != "v" {
		t.Fatalf("hgetall got=%v err=%v", gotHash, err)
	}
	keys, _, err := c.Scan(ctx, 0, "*", 10).Result()
	if err != nil || len(keys) == 0 {
		t.Fatalf("scan keys=%v err=%v", keys, err)
	}
}

func TestRESPCodecAndHelpers(t *testing.T) {
	for _, raw := range []string{
		"PING\r\n",
		"*-1\r\n",
		"*1\r\n+bad\r\n",
		"*1\r\n$-1\r\n",
		"*1\r\n$5\r\nhi",
	} {
		if _, err := readCommand(bufio.NewReader(strings.NewReader(raw))); err == nil {
			t.Fatalf("readCommand(%q) unexpectedly succeeded", raw)
		}
	}
	for _, raw := range []string{
		"!err\r\n",
		"$abc\r\n",
		"$5\r\nhi",
		"*abc\r\n",
		"*1\r\n!bad\r\n",
	} {
		if _, err := readRESPValue(bufio.NewReader(strings.NewReader(raw))); err == nil {
			t.Fatalf("readRESPValue(%q) unexpectedly succeeded", raw)
		}
	}
	if _, err := readRESPValue(bufio.NewReader(strings.NewReader("$-1\r\n"))); err != nil {
		t.Fatalf("null bulk err=%v", err)
	}
	if _, err := readRESPValue(bufio.NewReader(strings.NewReader("*2\r\n:1\r\n$2\r\nok\r\n"))); err != nil {
		t.Fatalf("array reply err=%v", err)
	}

	s := &Server{loads: map[string]int{}}
	if _, ok := s.intercept(nil); !ok {
		t.Fatal("empty command not intercepted")
	}

	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("encodeReply did not panic on unsupported type")
			}
		}()
		var b strings.Builder
		encodeReply(&b, struct{}{})
	}()

	t.Setenv("CHEF_TEST_VALKEY_BIN", "/custom/valkey-server")
	if got := findBinary(); got != "/custom/valkey-server" {
		t.Fatalf("findBinary=%q, want /custom/valkey-server", got)
	}
	if _, _, err := startSubprocess("/nonexistent/valkey-server-binary"); err == nil {
		t.Fatal("startSubprocess succeeded for missing binary")
	}
	if err := waitReady("127.0.0.1:1", 60*time.Millisecond); err == nil {
		t.Fatal("waitReady succeeded on closed port")
	}
	b := &sharedBackend{}
	if _, err := b.acquireDB(); err == nil {
		t.Fatal("acquireDB succeeded on empty pool")
	}

	sBad := &Server{upstream: "127.0.0.1:1"}
	if _, _, err := sBad.dialUpstream(); err == nil {
		t.Fatal("dialUpstream succeeded on closed port")
	}

	backendMu.Lock()
	saved := backend
	cleaned := false
	backend = &sharedBackend{cleanup: func() { cleaned = true }}
	backendMu.Unlock()
	Shutdown()
	backendMu.Lock()
	backend = saved
	backendMu.Unlock()
	if !cleaned {
		t.Fatal("Shutdown did not invoke cleanup")
	}
}
