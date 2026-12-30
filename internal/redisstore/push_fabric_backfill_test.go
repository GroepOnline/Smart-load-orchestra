package redisstore

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestBackfillControlPlaneSecondaryIndexesAndSetPushPublisher(t *testing.T) {
	env := newControlTestEnv(t, 4)
	ctx := t.Context()

	memPush := NewMemoryPushFabric(8)
	env.entities.SetPushPublisher(memPush)
	if env.entities.push.Get() != memPush {
		t.Fatal("SetPushPublisher did not install custom push publisher")
	}

	if err := env.entities.BackfillControlPlaneSecondaryIndexes(ctx, 10); err != nil {
		t.Fatalf("BackfillControlPlaneSecondaryIndexes(10): %v", err)
	}
	if err := env.entities.BackfillControlPlaneSecondaryIndexes(ctx, 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("BackfillControlPlaneSecondaryIndexes(0) err = %v, want ErrBadInput", err)
	}
}

func TestMemoryPushFabricTotalSubscriptionsAndOverflow(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	fabric := NewMemoryPushFabric(1)
	if _, err := fabric.Subscribe(ctx); !errors.Is(err, ErrBadInput) {
		t.Fatalf("Subscribe() err = %v, want ErrBadInput", err)
	}
	if err := fabric.Publish(ctx, "", "x"); !errors.Is(err, ErrBadInput) {
		t.Fatalf("Publish(empty) err = %v, want ErrBadInput", err)
	}

	sub, err := fabric.Subscribe(ctx, "{pool:p1}:ch:notify")
	if err != nil {
		t.Fatal(err)
	}
	if got := fabric.TotalSubscriptions(); got != 1 {
		t.Fatalf("TotalSubscriptions = %d, want 1", got)
	}

	// Publish two messages into buffer size 1 so deliver exercises drop-oldest overflow.
	if err := fabric.Publish(ctx, "{pool:p1}:ch:notify", "first"); err != nil {
		t.Fatal(err)
	}
	if err := fabric.Publish(ctx, "{pool:p1}:ch:notify", "second"); err != nil {
		t.Fatal(err)
	}
	msg := <-sub.Channel()
	if msg.Payload != "second" {
		t.Fatalf("overflow payload = %q, want second", msg.Payload)
	}
	if err := sub.Close(); err != nil {
		t.Fatal(err)
	}
}

type fakePubSubBackend struct {
	spublishCalls atomic.Int32
	publishCalls  atomic.Int32
	spublishErr   error
}

func (f *fakePubSubBackend) Publish(ctx context.Context, _ string, _ any) *redis.IntCmd {
	f.publishCalls.Add(1)
	return redis.NewIntResult(1, nil)
}

func (f *fakePubSubBackend) SPublish(ctx context.Context, _ string, _ any) *redis.IntCmd {
	f.spublishCalls.Add(1)
	return redis.NewIntResult(0, f.spublishErr)
}

func (f *fakePubSubBackend) Subscribe(ctx context.Context, _ ...string) *redis.PubSub  { return nil }
func (f *fakePubSubBackend) SSubscribe(ctx context.Context, _ ...string) *redis.PubSub { return nil }

func TestRedisPushFabricPublishFallbackAndCaching(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	var nilFabric *RedisPushFabric
	if err := nilFabric.Publish(ctx, "ch", "p"); !errors.Is(err, ErrPinConfig) {
		t.Fatalf("nil Publish err = %v, want ErrPinConfig", err)
	}
	if _, err := nilFabric.Subscribe(ctx, "ch"); !errors.Is(err, ErrPinConfig) {
		t.Fatalf("nil Subscribe err = %v, want ErrPinConfig", err)
	}

	backend := &fakePubSubBackend{spublishErr: errors.New("ERR unknown command 'spublish'")}
	fabric := &RedisPushFabric{backend: backend, bufSize: 4}
	if err := fabric.Publish(ctx, "", "p"); !errors.Is(err, ErrBadInput) {
		t.Fatalf("empty channel Publish err = %v, want ErrBadInput", err)
	}
	if _, err := fabric.Subscribe(ctx); !errors.Is(err, ErrBadInput) {
		t.Fatalf("empty channels Subscribe err = %v, want ErrBadInput", err)
	}

	if err := fabric.Publish(ctx, "{pool:p1}:ch:notify", "m1"); err != nil {
		t.Fatalf("first Publish: %v", err)
	}
	if err := fabric.Publish(ctx, "{pool:p1}:ch:notify", "m2"); err != nil {
		t.Fatalf("second Publish: %v", err)
	}
	if got := backend.spublishCalls.Load(); got != 1 {
		t.Fatalf("spublishCalls = %d, want 1 (cached fallback)", got)
	}
	if got := backend.publishCalls.Load(); got != 2 {
		t.Fatalf("publishCalls = %d, want 2", got)
	}
}

func startFakePubSubRESPServer(t *testing.T, ch, payload string) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go serveFakePubSubConn(conn, ch, payload)
		}
	}()
	return ln.Addr().String()
}

func serveFakePubSubConn(conn net.Conn, ch, payload string) {
	defer func() { _ = conn.Close() }()
	r := bufio.NewReader(conn)
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return
		}
		if !strings.HasPrefix(line, "*") {
			continue
		}
		var n int
		_, _ = fmt.Sscanf(strings.TrimSpace(line[1:]), "%d", &n)
		args := make([]string, 0, n)
		for range n {
			if _, err := r.ReadString('\n'); err != nil {
				return
			}
			arg, err := r.ReadString('\n')
			if err != nil {
				return
			}
			args = append(args, strings.TrimRight(arg, "\r\n"))
		}
		if len(args) == 0 {
			continue
		}
		switch strings.ToUpper(args[0]) {
		case "HELLO":
			_, _ = conn.Write([]byte("-ERR unknown command 'hello'\r\n"))
		case "CLIENT":
			_, _ = conn.Write([]byte("+OK\r\n"))
		case "SSUBSCRIBE":
			_, _ = conn.Write([]byte("-ERR unknown command 'ssubscribe'\r\n"))
		case "SUBSCRIBE":
			_, _ = fmt.Fprintf(conn, "*3\r\n$9\r\nsubscribe\r\n$%d\r\n%s\r\n:1\r\n", len(ch), ch)
			_, _ = fmt.Fprintf(conn, "*3\r\n$7\r\nmessage\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n", len(ch), ch, len(payload), payload)
			_, _ = fmt.Fprintf(conn, "*3\r\n$7\r\nmessage\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n", len(ch), ch, len(payload), payload)
		default:
			_, _ = conn.Write([]byte("+OK\r\n"))
		}
	}
}

func TestRedisPushFabricSubscribePumpAndClose(t *testing.T) {
	t.Parallel()
	const ch = "{pool:p1}:ch:notify"
	const payload = `{"type":"offer"}`
	addr := startFakePubSubRESPServer(t, ch, payload)

	client := redis.NewClient(&redis.Options{
		Addr:        addr,
		Protocol:    2,
		DialTimeout: time.Second,
		ReadTimeout: time.Second,
	})
	t.Cleanup(func() { _ = client.Close() })

	fabric := &RedisPushFabric{backend: client, bufSize: 1}
	sub, err := fabric.Subscribe(t.Context(), ch)
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	select {
	case msg := <-sub.Channel():
		if msg.Channel != ch || msg.Payload != payload {
			t.Fatalf("got %+v, want ch=%q payload=%q", msg, ch, payload)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for pumped Pub/Sub message")
	}
	if err := sub.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	select {
	case err, ok := <-sub.Err():
		if ok && err != nil {
			t.Fatalf("unexpected sub.Err() after Close: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("expected Err channel to close after Close")
	}
}
