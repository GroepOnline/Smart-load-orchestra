package pushfabric

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

type stubPubSubBackend struct {
	spublishErr error
	publishErr  error
	publishHits int
}

func (s *stubPubSubBackend) Publish(ctx context.Context, _ string, _ any) *redis.IntCmd {
	s.publishHits++
	cmd := redis.NewIntCmd(ctx)
	if s.publishErr != nil {
		cmd.SetErr(s.publishErr)
	}
	return cmd
}

func (s *stubPubSubBackend) SPublish(ctx context.Context, _ string, _ any) *redis.IntCmd {
	cmd := redis.NewIntCmd(ctx)
	if s.spublishErr != nil {
		cmd.SetErr(s.spublishErr)
	}
	return cmd
}

func (s *stubPubSubBackend) Subscribe(context.Context, ...string) *redis.PubSub  { return nil }
func (s *stubPubSubBackend) SSubscribe(context.Context, ...string) *redis.PubSub { return nil }

func TestSignalEncodeDecode(t *testing.T) {
	t.Parallel()

	force := true
	raw, err := EncodeNodePushSignal(NodePushSignal{
		Type:       "offer",
		PoolID:     "pool_1",
		SystemID:   "sys_1",
		AttemptID:  "att_1",
		DrainForce: &force,
	})
	if err != nil {
		t.Fatal(err)
	}
	gotNode, err := DecodeNodePushSignal(raw)
	if err != nil || gotNode.PoolID != "pool_1" || gotNode.DrainForce == nil || !*gotNode.DrainForce {
		t.Fatalf("DecodeNodePushSignal = (%+v, %v)", gotNode, err)
	}
	if _, err := DecodeNodePushSignal("{bad"); err == nil {
		t.Fatal("expected error decoding invalid node push signal")
	}

	logRaw, err := EncodeAttemptLogPushSignal(AttemptLogPushSignal{
		Type:      "append",
		AttemptID: "att_1",
		MaxOffset: 42,
		State:     "running",
	})
	if err != nil {
		t.Fatal(err)
	}
	gotLog, err := DecodeAttemptLogPushSignal(logRaw)
	if err != nil || gotLog.AttemptID != "att_1" || gotLog.MaxOffset != 42 {
		t.Fatalf("DecodeAttemptLogPushSignal = (%+v, %v)", gotLog, err)
	}
	if _, err := DecodeAttemptLogPushSignal("{bad"); err == nil {
		t.Fatal("expected error decoding invalid attempt log signal")
	}
}

func TestMemoryPushFabricLifecycleAndOverflow(t *testing.T) {
	t.Parallel()

	errCustomBad := errors.New("custom bad input")
	fabric := NewMemoryPushFabric(0, ErrorSentinels{ErrBadInput: errCustomBad})
	ctx := t.Context()

	if err := fabric.Publish(ctx, "", "x"); !errors.Is(err, errCustomBad) {
		t.Fatalf("empty channel Publish = %v; want %v", err, errCustomBad)
	}
	if _, err := fabric.Subscribe(ctx); !errors.Is(err, errCustomBad) {
		t.Fatalf("empty Subscribe = %v; want %v", err, errCustomBad)
	}

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := fabric.Publish(canceled, "ch", "x"); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled Publish = %v; want context.Canceled", err)
	}
	if _, err := fabric.Subscribe(canceled, "ch"); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled Subscribe = %v; want context.Canceled", err)
	}

	small := NewMemoryPushFabric(1, ErrorSentinels{})
	sub, err := small.Subscribe(ctx, "ch1", "ch2")
	if err != nil {
		t.Fatal(err)
	}
	if small.TotalSubscriptions() != 1 || small.ActiveSubscriptions() != 1 {
		t.Fatalf("counts = (total=%d active=%d)", small.TotalSubscriptions(), small.ActiveSubscriptions())
	}
	// Publish two messages to a buffer of size 1: oldest is dropped, newest delivered.
	if err := small.Publish(ctx, "ch1", "first"); err != nil {
		t.Fatal(err)
	}
	if err := small.Publish(ctx, "ch1", "second"); err != nil {
		t.Fatal(err)
	}
	select {
	case msg := <-sub.Channel():
		if msg.Payload != "second" {
			t.Fatalf("got payload %q; want second", msg.Payload)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for message")
	}

	if err := sub.Close(); err != nil {
		t.Fatal(err)
	}
	// Idempotent close.
	if err := sub.Close(); err != nil {
		t.Fatal(err)
	}
	if small.ActiveSubscriptions() != 0 {
		t.Fatalf("ActiveSubscriptions after close = %d; want 0", small.ActiveSubscriptions())
	}

	// DisconnectAll with empty channel and nil cause closes all subscriptions.
	sub2, err := small.Subscribe(ctx, "ch2")
	if err != nil {
		t.Fatal(err)
	}
	small.DisconnectAll("", nil)
	if gotErr := <-sub2.Err(); gotErr == nil {
		t.Fatal("expected default disconnect error")
	}
	if small.ActiveSubscriptions() != 0 {
		t.Fatalf("ActiveSubscriptions after DisconnectAll = %d; want 0", small.ActiveSubscriptions())
	}
}

func TestRedisPushFabricValidationAndFallback(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	if got := NewRedisPushFabric(nil, 0, ErrorSentinels{}); got != nil {
		t.Fatalf("NewRedisPushFabric(nil) = %v; want nil", got)
	}

	var nilFabric *RedisPushFabric
	if err := nilFabric.Publish(ctx, "ch", "p"); !errors.Is(err, errDefaultPinConfig) {
		t.Fatalf("nil Publish = %v; want errDefaultPinConfig", err)
	}
	if _, err := nilFabric.Subscribe(ctx, "ch"); !errors.Is(err, errDefaultPinConfig) {
		t.Fatalf("nil Subscribe = %v; want errDefaultPinConfig", err)
	}

	errCustomPin := errors.New("custom pin")
	errCustomBad := errors.New("custom bad")
	stub := &stubPubSubBackend{}
	f := NewRedisPushFabric(stub, 0, ErrorSentinels{ErrPinConfig: errCustomPin, ErrBadInput: errCustomBad})

	if err := f.Publish(ctx, "", "p"); !errors.Is(err, errCustomBad) {
		t.Fatalf("empty channel Publish = %v; want errCustomBad", err)
	}
	if _, err := f.Subscribe(ctx); !errors.Is(err, errCustomBad) {
		t.Fatalf("empty Subscribe = %v; want errCustomBad", err)
	}
	if err := f.Publish(ctx, "ch", "ok"); err != nil {
		t.Fatalf("SPublish ok = %v", err)
	}

	// Non-fallback error is returned directly.
	stub.spublishErr = errors.New("dial tcp refused")
	if err := f.Publish(ctx, "ch", "fail"); err == nil || stub.publishHits != 0 {
		t.Fatalf("expected direct error without fallback: err=%v hits=%d", err, stub.publishHits)
	}

	// Unknown command SPUBLISH triggers fallback to PUBLISH and latches shardedUnsupported.
	stub.spublishErr = errors.New("ERR unknown command 'SPUBLISH'")
	if err := f.Publish(ctx, "ch", "fallback-1"); err != nil || stub.publishHits != 1 {
		t.Fatalf("fallback-1 = (%v, hits=%d)", err, stub.publishHits)
	}
	if err := f.Publish(ctx, "ch", "fallback-2"); err != nil || stub.publishHits != 2 {
		t.Fatalf("fallback-2 = (%v, hits=%d)", err, stub.publishHits)
	}

	if isUnsupportedShardedPubSubErr(nil) {
		t.Fatal("nil error should not be unsupported sharded pubsub")
	}
	if !isUnsupportedShardedPubSubErr(errors.New("ERR unknown command `SSUBSCRIBE`")) {
		t.Fatal("expected ssubscribe unknown command to match")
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

	fabric := NewRedisPushFabric(client, 1, ErrorSentinels{})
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
