package ilbpolicy

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func readRESPArgs(r *bufio.Reader) ([]string, error) {
	header, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	n, err := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(header, "*")))
	if err != nil || n <= 0 {
		return nil, fmt.Errorf("invalid RESP array %q", header)
	}
	out := make([]string, 0, n)
	for range n {
		line, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		sz, err := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(line, "$")))
		if err != nil || sz < 0 {
			return nil, fmt.Errorf("invalid RESP bulk %q", line)
		}
		buf := make([]byte, sz+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		out = append(out, string(buf[:sz]))
	}
	return out, nil
}

func fixturePubSubClient(t *testing.T, reject bool) *redis.Client {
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
			go func(c net.Conn) {
				defer func() { _ = c.Close() }()
				r := bufio.NewReader(c)
				for {
					args, err := readRESPArgs(r)
					if err != nil {
						return
					}
					switch strings.ToUpper(args[0]) {
					case "HELLO":
						_, _ = fmt.Fprint(c, "-ERR unknown command\r\n")
					case "PING":
						_, _ = fmt.Fprint(c, "+PONG\r\n")
					case "SUBSCRIBE":
						if reject {
							_, _ = fmt.Fprint(c, "-ERR fixture subscribe rejected\r\n")
							return
						}
						_, _ = fmt.Fprintf(c, "*3\r\n$9\r\nsubscribe\r\n$%d\r\n%s\r\n:1\r\n", len(RevisionChannel), RevisionChannel)
						_, _ = fmt.Fprintf(c, "*3\r\n$7\r\nmessage\r\n$%d\r\n%s\r\n$4\r\nrev2\r\n", len(RevisionChannel), RevisionChannel)
					default:
						_, _ = fmt.Fprint(c, "+OK\r\n")
					}
				}
			}(conn)
		}
	}()
	client := redis.NewClient(&redis.Options{Addr: ln.Addr().String(), Protocol: 2, DisableIdentity: true, MaxRetries: -1})
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func TestSubscribeUpdatesReceivesAndCloses(t *testing.T) {
	client := fixturePubSubClient(t, false)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	out, closeFn, err := SubscribeUpdates(ctx, &testSlots{client: client})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = closeFn() }()
	select {
	case got := <-out:
		if got != "rev2" {
			t.Fatalf("revision = %q", got)
		}
	case <-ctx.Done():
		t.Fatal("subscription did not deliver revision")
	}
	cancel()
	select {
	case _, ok := <-out:
		if ok {
			t.Fatal("subscription delivered unexpected extra revision")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("subscription output did not close on cancellation")
	}
}

func TestSubscribeUpdatesRejectsFailedHandshake(t *testing.T) {
	client := fixturePubSubClient(t, true)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	out, closeFn, err := SubscribeUpdates(ctx, &testSlots{client: client})
	if err == nil || out != nil || closeFn != nil || !strings.Contains(err.Error(), "subscribe ILB policy updates") {
		t.Fatalf("failed handshake did not close cleanly: err=%v", err)
	}
}
