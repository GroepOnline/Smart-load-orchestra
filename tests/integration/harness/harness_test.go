//go:build integration

package harness

import (
	"io"
	"net"
	"testing"
	"time"
)

func startEchoListener(t *testing.T, reply string) string {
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
				_, _ = io.WriteString(c, reply)
			}(conn)
		}
	}()
	return ln.Addr().String()
}

func readReply(t *testing.T, addr string) string {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	defer func() { _ = conn.Close() }()
	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(conn)
	if err != nil {
		t.Fatalf("read %s: %v", addr, err)
	}
	return string(data)
}

func TestTCPProxySetTargetPreservesStableAddr(t *testing.T) {
	t.Parallel()

	upstreamA := startEchoListener(t, "upstream-a")
	upstreamB := startEchoListener(t, "upstream-b")

	proxy := StartTCPProxy(t, upstreamA)
	stableAddr := proxy.Addr()

	if got := readReply(t, stableAddr); got != "upstream-a" {
		t.Fatalf("expected upstream-a before retarget, got %q", got)
	}

	proxy.Pause()
	proxy.SetTarget(upstreamB)
	proxy.Resume()

	if proxy.Addr() != stableAddr {
		t.Fatalf("proxy addr changed from %q to %q", stableAddr, proxy.Addr())
	}
	if got := readReply(t, stableAddr); got != "upstream-b" {
		t.Fatalf("expected upstream-b after retarget, got %q", got)
	}
}
