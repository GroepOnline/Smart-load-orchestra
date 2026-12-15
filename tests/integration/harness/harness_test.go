//go:build integration

package harness

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/moby/moby/api/types/network"
	"github.com/testcontainers/testcontainers-go"
)

var _ interface{ Restart(*testing.T) } = ValkeyInstance{}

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

func TestTCPProxyPauseClosesConnectionAcceptedDuringDial(t *testing.T) {
	t.Parallel()

	upstream := startEchoListener(t, "stale-upstream")
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	dialStarted := make(chan struct{})
	releaseDial := make(chan struct{})
	proxy := &TCPProxy{
		listener: ln,
		target:   upstream,
		conns:    map[net.Conn]struct{}{},
		dial: func(addr string) (net.Conn, error) {
			close(dialStarted)
			<-releaseDial
			return net.DialTimeout("tcp", addr, 2*time.Second)
		},
	}
	go proxy.acceptLoop()
	t.Cleanup(proxy.Close)

	client, err := net.DialTimeout("tcp", proxy.Addr(), 2*time.Second)
	if err != nil {
		t.Fatalf("dial proxy: %v", err)
	}
	defer func() { _ = client.Close() }()

	<-dialStarted
	proxy.Pause()
	close(releaseDial)

	if err := client.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(client)
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		t.Fatalf("expected paused proxy to close in-flight connection promptly, read timed out: %v", err)
	}
	if len(data) > 0 {
		t.Fatalf("expected paused proxy to close in-flight connection without forwarding data, got %q (err=%v)", string(data), err)
	}
}

type fakeRestartContainer struct {
	testcontainers.Container
	afterAddr   string
	currentPort network.Port
	terminated  bool
}

func (f *fakeRestartContainer) Stop(_ context.Context, _ *time.Duration) error {
	return nil
}

func (f *fakeRestartContainer) Start(_ context.Context) error {
	_, portStr, err := net.SplitHostPort(f.afterAddr)
	if err != nil {
		return err
	}
	f.currentPort = network.MustParsePort(portStr + "/tcp")
	return nil
}

func (f *fakeRestartContainer) MappedPort(_ context.Context, _ string) (network.Port, error) {
	return f.currentPort, nil
}

func (f *fakeRestartContainer) Terminate(_ context.Context, _ ...testcontainers.TerminateOption) error {
	f.terminated = true
	return nil
}

func TestValkeyInstanceRestartKeepsStableProxyEndpoint(t *testing.T) {
	t.Parallel()

	beforeAddr := startEchoListener(t, "before-restart")
	afterAddr := startEchoListener(t, "after-restart")
	_, beforePort, err := net.SplitHostPort(beforeAddr)
	if err != nil {
		t.Fatal(err)
	}

	proxy := StartTCPProxy(t, beforeAddr)
	stableAddr := proxy.Addr()
	instance := ValkeyInstance{
		Endpoint: stableAddr,
		Container: &fakeRestartContainer{
			afterAddr:   afterAddr,
			currentPort: network.MustParsePort(beforePort + "/tcp"),
		},
		proxy: proxy,
	}

	var restarter interface{ Restart(*testing.T) } = instance
	restarter.Restart(t)

	if proxy.Addr() != stableAddr {
		t.Fatalf("expected proxy Addr to remain %q after restart, got %q", stableAddr, proxy.Addr())
	}
	if got := readReply(t, stableAddr); got != "after-restart" {
		t.Fatalf("expected after-restart reply via proxy, got %q", got)
	}
}

func TestWrapValkeyWithProxySupportsRestartAndClosesOnTerminate(t *testing.T) {
	t.Parallel()

	beforeAddr := startEchoListener(t, "before-restart")
	afterAddr := startEchoListener(t, "after-restart")
	_, beforePort, err := net.SplitHostPort(beforeAddr)
	if err != nil {
		t.Fatal(err)
	}

	fake := &fakeRestartContainer{
		afterAddr:   afterAddr,
		currentPort: network.MustParsePort(beforePort + "/tcp"),
	}
	instance, err := wrapValkeyWithProxy(fake, beforeAddr)
	if err != nil {
		t.Fatalf("wrapValkeyWithProxy: %v", err)
	}
	t.Cleanup(func() { _ = instance.Container.Terminate(context.Background()) })

	if got := readReply(t, instance.Endpoint); got != "before-restart" {
		t.Fatalf("expected before-restart reply via proxy, got %q", got)
	}

	instance.Restart(t)

	if got := readReply(t, instance.Endpoint); got != "after-restart" {
		t.Fatalf("expected after-restart reply via proxy, got %q", got)
	}

	if err := instance.Container.Terminate(t.Context()); err != nil {
		t.Fatalf("terminate proxied container: %v", err)
	}
	if !fake.terminated {
		t.Fatal("expected underlying container Terminate to be called")
	}
	conn, err := net.DialTimeout("tcp", instance.Endpoint, 200*time.Millisecond)
	if err == nil {
		_ = conn.Close()
		t.Fatalf("expected proxy listener %s to be closed after Terminate", instance.Endpoint)
	}
}

func TestValkeyInstanceRestartWithoutProxySucceeds(t *testing.T) {
	t.Parallel()

	beforeAddr := startEchoListener(t, "before-restart")
	afterAddr := startEchoListener(t, "after-restart")
	_, beforePort, err := net.SplitHostPort(beforeAddr)
	if err != nil {
		t.Fatal(err)
	}

	instance := ValkeyInstance{
		Endpoint: beforeAddr,
		Container: &fakeRestartContainer{
			afterAddr:   afterAddr,
			currentPort: network.MustParsePort(beforePort + "/tcp"),
		},
	}

	instance.Restart(t)

	if got := readReply(t, afterAddr); got != "after-restart" {
		t.Fatalf("expected restarted upstream reply, got %q", got)
	}
}
