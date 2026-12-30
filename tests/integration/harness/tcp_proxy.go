//go:build integration

package harness

import (
	"context"
	"io"
	"net"
	"sync"
	"testing"
	"time"
)

// TCPProxy is a deliberately small controllable loopback proxy for failover
// and offline-recovery evidence. Pause closes live connections and refuses new
// ones at the proxy boundary; Resume accepts and forwards again on the same
// loopback port.
type TCPProxy struct {
	listener net.Listener
	mu       sync.Mutex
	target   string
	conns    map[net.Conn]struct{}
	paused   bool
	closed   bool
	gen      uint64
	dial     func(target string) (net.Conn, error)
}

func newTCPProxy(target string) (*TCPProxy, error) {
	var lc net.ListenConfig
	ln, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	proxy := &TCPProxy{
		listener: ln,
		target:   target,
		conns:    map[net.Conn]struct{}{},
		dial: func(addr string) (net.Conn, error) {
			d := net.Dialer{Timeout: 2 * time.Second}
			return d.DialContext(context.Background(), "tcp", addr)
		},
	}
	go proxy.acceptLoop()
	return proxy, nil
}

func StartTCPProxy(t *testing.T, target string) *TCPProxy {
	t.Helper()
	proxy, err := newTCPProxy(target)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(proxy.Close)
	return proxy
}

func (p *TCPProxy) Addr() string { return p.listener.Addr().String() }

func (p *TCPProxy) URL() string { return "http://" + p.Addr() }

func (p *TCPProxy) SetTarget(target string) {
	p.mu.Lock()
	p.target = target
	p.gen++
	p.mu.Unlock()
}

func (p *TCPProxy) Pause() {
	p.mu.Lock()
	p.paused = true
	p.gen++
	conns := p.drainConnsLocked()
	p.mu.Unlock()
	closeConns(conns)
}

func (p *TCPProxy) Resume() {
	p.mu.Lock()
	p.paused = false
	p.mu.Unlock()
}

func (p *TCPProxy) Close() {
	_ = p.listener.Close()
	p.mu.Lock()
	p.closed = true
	p.gen++
	conns := p.drainConnsLocked()
	p.mu.Unlock()
	closeConns(conns)
}

func (p *TCPProxy) drainConnsLocked() []net.Conn {
	conns := make([]net.Conn, 0, len(p.conns))
	for conn := range p.conns {
		conns = append(conns, conn)
		delete(p.conns, conn)
	}
	return conns
}

func closeConns(conns []net.Conn) {
	for _, conn := range conns {
		_ = conn.Close()
	}
}

func (p *TCPProxy) untrack(conn net.Conn) {
	p.mu.Lock()
	delete(p.conns, conn)
	p.mu.Unlock()
}

func (p *TCPProxy) acceptLoop() {
	for {
		client, err := p.listener.Accept()
		if err != nil {
			return
		}
		p.mu.Lock()
		if p.paused || p.closed {
			p.mu.Unlock()
			_ = client.Close()
			continue
		}
		target := p.target
		gen := p.gen
		p.conns[client] = struct{}{}
		p.mu.Unlock()

		upstream, err := p.dial(target)
		if err != nil {
			p.untrack(client)
			_ = client.Close()
			continue
		}

		p.mu.Lock()
		if p.paused || p.closed || p.gen != gen {
			delete(p.conns, client)
			p.mu.Unlock()
			_ = upstream.Close()
			_ = client.Close()
			continue
		}
		p.conns[upstream] = struct{}{}
		p.mu.Unlock()

		go proxyCopy(client, upstream, p)
		go proxyCopy(upstream, client, p)
	}
}

func proxyCopy(dst, src net.Conn, owner *TCPProxy) {
	_, _ = io.Copy(dst, src)
	_ = dst.Close()
	_ = src.Close()
	owner.untrack(dst)
	owner.untrack(src)
}
