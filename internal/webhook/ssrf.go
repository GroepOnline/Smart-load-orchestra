package webhook

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"io"
	"net"
	"net/http"
	"net/netip"
	"sync"
	"time"
)

// ErrBlockedAddress is returned when a webhook endpoint resolves to an address
// that is not publicly routable. It is permanent: retrying cannot change DNS.
var ErrBlockedAddress = errors.New("webhook: endpoint resolves to a non-public address")

// ErrInvalidEndpoint is returned for structurally invalid delivery endpoints
// (non-https scheme, embedded userinfo, missing host). Permanent by nature.
var ErrInvalidEndpoint = errors.New("webhook: invalid delivery endpoint")

// isBlocked reports whether addr falls inside any non-public range (RFC 1918,
// loopback, link-local, CGNAT, multicast, reserved, docs, NAT64/6to4/Teredo).
// IPv4-mapped IPv6 addresses are normalized first so ::ffff:7f00:1 cannot bypass v4 rules.
func isBlocked(addr netip.Addr) bool {
	addr = addr.WithZone("").Unmap()
	if addr.Is4() {
		return isBlockedIPv4(addr.As4())
	}
	return addr.Is6() && isBlockedIPv6(addr.As16())
}

func isBlockedIPv4(b [4]byte) bool {
	switch b[0] {
	case 0, 10, 127:
		return true
	case 100:
		return b[1]&0xc0 == 64
	case 169:
		return b[1] == 254
	case 172:
		return b[1]&0xf0 == 16
	case 192:
		return isBlockedIPv4192(b)
	case 198:
		return b[1] == 18 || b[1] == 19 || (b[1] == 51 && b[2] == 100)
	case 203:
		return b[1] == 0 && b[2] == 113
	default:
		return b[0] >= 224
	}
}

func isBlockedIPv4192(b [4]byte) bool {
	return b[1] == 168 ||
		(b[1] == 0 && (b[2] == 0 || b[2] == 2)) ||
		(b[1] == 31 && b[2] == 196) || (b[1] == 52 && b[2] == 193) ||
		(b[1] == 88 && b[2] == 99) || (b[1] == 175 && b[2] == 48)
}

func isBlockedIPv6(b [16]byte) bool {
	switch b[0] {
	case 0x00:
		return isBlockedIPv6Zero(b)
	case 0x01:
		return b[1]|b[2]|b[3]|b[4]|b[5]|b[6]|b[7] == 0
	case 0x20:
		return b[1] == 0x02 || (b[1] == 0x01 && ((b[2] == 0 && (b[3] == 0 || b[3]&0xf0 == 0x10 || b[3]&0xf0 == 0x20)) || (b[2] == 0x0d && b[3] == 0xb8)))
	case 0xfc, 0xfd, 0xff:
		return true
	case 0xfe:
		return b[1]&0xc0 == 0x80
	default:
		return false
	}
}

func isBlockedIPv6Zero(b [16]byte) bool {
	if b[1] == 0 {
		return b[2]|b[3]|b[4]|b[5]|b[6]|b[7]|b[8]|b[9]|b[10]|b[11] == 0
	}
	return b[1] == 0x64 && b[2] == 0xff && b[3] == 0x9b &&
		((b[4] == 0 && b[5] == 1) || (b[4]|b[5]|b[6]|b[7]|b[8]|b[9]|b[10]|b[11] == 0))
}

// publicAddrs validates every resolved address. If any answer is non-public the
// whole resolution is rejected: an attacker-controlled name can mix a public
// and a private answer, and connect-time selection must never reach the private
// one.
func publicAddrs(ips []net.IP) ([]netip.Addr, error) {
	addrs := make([]netip.Addr, 0, len(ips))
	for _, ip := range ips {
		addr, ok := netip.AddrFromSlice(ip)
		if !ok {
			return nil, fmt.Errorf("%w: unparseable resolved address %q", ErrBlockedAddress, ip.String())
		}
		if isBlocked(addr) {
			return nil, fmt.Errorf("%w: %s", ErrBlockedAddress, addr.String())
		}
		addrs = append(addrs, addr)
	}
	if len(addrs) == 0 {
		return nil, fmt.Errorf("%w: endpoint resolved to no addresses", ErrBlockedAddress)
	}
	return addrs, nil
}

// ssrfConfig carries the injectable seams used by unit tests. Production code
// leaves Resolver and DialContext nil to get the safe defaults.
type ssrfConfig struct {
	Timeout     time.Duration
	UserAgent   string
	Resolver    func(ctx context.Context, host string) ([]net.IP, error)
	DialContext func(ctx context.Context, network, addr string) (net.Conn, error)
	RootCAs     *x509.CertPool
}

// ssrfTransport is an http.RoundTripper that owns the whole HTTP/1.1 exchange:
// it resolves the endpoint once, refuses non-public answers, dials a validated
// IP literal (so DNS rebinding has no second lookup to exploit), terminates TLS
// with the original hostname for SNI and certificate verification, and speaks
// HTTP/1.1 via the standard library's wire-format reader/writer. Because the
// socket is dialed to the exact validated address, there is no TOCTOU window.
type ssrfTransport struct {
	resolve   func(ctx context.Context, host string) ([]net.IP, error)
	dial      func(ctx context.Context, network, addr string) (net.Conn, error)
	rootCAs   *x509.CertPool
	timeout   time.Duration
	userAgent string
}

func newSSRFTransport(cfg ssrfConfig) *ssrfTransport {
	t := &ssrfTransport{
		resolve:   cfg.Resolver,
		dial:      cfg.DialContext,
		rootCAs:   cfg.RootCAs,
		timeout:   cfg.Timeout,
		userAgent: cfg.UserAgent,
	}
	if t.resolve == nil {
		t.resolve = func(ctx context.Context, host string) ([]net.IP, error) {
			return net.DefaultResolver.LookupIP(ctx, "ip", host)
		}
	}
	if t.dial == nil {
		dialer := &net.Dialer{Timeout: cfg.Timeout}
		t.dial = dialer.DialContext
	}
	return t
}

// RoundTrip implements the outbound delivery exchange. It never follows
// redirects itself; redirect policy is owned by the enclosing client, which is
// configured to return 3xx responses untouched.
func (t *ssrfTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	host, port, err := ssrfTarget(req)
	if err != nil {
		return nil, err
	}

	req = req.Clone(req.Context())
	req.Close = true
	if t.userAgent != "" {
		req.Header.Set("User-Agent", t.userAgent)
	}

	ctx := req.Context()
	conn, err := t.dialPublic(ctx, host, port)
	if err != nil {
		return nil, err
	}

	done := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			_ = conn.Close()
		case <-done:
		}
	}()
	cleanup := func() {
		close(done)
		_ = conn.Close()
	}

	tlsConn := tls.Client(conn, &tls.Config{
		ServerName: host,
		MinVersion: tls.VersionTLS12,
		RootCAs:    t.rootCAs,
		NextProtos: []string{"http/1.1"},
	})
	if t.timeout > 0 {
		_ = conn.SetDeadline(clock.Now().Add(t.timeout))
	}
	if err := tlsConn.HandshakeContext(ctx); err != nil {
		cleanup()
		return nil, fmt.Errorf("webhook: tls handshake %q: %w", host, err)
	}
	if err := req.Write(tlsConn); err != nil {
		cleanup()
		return nil, fmt.Errorf("webhook: write request %q: %w", host, err)
	}
	// The header-block cap makes an endpoint streaming an oversized or
	// unbounded header sequence fail closed instead of buffering
	// attacker-controlled memory without limit; body bytes pass through
	// unbounded once the header terminator has been observed.
	hb := &headerBoundReader{r: tlsConn, remaining: maxResponseHeaderBytes}
	resp, err := http.ReadResponse(bufio.NewReaderSize(hb, 4096), req)
	if err != nil {
		cleanup()
		return nil, fmt.Errorf("webhook: read response %q: %w", host, err)
	}
	hb.unlimit()
	_ = conn.SetDeadline(time.Time{})
	resp.Body = &guardedBody{readCloser: resp.Body, onClose: cleanup}
	return resp, nil
}

// maxResponseHeaderBytes bounds the HTTP response header block (up to and
// including the CRLF-CRLF terminator) the SSRF transport will read from a
// webhook endpoint before failing closed; response bodies are unaffected.
// It is an order of magnitude above the standard library's own transport
// read-buffer sizing so legitimate headers always fit.
//
// Class A protocol constant.
// source: https://github.com/golang/go/blob/master/src/net/http/transport.go (transport readBufferSize)
// checked: 2026-11-24
const maxResponseHeaderBytes = 64 << 10

// headerBoundReader bounds the HTTP response header block until "\r\n\r\n" is seen.
type headerBoundReader struct {
	r         io.Reader
	remaining int64
	tail      [4]byte
	tailLen   int
	unbounded bool
}

// ssrfTarget validates the request URL and returns its host and port.
func ssrfTarget(req *http.Request) (string, string, error) {
	if req == nil || req.URL == nil {
		return "", "", fmt.Errorf("%w: missing request URL", ErrInvalidEndpoint)
	}
	if req.URL.Scheme != "https" {
		return "", "", fmt.Errorf("%w: scheme %q is not https", ErrInvalidEndpoint, req.URL.Scheme)
	}
	if req.URL.User != nil {
		return "", "", fmt.Errorf("%w: userinfo is not allowed", ErrInvalidEndpoint)
	}
	host := req.URL.Hostname()
	if host == "" {
		return "", "", fmt.Errorf("%w: missing host", ErrInvalidEndpoint)
	}
	port := req.URL.Port()
	if port == "" {
		port = "443"
	}
	return host, port, nil
}

// dialPublic resolves the host, rejects non-public addresses and dials the
// first reachable one.
func (t *ssrfTransport) dialPublic(ctx context.Context, host, port string) (net.Conn, error) {
	ips, err := t.resolve(ctx, host)
	if err != nil {
		return nil, fmt.Errorf("webhook: resolve %q: %w", host, err)
	}
	addrs, err := publicAddrs(ips)
	if err != nil {
		return nil, err
	}
	var lastErr error
	for _, addr := range addrs {
		var conn net.Conn
		conn, lastErr = t.dial(ctx, "tcp", net.JoinHostPort(addr.String(), port))
		if lastErr == nil {
			return conn, nil
		}
	}
	return nil, fmt.Errorf("webhook: dial %s:%s: %w", host, port, lastErr)
}

var httpHeaderTerminator = []byte("\r\n\r\n")

func (h *headerBoundReader) unlimit() { h.unbounded = true }

func (h *headerBoundReader) Read(p []byte) (int, error) {
	if h.unbounded {
		return h.r.Read(p)
	}
	if h.remaining <= 0 {
		return 0, fmt.Errorf("webhook: response header block exceeds %d bytes", maxResponseHeaderBytes)
	}
	if int64(len(p)) > h.remaining {
		p = p[:h.remaining]
	}
	n, err := h.r.Read(p)
	if n > 0 {
		h.scanHeaderTerminator(p[:n])
		h.remaining -= int64(n)
	}
	return n, err
}

func (h *headerBoundReader) scanHeaderTerminator(chunk []byte) {
	var overlap [6]byte
	if h.tailLen > 0 {
		m := copy(overlap[:], h.tail[:h.tailLen])
		m += copy(overlap[m:], chunk[:min(len(chunk), 3)])
		if bytes.Contains(overlap[:m], httpHeaderTerminator) {
			h.unbounded = true
			return
		}
	}
	if bytes.Contains(chunk, httpHeaderTerminator) {
		h.unbounded = true
		return
	}
	if len(chunk) >= 3 {
		h.tailLen = copy(h.tail[:3], chunk[len(chunk)-3:])
		return
	}
	m := copy(overlap[:], h.tail[:h.tailLen])
	m += copy(overlap[m:], chunk)
	h.tailLen = copy(h.tail[:], overlap[max(m-3, 0):m])
}

// guardedBody closes the underlying connection exactly once when the response
// body is closed, so connection lifetime is tied to body consumption.
type guardedBody struct {
	readCloser io.ReadCloser
	once       sync.Once
	onClose    func()
}

func (b *guardedBody) Read(p []byte) (int, error) { return b.readCloser.Read(p) }

func (b *guardedBody) Close() error {
	err := b.readCloser.Close()
	b.once.Do(b.onClose)
	return err
}
