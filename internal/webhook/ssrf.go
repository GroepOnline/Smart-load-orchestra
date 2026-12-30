package webhook

import (
	"bufio"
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

// blockedPrefixes enumerates every non-public destination an outbound webhook
// delivery must never reach: loopback, RFC 1918 private, link-local and cloud
// metadata ranges, ULA, CGNAT, multicast, unspecified/reserved space,
// documentation and benchmarking ranges, NAT64/6to4/Teredo transition prefixes
// (which can embed a private IPv4), and deprecated IPv4-compatible IPv6 space.
// Sources are the IANA special-purpose registries and the cited RFCs.
var blockedPrefixes = []netip.Prefix{
	// IPv4
	netip.MustParsePrefix("0.0.0.0/8"),       // "this network" — RFC 1122
	netip.MustParsePrefix("10.0.0.0/8"),      // private — RFC 1918
	netip.MustParsePrefix("100.64.0.0/10"),   // CGNAT shared space — RFC 6598
	netip.MustParsePrefix("127.0.0.0/8"),     // loopback — RFC 1122
	netip.MustParsePrefix("169.254.0.0/16"),  // link-local, incl. 169.254.169.254 metadata — RFC 3927
	netip.MustParsePrefix("172.16.0.0/12"),   // private — RFC 1918
	netip.MustParsePrefix("192.0.0.0/24"),    // IETF protocol assignments — RFC 6890
	netip.MustParsePrefix("192.0.2.0/24"),    // TEST-NET-1 documentation — RFC 5737
	netip.MustParsePrefix("192.31.196.0/24"), // AS112-v4 anycast — IANA special-purpose
	netip.MustParsePrefix("192.52.193.0/24"), // direct assignment (RIPE NCC, K-root anycast node) — IANA special-purpose
	netip.MustParsePrefix("192.88.99.0/24"),  // deprecated 6to4 relay anycast — RFC 7526
	netip.MustParsePrefix("192.168.0.0/16"),  // private — RFC 1918
	netip.MustParsePrefix("192.175.48.0/24"), // 6to4 relay anycast — RFC 7526
	netip.MustParsePrefix("198.18.0.0/15"),   // benchmarking — RFC 2544
	netip.MustParsePrefix("198.51.100.0/24"), // TEST-NET-2 documentation — RFC 5737
	netip.MustParsePrefix("203.0.113.0/24"),  // TEST-NET-3 documentation — RFC 5737
	netip.MustParsePrefix("224.0.0.0/4"),     // multicast — RFC 5771
	netip.MustParsePrefix("240.0.0.0/4"),     // reserved, incl. limited broadcast — RFC 1112
	// IPv6
	netip.MustParsePrefix("::/128"),         // unspecified — RFC 4291
	netip.MustParsePrefix("::1/128"),        // loopback — RFC 4291
	netip.MustParsePrefix("::/96"),          // deprecated IPv4-compatible — RFC 4291
	netip.MustParsePrefix("64:ff9b::/96"),   // NAT64 well-known prefix — RFC 6052
	netip.MustParsePrefix("64:ff9b:1::/48"), // NAT64 local-use — RFC 8215
	netip.MustParsePrefix("100::/64"),       // discard-only — RFC 6666
	netip.MustParsePrefix("2001::/32"),      // Teredo tunneling — RFC 4380; IANA assigns only 2001::/23 from here, 2001::/32 is the narrower unallocated remainder today
	netip.MustParsePrefix("2001:10::/28"),   // ORCHID — RFC 9060
	netip.MustParsePrefix("2001:20::/28"),   // ORCHIDv2 — RFC 7343 (source: https://www.iana.org/assignments/iana-ipv6-special-registry/, checked: 2026-07-18)
	netip.MustParsePrefix("2001:db8::/32"),  // documentation — RFC 3849
	netip.MustParsePrefix("2002::/16"),      // 6to4 tunneling — RFC 3056
	netip.MustParsePrefix("fc00::/7"),       // unique local — RFC 4193
	netip.MustParsePrefix("fe80::/10"),      // link-local — RFC 4291
	netip.MustParsePrefix("ff00::/8"),       // multicast — RFC 4291
}

// isBlocked reports whether addr falls inside any non-public prefix. IPv4-mapped
// IPv6 addresses are normalized first so ::ffff:7f00:1 cannot bypass v4 rules.
func isBlocked(addr netip.Addr) bool {
	addr = addr.WithZone("").Unmap()
	for _, prefix := range blockedPrefixes {
		if prefix.Contains(addr) {
			return true
		}
	}
	return false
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

// headerBoundReader passes the wire stream through while counting bytes until
// the HTTP header terminator "\r\n\r\n" has been observed; once seen (or once
// unlimit is called after a successful ReadResponse) it reads without limit so
// response bodies are unaffected. If the terminator does not arrive within the
// remaining budget, Read fails closed.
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
	for _, b := range p[:n] {
		if h.tailLen < 4 {
			h.tail[h.tailLen] = b
			h.tailLen++
		} else {
			copy(h.tail[:3], h.tail[1:])
			h.tail[3] = b
		}
		if h.tailLen == 4 && h.tail == [4]byte{'\r', '\n', '\r', '\n'} {
			h.unbounded = true
			break
		}
	}
	h.remaining -= int64(n)
	return n, err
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
