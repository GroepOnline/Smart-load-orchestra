package webhook

import (
	"context"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"testing"
	"time"
)

func TestIsBlocked(t *testing.T) {
	blocked := []string{
		"0.1.2.3", "10.1.2.3", "100.64.0.1", "100.127.255.254", "127.0.0.1", "127.53.0.1",
		"169.254.169.254", "169.254.0.1", "172.16.0.1", "172.31.255.1",
		"192.0.0.1", "192.0.2.1", "192.31.196.1", "192.52.193.1", "192.88.99.1",
		"192.175.48.1", "192.168.1.1", "198.18.0.1", "198.19.255.1",
		"198.51.100.1", "203.0.113.1", "224.0.0.1", "239.1.2.3", "240.0.0.1", "255.255.255.255",
		"::", "::1", "::7f00:1", "::ffff:127.0.0.1", "::ffff:10.0.0.1",
		"64:ff9b::7f00:1", "64:ff9b:1::1", "100::1", "2001::1", "2001:10::1", "2001:20::1", "2001:db8::1", "2002::1",
		"fc00::1", "fd12:3456::1", "fe80::1", "fe80::1%eth0", "ff02::1",
	}
	for _, s := range blocked {
		addr, err := netip.ParseAddr(s)
		if err != nil {
			t.Fatalf("parse %s: %v", s, err)
		}
		if !isBlocked(addr) {
			t.Errorf("isBlocked(%s) = false; want true", s)
		}
	}
	allowed := []string{"8.8.8.8", "1.1.1.1", "93.184.216.34", "172.15.0.1", "172.32.0.1",
		"11.0.0.1", "192.167.1.1", "223.255.255.1", "2606:4700:4700::1111", "2001:4860:4860::8888"}
	for _, s := range allowed {
		addr, err := netip.ParseAddr(s)
		if err != nil {
			t.Fatalf("parse %s: %v", s, err)
		}
		if isBlocked(addr) {
			t.Errorf("isBlocked(%s) = true; want false", s)
		}
	}
	// IPv4-mapped public IPv6 must normalize to v4 and pass.
	if isBlocked(netip.MustParseAddr("::ffff:8.8.8.8")) {
		t.Error("::ffff:8.8.8.8 blocked; want allowed")
	}
}

func TestPublicAddrs(t *testing.T) {
	if _, err := publicAddrs(nil); !errors.Is(err, ErrBlockedAddress) {
		t.Fatalf("empty addrs err = %v; want ErrBlockedAddress", err)
	}
	mixed := []net.IP{net.ParseIP("8.8.8.8"), net.ParseIP("127.0.0.1")}
	if _, err := publicAddrs(mixed); !errors.Is(err, ErrBlockedAddress) {
		t.Fatalf("mixed addrs err = %v; want ErrBlockedAddress", err)
	}
	ok, err := publicAddrs([]net.IP{net.ParseIP("8.8.8.8"), net.ParseIP("1.1.1.1")})
	if err != nil || len(ok) != 2 {
		t.Fatalf("public addrs = %v, %v", ok, err)
	}
}

// testTransport builds an ssrfTransport whose resolver always reports a public
// IP and whose dialer rewrites the port onto 127.0.0.1 so httptest servers are
// reachable while the blocklist stays fully enforced.
func testTransport(t *testing.T, serverCert *x509.Certificate) *ssrfTransport {
	t.Helper()
	pool := x509.NewCertPool()
	if serverCert != nil {
		pool.AddCert(serverCert)
	}
	return newSSRFTransport(ssrfConfig{
		Timeout:   5 * time.Second,
		UserAgent: "chefgroep-exec-webhook/1.0.0-test",
		Resolver: func(context.Context, string) ([]net.IP, error) {
			return []net.IP{net.ParseIP("93.184.216.34")}, nil
		},
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			_, port, err := net.SplitHostPort(addr)
			if err != nil {
				return nil, err
			}
			return (&net.Dialer{Timeout: 5 * time.Second}).DialContext(ctx, network, net.JoinHostPort("127.0.0.1", port))
		},
		RootCAs: pool,
	})
}

func TestRoundTripSuccess(t *testing.T) {
	var gotUA, gotMethod, gotPath, gotHost, gotBody string
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotUA = r.Header.Get("User-Agent")
		gotMethod = r.Method
		gotPath = r.URL.Path
		gotHost = r.Host
		b, _ := io.ReadAll(r.Body)
		gotBody = string(b)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()

	rt := testTransport(t, server.Certificate())
	req, err := http.NewRequest(http.MethodPost, server.URL+"/hook?x=1", strings.NewReader(`{"a":1}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := rt.RoundTrip(req)
	if err != nil {
		t.Fatalf("RoundTrip: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	if _, err := io.Copy(io.Discard, resp.Body); err != nil {
		t.Fatal(err)
	}
	if gotUA != "chefgroep-exec-webhook/1.0.0-test" {
		t.Errorf("UA = %q", gotUA)
	}
	if gotMethod != http.MethodPost || gotPath != "/hook" {
		t.Errorf("method/path = %s %s", gotMethod, gotPath)
	}
	if gotBody != `{"a":1}` {
		t.Errorf("body = %q", gotBody)
	}
	if !strings.HasPrefix(gotHost, "127.0.0.1") {
		t.Errorf("Host = %q", gotHost)
	}
}

func TestRoundTripRejections(t *testing.T) {
	rt := testTransport(t, nil)
	ctx := context.Background()

	if _, err := rt.RoundTrip(nil); !errors.Is(err, ErrInvalidEndpoint) {
		t.Errorf("nil req err = %v", err)
	}
	bad := []string{
		"http://example.com/hook",          // non-https
		"https://user:pw@example.com/hook", // userinfo
		"https://:443/hook",                // missing host
	}
	for _, raw := range bad {
		req, err := http.NewRequest(http.MethodPost, raw, nil)
		if err != nil {
			t.Fatalf("NewRequest %q: %v", raw, err)
		}
		if _, err := rt.RoundTrip(req); !errors.Is(err, ErrInvalidEndpoint) {
			t.Errorf("%q err = %v; want ErrInvalidEndpoint", raw, err)
		}
	}
	_ = ctx
}

func TestRoundTripBlockedResolution(t *testing.T) {
	rt := newSSRFTransport(ssrfConfig{
		Timeout: time.Second,
		Resolver: func(context.Context, string) ([]net.IP, error) {
			return []net.IP{net.ParseIP("169.254.169.254")}, nil
		},
		DialContext: func(context.Context, string, string) (net.Conn, error) {
			t.Error("dial must not be called for blocked address")
			return nil, errors.New("unreachable")
		},
	})
	req, _ := http.NewRequest(http.MethodPost, "https://metadata.example.com/latest", nil)
	if _, err := rt.RoundTrip(req); !errors.Is(err, ErrBlockedAddress) {
		t.Fatalf("err = %v; want ErrBlockedAddress", err)
	}
}

func TestRoundTripResolverAndDialErrors(t *testing.T) {
	resolverErr := newSSRFTransport(ssrfConfig{
		Timeout: time.Second,
		Resolver: func(context.Context, string) ([]net.IP, error) {
			return nil, errors.New("dns boom")
		},
	})
	req, _ := http.NewRequest(http.MethodPost, "https://example.com/", nil)
	if _, err := resolverErr.RoundTrip(req); err == nil || !strings.Contains(err.Error(), "dns boom") {
		t.Fatalf("resolver err = %v", err)
	}

	dialErr := newSSRFTransport(ssrfConfig{
		Timeout: time.Second,
		Resolver: func(context.Context, string) ([]net.IP, error) {
			return []net.IP{net.ParseIP("8.8.8.8")}, nil
		},
		DialContext: func(context.Context, string, string) (net.Conn, error) {
			return nil, errors.New("conn refused")
		},
	})
	if _, err := dialErr.RoundTrip(req); err == nil || !strings.Contains(err.Error(), "conn refused") {
		t.Fatalf("dial err = %v", err)
	}
}

func TestRoundTripTLSFailure(t *testing.T) {
	// Plain HTTP server: TLS handshake must fail.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer server.Close()
	_, port, _ := net.SplitHostPort(strings.TrimPrefix(server.URL, "http://"))
	rt := newSSRFTransport(ssrfConfig{
		Timeout: 2 * time.Second,
		Resolver: func(context.Context, string) ([]net.IP, error) {
			return []net.IP{net.ParseIP("93.184.216.34")}, nil
		},
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			return (&net.Dialer{Timeout: 2 * time.Second}).DialContext(ctx, network, net.JoinHostPort("127.0.0.1", port))
		},
	})
	req, _ := http.NewRequest(http.MethodPost, "https://example.com/hook", nil)
	if _, err := rt.RoundTrip(req); err == nil || !strings.Contains(err.Error(), "tls handshake") {
		t.Fatalf("err = %v; want tls handshake failure", err)
	}
}

func TestRoundTripRedirectNotFollowed(t *testing.T) {
	var hits int
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits++
		http.Redirect(w, r, "/elsewhere", http.StatusFound)
	}))
	defer server.Close()
	rt := testTransport(t, server.Certificate())
	req, _ := http.NewRequest(http.MethodPost, server.URL+"/start", nil)
	resp, err := rt.RoundTrip(req)
	if err != nil {
		t.Fatalf("RoundTrip: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusFound {
		t.Fatalf("status = %d; want 302 surfaced untouched", resp.StatusCode)
	}
	if hits != 1 {
		t.Fatalf("server hits = %d; transport followed redirect", hits)
	}
}

func TestRoundTripBoundedResponseHeaders(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Huge", strings.Repeat("a", 4*maxResponseHeaderBytes))
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	rt := testTransport(t, server.Certificate())
	req, err := http.NewRequest(http.MethodPost, server.URL+"/hook", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := rt.RoundTrip(req)
	if err == nil {
		_ = resp.Body.Close()
		t.Fatal("oversized response headers accepted")
	}
}

func TestRoundTripDefaultResolverAndDialer(t *testing.T) {
	// Smoke: default code paths construct without nil func fields.
	rt := newSSRFTransport(ssrfConfig{Timeout: time.Second})
	if rt.resolve == nil || rt.dial == nil {
		t.Fatal("defaults not installed")
	}
	if _, err := rt.RoundTrip(nil); !errors.Is(err, ErrInvalidEndpoint) {
		t.Fatalf("err = %v", err)
	}
}
