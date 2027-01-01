package dpopproxy_test

import (
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth/dpopproxy"
)

func TestParseTrustedProxyCIDRsValidation(t *testing.T) {
	t.Parallel()

	for _, bad := range [][]string{
		{""},
		{"not-a-cidr"},
		{"10.0.0.1/33"},
		{"fe80::1%eth0/64"},
		{"fe80::1%eth0"},
	} {
		if _, err := dpopproxy.ParseTrustedProxyCIDRs(bad, true); err == nil {
			t.Fatalf("ParseTrustedProxyCIDRs(%v) expected error, got nil", bad)
		}
	}

	defaultLoopback, err := dpopproxy.ParseTrustedProxyCIDRs(nil, true)
	if err != nil {
		t.Fatalf("ParseTrustedProxyCIDRs(nil, true): %v", err)
	}
	if len(defaultLoopback) != 2 {
		t.Fatalf("got %d loopback prefixes, want 2", len(defaultLoopback))
	}

	disabled, err := dpopproxy.ParseTrustedProxyCIDRs(nil, false)
	if err != nil || len(disabled) != 0 {
		t.Fatalf("ParseTrustedProxyCIDRs(nil, false) = (%v, %v), want (nil, nil)", disabled, err)
	}

	prefixes, err := dpopproxy.ParseTrustedProxyCIDRs([]string{"127.0.0.1", "::ffff:10.20.0.0/112", "::1/128"}, true)
	if err != nil {
		t.Fatalf("ParseTrustedProxyCIDRs valid: %v", err)
	}
	if len(prefixes) != 3 {
		t.Fatalf("got %d prefixes, want 3", len(prefixes))
	}
	if dpopproxy.IsTrustedProxyRemoteAddr("", prefixes) || dpopproxy.IsTrustedProxyRemoteAddr("not-an-ip", prefixes) {
		t.Fatal("empty or malformed remoteAddr must not be trusted")
	}
	if !dpopproxy.IsTrustedProxyRemoteAddr("[::ffff:10.20.1.5]:54321", prefixes) {
		t.Fatal("4-in-6 peer should match unmapped prefix")
	}
	if !dpopproxy.IsTrustedProxyRemoteAddr("[::1%lo0]:54321", prefixes) {
		t.Fatal("zoned IPv6 loopback peer should match ::1/128")
	}
	if dpopproxy.IsTrustedProxyRemoteAddr("127.0.0.1:54321", nil) {
		t.Fatal("nil prefixes must fail closed")
	}
}

func TestResolveRequestSchemeAndHostHardening(t *testing.T) {
	t.Parallel()

	trustedProxies, err := dpopproxy.ParseTrustedProxyCIDRs([]string{"127.0.0.1/32", "::1/128", "10.20.0.0/16"}, true)
	if err != nil {
		t.Fatalf("ParseTrustedProxyCIDRs: %v", err)
	}

	cases := []struct {
		name       string
		remoteAddr string
		targetURL  string
		tlsOn      bool
		protoHdrs  []string
		hostHdrs   []string
		wantScheme string
		wantHost   string
	}{
		{
			name:       "untrusted peer ignores spoofed headers",
			remoteAddr: "198.51.100.25:43210",
			targetURL:  "http://internal.lan:8080/v1/pools",
			protoHdrs:  []string{"https"},
			hostHdrs:   []string{"evil.example"},
			wantScheme: "http",
			wantHost:   "internal.lan:8080",
		},
		{
			name:       "trusted multi-hop selects rightmost tokens and strips default port",
			remoteAddr: "10.20.1.5:51234",
			targetURL:  "http://127.0.0.1:8080/v1/pools",
			protoHdrs:  []string{"http, ftp", "http, https , "},
			hostHdrs:   []string{"spoofed.example, hop1.example", "hop2.example, orchestra.chefgroep.online:443 , "},
			wantScheme: "https",
			wantHost:   "orchestra.chefgroep.online",
		},
		{
			name:       "trusted IPv6 literal host with non-default port",
			remoteAddr: "127.0.0.1:54321",
			targetURL:  "http://127.0.0.1:8080/v1/pools",
			protoHdrs:  []string{"https"},
			hostHdrs:   []string{"[2001:db8::1]:8443"},
			wantScheme: "https",
			wantHost:   "[2001:db8::1]:8443",
		},
		{
			name:       "trusted proxy falls back on malformed host and control chars",
			remoteAddr: "127.0.0.1:54321",
			targetURL:  "http://internal.local:8080/v1/pools",
			protoHdrs:  []string{"https, javascript"},
			hostHdrs:   []string{"valid.example, evil.example/path"},
			wantScheme: "http",
			wantHost:   "internal.local:8080",
		},
		{
			name:       "direct TLS resists downgrade to http",
			remoteAddr: "127.0.0.1:54321",
			targetURL:  "https://127.0.0.1:8080/v1/pools",
			tlsOn:      true,
			protoHdrs:  []string{"http"},
			hostHdrs:   []string{"orchestra.chefgroep.online:443"},
			wantScheme: "https",
			wantHost:   "orchestra.chefgroep.online",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, tc.targetURL, nil)
			req.RemoteAddr = tc.remoteAddr
			if tc.tlsOn {
				req.TLS = &tls.ConnectionState{}
			}
			for _, p := range tc.protoHdrs {
				req.Header.Add("X-Forwarded-Proto", p)
			}
			for _, h := range tc.hostHdrs {
				req.Header.Add("X-Forwarded-Host", h)
			}
			gotScheme, gotHost := dpopproxy.ResolveRequestSchemeAndHost(req, true, trustedProxies)
			if gotScheme != tc.wantScheme || gotHost != tc.wantHost {
				t.Fatalf("ResolveRequestSchemeAndHost() = (%q, %q), want (%q, %q)",
					gotScheme, gotHost, tc.wantScheme, tc.wantHost)
			}
		})
	}
}

func TestNormalizeForwardedHostRejectsInvalidInputs(t *testing.T) {
	t.Parallel()

	for _, bad := range []string{
		"",
		"bad\x00host",
		"evil.example?q=1",
		"user@evil.example",
		"evil.example:",
		"[::1%eth0]",
		"[not-ipv6]",
		".leadingdot.example",
		"bad..dots.example",
		"bad_underscore.example",
		"host.example:abc",
		"host.example:70000",
	} {
		if got, ok := dpopproxy.NormalizeForwardedHost("https", bad); ok {
			t.Fatalf("NormalizeForwardedHost(https, %q) = %q, want invalid", bad, got)
		}
	}
	if got, ok := dpopproxy.NormalizeForwardedHost("http", "Example.COM:80"); !ok || got != "example.com" {
		t.Fatalf("NormalizeForwardedHost(http, Example.COM:80) = (%q, %v), want (example.com, true)", got, ok)
	}
}

func TestSplitTrustedProxyCIDRs(t *testing.T) {
	t.Parallel()

	fallback := []string{"127.0.0.1/32"}
	if got := dpopproxy.SplitTrustedProxyCIDRs("  ", fallback); len(got) != 1 || got[0] != "127.0.0.1/32" {
		t.Fatalf("blank input = %v, want fallback %v", got, fallback)
	}
	got := dpopproxy.SplitTrustedProxyCIDRs(" 10.0.0.0/8 , 192.168.1.1 ", fallback)
	if len(got) != 2 || got[0] != "10.0.0.0/8" || got[1] != "192.168.1.1" {
		t.Fatalf("split = %v, want [10.0.0.0/8 192.168.1.1]", got)
	}
	gotEmpty := dpopproxy.SplitTrustedProxyCIDRs("10.0.0.1,", nil)
	if len(gotEmpty) != 2 || gotEmpty[0] != "10.0.0.1" || gotEmpty[1] != "" {
		t.Fatalf("trailing comma split = %v, want [10.0.0.1 \"\"]", gotEmpty)
	}
}
