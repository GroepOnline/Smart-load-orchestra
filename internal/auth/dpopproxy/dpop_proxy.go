package dpopproxy

import (
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"strings"
)

var defaultTrustedProxyPrefixes = []netip.Prefix{
	netip.MustParsePrefix("127.0.0.1/32"),
	netip.MustParsePrefix("::1/128"),
}

// SplitTrustedProxyCIDRs splits a comma-separated trusted proxy CIDR list
// (such as an environment variable override) and trims each entry. When raw
// is blank, it returns fallback unchanged.
func SplitTrustedProxyCIDRs(raw string, fallback []string) []string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return fallback
	}
	parts := strings.Split(trimmed, ",")
	out := make([]string, len(parts))
	for i, part := range parts {
		out[i] = strings.TrimSpace(part)
	}
	return out
}

// ParseTrustedProxyCIDRs parses configured trusted reverse-proxy IP/CIDR entries.
// When cidrs is empty and trustProxy is true, it fails closed to loopback only.
func ParseTrustedProxyCIDRs(cidrs []string, trustProxy bool) ([]netip.Prefix, error) {
	if len(cidrs) == 0 {
		if !trustProxy {
			return nil, nil
		}
		out := make([]netip.Prefix, len(defaultTrustedProxyPrefixes))
		copy(out, defaultTrustedProxyPrefixes)
		return out, nil
	}
	prefixes := make([]netip.Prefix, 0, len(cidrs))
	for _, raw := range cidrs {
		entry := strings.TrimSpace(raw)
		if entry == "" {
			return nil, fmt.Errorf("auth: invalid trusted proxy CIDR %q: empty entry", raw)
		}
		if strings.Contains(entry, "/") {
			p, err := netip.ParsePrefix(entry)
			if err != nil {
				return nil, fmt.Errorf("auth: invalid trusted proxy CIDR %q: %w", raw, err)
			}
			if p.Addr().Zone() != "" {
				return nil, fmt.Errorf("auth: invalid trusted proxy CIDR %q: zone not allowed", raw)
			}
			if p.Addr().Is4In6() && p.Bits() >= 96 {
				p = netip.PrefixFrom(p.Addr().Unmap(), p.Bits()-96)
			}
			prefixes = append(prefixes, p.Masked())
			continue
		}
		addr, ok := parseNormalizedPeerIP(entry, false)
		if !ok {
			return nil, fmt.Errorf("auth: invalid trusted proxy CIDR %q", raw)
		}
		prefixes = append(prefixes, netip.PrefixFrom(addr, addr.BitLen()))
	}
	return prefixes, nil
}

// IsTrustedProxyRemoteAddr reports whether remoteAddr matches any trusted proxy prefix.
func IsTrustedProxyRemoteAddr(remoteAddr string, prefixes []netip.Prefix) bool {
	if len(prefixes) == 0 {
		return false
	}
	addr, ok := parseNormalizedPeerIP(remoteAddr, true)
	if !ok {
		return false
	}
	for _, prefix := range prefixes {
		if prefix.Contains(addr) {
			return true
		}
	}
	return false
}

// ResolveRequestSchemeAndHost returns the canonical scheme and host for r,
// consulting X-Forwarded-Proto and X-Forwarded-Host only when trustProxy is true
// and r.RemoteAddr belongs to trustedProxies. Direct TLS cannot be downgraded.
func ResolveRequestSchemeAndHost(r *http.Request, trustProxy bool, trustedProxies []netip.Prefix) (string, string) {
	trusted := trustProxy && IsTrustedProxyRemoteAddr(r.RemoteAddr, trustedProxies)

	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	} else {
		if r.URL != nil && (strings.EqualFold(r.URL.Scheme, "http") || strings.EqualFold(r.URL.Scheme, "https")) {
			scheme = strings.ToLower(r.URL.Scheme)
		}
		if trusted {
			if tok, ok := rightmostHeaderToken(r.Header.Values("X-Forwarded-Proto")); ok {
				switch strings.ToLower(tok) {
				case "http", "https":
					scheme = strings.ToLower(tok)
				}
			}
		}
	}

	if trusted {
		if tok, ok := rightmostHeaderToken(r.Header.Values("X-Forwarded-Host")); ok {
			if normalized, valid := NormalizeForwardedHost(scheme, tok); valid {
				return scheme, normalized
			}
		}
	}

	host := strings.TrimSpace(r.Host)
	if host == "" && r.URL != nil {
		host = strings.TrimSpace(r.URL.Host)
	}
	return scheme, host
}

// NormalizeForwardedHost validates and canonicalizes a forwarded host value for scheme.
func NormalizeForwardedHost(scheme, rawHost string) (string, bool) {
	if hasInvalidHostChars(rawHost) {
		return "", false
	}
	u, ok := parseForwardedOriginURL(scheme, rawHost)
	if !ok {
		return "", false
	}
	canonicalHost, ok := canonicalizeForwardedHostname(u.Host, u.Hostname())
	if !ok {
		return "", false
	}
	portSuffix, ok := formatForwardedPort(scheme, u.Port())
	if !ok {
		return "", false
	}
	return canonicalHost + portSuffix, true
}

func parseNormalizedPeerIP(raw string, allowZone bool) (netip.Addr, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return netip.Addr{}, false
	}
	var addr netip.Addr
	if ap, err := netip.ParseAddrPort(s); err == nil {
		addr = ap.Addr()
	} else {
		if allowZone {
			if host, _, err := net.SplitHostPort(s); err == nil {
				s = host
			}
		}
		if strings.HasPrefix(s, "[") && strings.HasSuffix(s, "]") {
			s = s[1 : len(s)-1]
		}
		var parseErr error
		addr, parseErr = netip.ParseAddr(s)
		if parseErr != nil {
			return netip.Addr{}, false
		}
	}
	if addr.Zone() != "" {
		if !allowZone {
			return netip.Addr{}, false
		}
		addr = addr.WithZone("")
	}
	return addr.Unmap(), true
}

func rightmostHeaderToken(values []string) (string, bool) {
	for _, value := range slices.Backward(values) {
		parts := strings.Split(value, ",")
		for _, part := range slices.Backward(parts) {
			tok := strings.Trim(part, " \t")
			if tok != "" {
				return tok, true
			}
		}
	}
	return "", false
}

func hasInvalidHostChars(rawHost string) bool {
	if rawHost == "" || strings.ContainsAny(rawHost, "?#") {
		return true
	}
	for i := range len(rawHost) {
		if rawHost[i] <= 0x20 || rawHost[i] == 0x7f {
			return true
		}
	}
	return false
}

func isBareOriginURL(u *url.URL) bool {
	return u.User == nil && u.Opaque == "" && u.Path == "" && u.RawPath == "" &&
		u.RawQuery == "" && !u.ForceQuery && u.Fragment == "" && u.RawFragment == ""
}

func parseForwardedOriginURL(scheme, rawHost string) (*url.URL, bool) {
	rawOrigin := scheme + "://" + rawHost
	u, err := url.Parse(rawOrigin)
	if err != nil || !isBareOriginURL(u) {
		return nil, false
	}
	if u.Host == "" || strings.HasSuffix(u.Host, ":") || !strings.EqualFold(rawOrigin, scheme+"://"+u.Host) {
		return nil, false
	}
	return u, true
}

func canonicalizeForwardedHostname(rawHost, hostname string) (string, bool) {
	if hostname == "" {
		return "", false
	}
	if strings.HasPrefix(rawHost, "[") {
		addr, err := netip.ParseAddr(hostname)
		if err != nil || !addr.Is6() || addr.Zone() != "" {
			return "", false
		}
		return "[" + addr.String() + "]", true
	}
	if !isValidForwardedHostname(hostname) {
		return "", false
	}
	return strings.ToLower(hostname), true
}

func formatForwardedPort(scheme, port string) (string, bool) {
	if port == "" {
		return "", true
	}
	for i := range len(port) {
		if port[i] < '0' || port[i] > '9' {
			return "", false
		}
	}
	p, err := strconv.Atoi(port)
	if err != nil || p < 1 || p > 65535 {
		return "", false
	}
	if (scheme == "http" && p == 80) || (scheme == "https" && p == 443) {
		return "", true
	}
	return ":" + strconv.Itoa(p), true
}

func isValidForwardedHostname(hostname string) bool {
	if hostname == "" || strings.HasPrefix(hostname, ".") || strings.HasPrefix(hostname, "-") ||
		strings.HasSuffix(hostname, "-") || strings.Contains(hostname, "..") {
		return false
	}
	for i := range len(hostname) {
		c := hostname[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '.' || c == '-' {
			continue
		}
		return false
	}
	return true
}
