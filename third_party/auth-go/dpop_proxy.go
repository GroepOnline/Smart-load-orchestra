package authgo

import (
	"fmt"
	"net"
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

func parseTrustedProxyCIDRs(cidrs []string, trustProxy bool) ([]netip.Prefix, error) {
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
			return nil, fmt.Errorf("authgo: invalid trusted proxy CIDR %q: empty entry", raw)
		}
		if strings.Contains(entry, "/") {
			p, err := netip.ParsePrefix(entry)
			if err != nil {
				return nil, fmt.Errorf("authgo: invalid trusted proxy CIDR %q: %w", raw, err)
			}
			if p.Addr().Zone() != "" {
				return nil, fmt.Errorf("authgo: invalid trusted proxy CIDR %q: zone not allowed", raw)
			}
			if p.Addr().Is4In6() && p.Bits() >= 96 {
				p = netip.PrefixFrom(p.Addr().Unmap(), p.Bits()-96)
			}
			prefixes = append(prefixes, p.Masked())
			continue
		}
		addr, ok := parseNormalizedPeerIP(entry, false)
		if !ok {
			return nil, fmt.Errorf("authgo: invalid trusted proxy CIDR %q", raw)
		}
		prefixes = append(prefixes, netip.PrefixFrom(addr, addr.BitLen()))
	}
	return prefixes, nil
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

func isTrustedProxyRemoteAddr(remoteAddr string, prefixes []netip.Prefix) bool {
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

// rightmostHeaderToken walks all header lines and comma-separated tokens
// right-to-left and returns the rightmost non-empty token after trimming
// HTTP optional whitespace (SP / HTAB).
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

// normalizeForwardedHost strictly validates a forwarded host[:port] token under
// scheme ("http" or "https") and strips scheme-default ports (:80 / :443).
func normalizeForwardedHost(scheme, rawHost string) (string, bool) {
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
