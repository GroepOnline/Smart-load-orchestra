package controlendpoint

import (
	"errors"
	"net"
	"net/url"
	"strings"
)

// Validate accepts an absolute https origin (optionally with a path prefix).
// Plain http is allowed on loopback only, because bearer credentials must
// never travel in clear text to another host. Userinfo, query, fragment and
// opaque forms are refused so an appended API path can never land inside a
// query string.
func Validate(candidate string) (string, error) {
	base, err := url.Parse(candidate)
	if err != nil {
		return "", err
	}
	switch {
	case base.Host == "", base.User != nil, base.Opaque != "",
		base.RawQuery != "", base.Fragment != "":
		return "", errors.New("must be an absolute origin without userinfo, query or fragment")
	case base.Scheme == "https":
	case base.Scheme == "http" && loopbackHost(base.Hostname()):
	default:
		return "", errors.New("scheme must be https (http is allowed on loopback only)")
	}
	return strings.TrimRight(candidate, "/"), nil
}

func loopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
