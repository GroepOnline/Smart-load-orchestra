package runtime

import (
	"context"
	"fmt"
	"net/url"
	"strings"
	"time"
)

func websocketEndpoint(endpoint, path string) (string, error) {
	u, err := url.Parse(endpoint)
	if err != nil {
		return "", err
	}
	switch u.Scheme {
	case "http":
		u.Scheme = "ws"
	case "https":
		u.Scheme = "wss"
	default:
		return "", fmt.Errorf("runtime: unsupported websocket endpoint scheme %q", u.Scheme)
	}
	rawQuery := ""
	if base, query, ok := strings.Cut(path, "?"); ok {
		path = base
		rawQuery = query
	}
	u.Path = strings.TrimSuffix(u.Path, "/") + path
	u.RawQuery = rawQuery
	u.Fragment = ""
	return u.String(), nil
}

// subdivideTimeout splits remaining evenly across remainingEndpoints while
// preserving the full budget for a single endpoint and returning at least 1ns
// whenever remaining is positive.
func subdivideTimeout(remaining time.Duration, remainingEndpoints int) time.Duration {
	if remaining <= 0 || remainingEndpoints <= 1 {
		return remaining
	}
	share := remaining / time.Duration(remainingEndpoints)
	if share <= 0 {
		return 1
	}
	return share
}

// endpointAttemptContext derives a child context for one control-plane endpoint
// attempt. When multiple endpoints remain, the remaining outer budget is
// subdivided across them so a single stalled endpoint cannot exhaust the shared
// parent context before fallback endpoints are tried. A single remaining
// endpoint retains the full remaining budget without artificial truncation.
func endpointAttemptContext(parent context.Context, fallbackBudget time.Duration, remainingEndpoints int) (context.Context, context.CancelFunc) {
	if deadline, ok := parent.Deadline(); ok {
		if remainingEndpoints <= 1 {
			return context.WithCancel(parent)
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return context.WithDeadline(parent, deadline)
		}
		return context.WithTimeout(parent, subdivideTimeout(remaining, remainingEndpoints))
	}
	return context.WithTimeout(parent, subdivideTimeout(fallbackBudget, remainingEndpoints))
}
