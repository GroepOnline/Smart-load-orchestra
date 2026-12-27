package main

import (
	"errors"
	"net/http"
	"strconv"
	"strings"
)

func parseServerMaxPageLimit(msg string) int {
	const marker = "limit must be between 1 and "
	idx := strings.Index(msg, marker)
	if idx < 0 {
		return 0
	}
	rest := msg[idx+len(marker):]
	end := 0
	for end < len(rest) && rest[end] >= '0' && rest[end] <= '9' {
		end++
	}
	if end == 0 {
		return 0
	}
	n, err := strconv.Atoi(rest[:end])
	if err != nil || n < 1 {
		return 0
	}
	return n
}

func adaptEventRequestLimit(err error, requested int) (int, bool) {
	if requested <= 0 {
		return 0, false
	}
	var statusErr *httpStatusError
	if !errors.As(err, &statusErr) || statusErr.statusCode != http.StatusBadRequest {
		return 0, false
	}
	if serverMax := parseServerMaxPageLimit(statusErr.msg); serverMax >= 1 && serverMax < requested {
		return serverMax, true
	}
	return 0, true
}

func boundedEventPageLimit(req eventsRequest, alreadyCollected, serverMaxLimit int, omitLimit bool) int {
	if !req.hasLimit || omitLimit {
		return 0
	}
	remaining := max(req.limit-alreadyCollected, 1)
	if serverMaxLimit > 0 {
		return min(remaining, serverMaxLimit)
	}
	return remaining
}
