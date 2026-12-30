package telemetry

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// AttemptLogRecord is one log line decoded from the telemetry attempt log SSE stream.
type AttemptLogRecord struct {
	Offset  int64  `json:"offset"`
	Message string `json:"message"`
}

// LogStreamClientOptions configures FollowAttemptLogStream with transport and
// retry callbacks supplied by the caller (e.g. chef-cli).
type LogStreamClientOptions struct {
	AttemptID     string
	InitialCursor string
	RetryDelay    time.Duration
	MaxRetries    int
	Open          func(ctx context.Context, path string, hdr http.Header) (*http.Response, error)
	ReadBody      func(res *http.Response) ([]byte, error)
	HandleError   func(path string, res *http.Response, body []byte) error
	IsTransient   func(err error) bool
	WrapReadError func(path string, err error) error
	Backoff       func(base time.Duration, attempt int) time.Duration
	Sleep         func(ctx context.Context, d time.Duration) bool
	OnRecord      func(rec AttemptLogRecord) error
}

// AttemptLogsStreamPath returns the telemetry SSE stream path for attemptID.
func AttemptLogsStreamPath(attemptID, cursor string) string {
	path := "/v1/telemetry/attempts/" + attemptID + "/logs/stream"
	if cursor != "" {
		q := url.Values{}
		q.Set("cursor", cursor)
		path += "?" + q.Encode()
	}
	return path
}

// FollowAttemptLogStream consumes GET /v1/telemetry/attempts/{attId}/logs/stream
// with Last-Event-ID resume and bounded reconnects. It returns fallback=true
// when the server responds with HTTP 404, 501, or a non-SSE Content-Type so
// callers can transparently fall back to HTTP polling.
func FollowAttemptLogStream(ctx context.Context, opts LogStreamClientOptions) (bool, string, error) {
	cursor := opts.InitialCursor
	retryDelay := opts.RetryDelay
	consecutive := 0
	for {
		done, fallback, progressed, nextCursor, nextRetry, err := streamAttemptLogsOnce(ctx, opts, cursor)
		if nextCursor != "" {
			cursor = nextCursor
		}
		if nextRetry > 0 {
			retryDelay = nextRetry
		}
		if fallback {
			return true, cursor, nil
		}
		if done || ctx.Err() != nil {
			return false, cursor, nil //nolint:nilerr // clean stream termination on completion or caller cancellation
		}
		if progressed {
			consecutive = 0
		}
		if err != nil && !opts.IsTransient(err) {
			return false, cursor, err
		}
		consecutive++
		if consecutive > opts.MaxRetries {
			if err != nil {
				return false, cursor, err
			}
			return false, cursor, fmt.Errorf("attempt log stream closed unexpectedly after %d retries", opts.MaxRetries)
		}
		if !opts.Sleep(ctx, opts.Backoff(retryDelay, consecutive)) {
			return false, cursor, nil
		}
	}
}

func streamAttemptLogsOnce(
	ctx context.Context,
	opts LogStreamClientOptions,
	cursor string,
) (done bool, fallback bool, progressed bool, nextCursor string, retryDelay time.Duration, err error) {
	path := AttemptLogsStreamPath(opts.AttemptID, cursor)
	hdr := http.Header{"Accept": []string{"text/event-stream"}}
	if cursor != "" {
		hdr.Set("Last-Event-ID", cursor)
	}
	res, err := opts.Open(ctx, path, hdr)
	if err != nil {
		return false, false, false, cursor, 0, err
	}
	if res.StatusCode == http.StatusNotFound || res.StatusCode == http.StatusNotImplemented {
		_, _ = opts.ReadBody(res)
		return false, true, false, cursor, 0, nil
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		body, readErr := opts.ReadBody(res)
		if readErr != nil {
			return false, false, false, cursor, 0, readErr
		}
		return false, false, false, cursor, 0, opts.HandleError(path, res, body)
	}
	contentType := strings.ToLower(strings.TrimSpace(res.Header.Get("Content-Type")))
	if !strings.HasPrefix(contentType, "text/event-stream") {
		_, _ = opts.ReadBody(res)
		return false, true, false, cursor, 0, nil
	}
	defer func() { _ = res.Body.Close() }()
	return consumeAttemptLogStream(ctx, path, cursor, res.Body, opts)
}

func consumeAttemptLogStream(
	ctx context.Context,
	path string,
	cursor string,
	body io.Reader,
	opts LogStreamClientOptions,
) (done bool, fallback bool, progressed bool, nextCursor string, retryDelay time.Duration, err error) {
	reader := NewSSEReader(body)
	for {
		if ctx.Err() != nil {
			return true, false, progressed, cursor, reader.LastRetry(), nil //nolint:nilerr // clean stream stop on caller context cancellation
		}
		ev, readErr := reader.Next()
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				return false, false, progressed, cursor, reader.LastRetry(), nil
			}
			return false, false, progressed, cursor, reader.LastRetry(), opts.WrapReadError(path, readErr)
		}
		if ev.Event == "terminal" {
			return true, false, true, cursor, reader.LastRetry(), nil
		}
		if (ev.Event != "" && ev.Event != "log") || len(ev.Data) == 0 {
			continue
		}
		updated, emitErr := handleAttemptLogEvent(path, cursor, ev, opts.OnRecord)
		if emitErr != nil {
			return false, false, progressed, cursor, reader.LastRetry(), emitErr
		}
		cursor = updated
		progressed = true
	}
}

type rawAttemptLogRecord struct {
	Offset  *int64 `json:"offset"`
	Message string `json:"message"`
}

func nextMonotonicLogCursor(current, eventID string, explicitOffset *int64) string {
	var (
		candidate int64
		hasCand   bool
	)
	if trimmedID := strings.TrimSpace(eventID); trimmedID != "" {
		if parsed, err := strconv.ParseInt(trimmedID, 10, 64); err == nil && parsed >= 0 {
			candidate = parsed
			hasCand = true
		}
	}
	if !hasCand && explicitOffset != nil && *explicitOffset >= 0 {
		candidate = *explicitOffset
		hasCand = true
	}
	if !hasCand {
		return current
	}
	if trimmedCur := strings.TrimSpace(current); trimmedCur != "" {
		if curVal, err := strconv.ParseInt(trimmedCur, 10, 64); err == nil && candidate < curVal {
			return current
		}
	}
	return strconv.FormatInt(candidate, 10)
}

func handleAttemptLogEvent(path, currentCursor string, ev SSEEvent, onRecord func(AttemptLogRecord) error) (string, error) {
	var raw rawAttemptLogRecord
	if err := json.Unmarshal(ev.Data, &raw); err != nil {
		return "", fmt.Errorf("decode %s log event: %w", path, err)
	}
	rec := AttemptLogRecord{Message: raw.Message}
	if raw.Offset != nil {
		rec.Offset = *raw.Offset
	}
	if err := onRecord(rec); err != nil {
		return "", err
	}
	return nextMonotonicLogCursor(currentCursor, ev.ID, raw.Offset), nil
}
