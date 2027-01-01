package telemetry

import (
	"context"
	"encoding/json"
	"fmt"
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
	return FollowSSEStream(ctx, SSEFollowOptions{
		StreamName:    "attempt log",
		InitialCursor: opts.InitialCursor,
		RetryDelay:    opts.RetryDelay,
		MaxRetries:    opts.MaxRetries,
		BuildPath: func(cursor string) string {
			return AttemptLogsStreamPath(opts.AttemptID, cursor)
		},
		Open:     opts.Open,
		ReadBody: opts.ReadBody,
		HandleStatus: func(path string, res *http.Response, body []byte) (bool, bool, error) {
			if res.StatusCode == http.StatusNotFound || res.StatusCode == http.StatusNotImplemented {
				return false, true, nil
			}
			return false, false, opts.HandleError(path, res, body)
		},
		HandleNonSSE: func(_, _ string) (bool, error) {
			return true, nil
		},
		IsTransient:   opts.IsTransient,
		WrapReadError: opts.WrapReadError,
		Backoff:       opts.Backoff,
		Sleep:         opts.Sleep,
		OnEvent: func(path, cursor string, ev SSEEvent) (SSEEventOutcome, error) {
			if ev.Event == "terminal" {
				return SSEEventOutcome{Cursor: cursor, Done: true, Progressed: true}, nil
			}
			if (ev.Event != "" && ev.Event != "log") || len(ev.Data) == 0 {
				return SSEEventOutcome{Cursor: cursor}, nil
			}
			updated, emitErr := handleAttemptLogEvent(path, cursor, ev, opts.OnRecord)
			if emitErr != nil {
				return SSEEventOutcome{Cursor: cursor}, emitErr
			}
			return SSEEventOutcome{Cursor: updated, Progressed: true}, nil
		},
	})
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
