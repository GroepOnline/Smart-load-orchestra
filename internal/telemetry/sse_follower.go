package telemetry

import (
	"context"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strings"
	"time"
)

const (
	minImmediateStatusRetries = 2
	maxSSEErrorBodyBytes      = 1 << 20
)

// SSEEventOutcome describes how FollowSSEStream should update cursor, progress,
// and completion state after handling one decoded SSEEvent.
type SSEEventOutcome struct {
	Cursor     string
	CursorSet  bool
	Done       bool
	Progressed bool
}

// SSEFollowOptions configures FollowSSEStream with transport, HTTP response
// handling, event dispatch, and bounded reconnect callbacks.
type SSEFollowOptions struct {
	// StreamName identifies the stream in default error messages (for example
	// "event" or "attempt log").
	StreamName    string
	InitialCursor string
	RetryDelay    time.Duration
	MaxRetries    int

	BuildPath     func(cursor string) string
	Open          func(ctx context.Context, path string, hdr http.Header) (*http.Response, error)
	ReadBody      func(res *http.Response) ([]byte, error)
	HandleStatus  func(path string, res *http.Response, body []byte) (retryNow bool, fallback bool, err error)
	HandleNonSSE  func(path, contentType string) (fallback bool, err error)
	IsTransient   func(err error) bool
	WrapReadError func(path string, err error) error
	Backoff       func(base time.Duration, attempt int) time.Duration
	Sleep         func(ctx context.Context, d time.Duration) bool
	OnReconnect   func(attempt, maxRetries int, delay time.Duration, cursor string, err error)
	OnEvent       func(path, cursor string, ev SSEEvent) (SSEEventOutcome, error)
}

type sseAttemptResult struct {
	done       bool
	fallback   bool
	progressed bool
	cursor     string
	cursorSet  bool
	retryDelay time.Duration
	err        error
}

// FollowSSEStream connects to a Server-Sent Events endpoint, validates
// Content-Type, reads frames via NewSSEReader, and manages bounded reconnects
// with Last-Event-ID resume and server retry hints.
func FollowSSEStream(ctx context.Context, opts SSEFollowOptions) (bool, string, error) {
	cursor := opts.InitialCursor
	retryDelay := opts.RetryDelay
	consecutive := 0
	for {
		res := streamSSEOnce(ctx, opts, cursor)
		if res.cursorSet || res.cursor != "" {
			cursor = res.cursor
		}
		if res.retryDelay > 0 {
			retryDelay = res.retryDelay
		}
		if res.fallback {
			return true, cursor, nil
		}
		if res.done || ctx.Err() != nil {
			return false, cursor, nil //nolint:nilerr // clean stream termination on completion or caller cancellation
		}
		if res.progressed {
			consecutive = 0
		}
		if res.err != nil && !isTransientSSEError(opts.IsTransient, res.err) {
			return false, cursor, res.err
		}
		consecutive++
		if consecutive > opts.MaxRetries {
			return false, cursor, exhaustedStreamError(opts.StreamName, opts.MaxRetries, res.err)
		}
		delay := computeSSEBackoff(opts.Backoff, retryDelay, consecutive)
		if opts.OnReconnect != nil {
			opts.OnReconnect(consecutive, opts.MaxRetries, delay, cursor, res.err)
		}
		if !sleepSSE(ctx, opts.Sleep, delay) {
			return false, cursor, nil
		}
	}
}

func streamSSEOnce(ctx context.Context, opts SSEFollowOptions, cursor string) sseAttemptResult {
	limit := max(opts.MaxRetries, minImmediateStatusRetries)
	for immediateRetries := 0; ; immediateRetries++ {
		if ctx.Err() != nil {
			return sseAttemptResult{done: true, cursor: cursor}
		}
		res, path, retryNow, fallback, err := openSSEAttempt(ctx, opts, cursor)
		if retryNow {
			if ctx.Err() != nil {
				return sseAttemptResult{done: true, cursor: cursor}
			}
			if immediateRetries >= limit {
				if err == nil {
					err = fmt.Errorf("exceeded immediate status retry limit (%d) for %s", limit, path)
				}
				return sseAttemptResult{cursor: cursor, err: err}
			}
			continue
		}
		if fallback {
			return sseAttemptResult{fallback: true, cursor: cursor}
		}
		if err != nil {
			return sseAttemptResult{cursor: cursor, err: err}
		}
		defer func() { _ = res.Body.Close() }()
		return consumeSSEStream(ctx, path, cursor, res.Body, opts)
	}
}

func openSSEAttempt(
	ctx context.Context,
	opts SSEFollowOptions,
	cursor string,
) (resp *http.Response, path string, retryNow bool, fallback bool, err error) {
	path = opts.BuildPath(cursor)
	hdr := http.Header{"Accept": []string{"text/event-stream"}}
	if cursor != "" {
		hdr.Set("Last-Event-ID", cursor)
	}
	res, openErr := opts.Open(ctx, path, hdr)
	if openErr != nil {
		return nil, path, false, false, openErr
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		body, readErr := readSSEResponseBody(opts.ReadBody, res)
		if readErr != nil {
			return nil, path, false, false, readErr
		}
		if opts.HandleStatus != nil {
			rNow, fb, statusErr := opts.HandleStatus(path, res, body)
			return nil, path, rNow, fb, statusErr
		}
		return nil, path, false, false, fmt.Errorf("unexpected HTTP %d for %s", res.StatusCode, path)
	}
	rawCT := strings.TrimSpace(res.Header.Get("Content-Type"))
	if !isSSEContentType(rawCT) {
		_ = res.Body.Close()
		if opts.HandleNonSSE != nil {
			fb, ctErr := opts.HandleNonSSE(path, rawCT)
			return nil, path, false, fb, ctErr
		}
		return nil, path, false, false, nonSSEContentTypeError(path, rawCT)
	}
	return res, path, false, false, nil
}

func consumeSSEStream(
	ctx context.Context,
	path string,
	cursor string,
	body io.Reader,
	opts SSEFollowOptions,
) sseAttemptResult {
	reader := NewSSEReader(body)
	var (
		progressed bool
		cursorSet  bool
	)
	for {
		if ctx.Err() != nil {
			return sseAttemptResult{done: true, progressed: progressed, cursor: cursor, cursorSet: cursorSet, retryDelay: reader.LastRetry()}
		}
		ev, readErr := reader.Next()
		if readErr != nil {
			if ctx.Err() != nil {
				return sseAttemptResult{done: true, progressed: progressed, cursor: cursor, cursorSet: cursorSet, retryDelay: reader.LastRetry()}
			}
			if errors.Is(readErr, io.EOF) {
				return sseAttemptResult{progressed: progressed, cursor: cursor, cursorSet: cursorSet, retryDelay: reader.LastRetry()}
			}
			return sseAttemptResult{
				progressed: progressed,
				cursor:     cursor,
				cursorSet:  cursorSet,
				retryDelay: reader.LastRetry(),
				err:        wrapSSEReadError(opts.WrapReadError, path, readErr),
			}
		}
		outcome, emitErr := opts.OnEvent(path, cursor, ev)
		if outcome.CursorSet || outcome.Cursor != "" {
			cursor = outcome.Cursor
			cursorSet = true
		}
		if outcome.Progressed {
			progressed = true
		}
		if emitErr != nil {
			return sseAttemptResult{progressed: progressed, cursor: cursor, cursorSet: cursorSet, retryDelay: reader.LastRetry(), err: emitErr}
		}
		if outcome.Done {
			return sseAttemptResult{done: true, progressed: progressed, cursor: cursor, cursorSet: cursorSet, retryDelay: reader.LastRetry()}
		}
	}
}

func isSSEContentType(headerVal string) bool {
	if headerVal == "" {
		return false
	}
	mediaType, _, err := mime.ParseMediaType(headerVal)
	return err == nil && mediaType == "text/event-stream"
}

func nonSSEContentTypeError(path, rawCT string) error {
	if rawCT == "" {
		rawCT = "<missing>"
	}
	return fmt.Errorf("unexpected Content-Type %q for %s: want text/event-stream", rawCT, path)
}

func readSSEResponseBody(readBody func(*http.Response) ([]byte, error), res *http.Response) ([]byte, error) {
	if readBody != nil {
		body, err := readBody(res)
		_ = res.Body.Close()
		return body, err
	}
	defer func() { _ = res.Body.Close() }()
	return io.ReadAll(io.LimitReader(res.Body, maxSSEErrorBodyBytes))
}

func isTransientSSEError(fn func(error) bool, err error) bool {
	if fn == nil {
		return false
	}
	return fn(err)
}

func wrapSSEReadError(fn func(string, error) error, path string, err error) error {
	if fn == nil {
		return err
	}
	return fn(path, err)
}

func computeSSEBackoff(fn func(time.Duration, int) time.Duration, base time.Duration, attempt int) time.Duration {
	if fn == nil {
		return base
	}
	return fn(base, attempt)
}

func sleepSSE(ctx context.Context, fn func(context.Context, time.Duration) bool, d time.Duration) bool {
	if fn != nil {
		return fn(ctx, d)
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func exhaustedStreamError(streamName string, maxRetries int, lastErr error) error {
	if lastErr != nil {
		return lastErr
	}
	name := strings.TrimSpace(streamName)
	if name == "" {
		name = "SSE"
	}
	return fmt.Errorf("%s stream closed unexpectedly after %d retries", name, maxRetries)
}
