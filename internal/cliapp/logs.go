package cliapp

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

	"github.com/spf13/pflag"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetry"
)

const (
	defaultLogPollInterval = time.Second
	minLogPollInterval     = 100 * time.Millisecond
	maxFollowRetries       = 5
	maxFollowBackoff       = 5 * time.Second
)

type attemptLogRecord struct {
	Offset  int64  `json:"offset"`
	Message string `json:"message"`
}

type attemptLogsPage struct {
	Items      []attemptLogRecord `json:"items"`
	NextCursor string             `json:"next_cursor,omitempty"`
}

type attemptStatusDoc struct {
	State string `json:"state"`
}

type logsRequest struct {
	endpoint        string
	controlFallback bool
	attemptID       string
	jobID           string
	cursor          string
	follow          bool
	asJSON          bool
	all             bool
	pollInterval    time.Duration
}

func logsCmd(ctx context.Context, args []string, _ io.Reader, stdout, stderr io.Writer) error {
	req, err := parseLogsRequest(args, stderr)
	if errors.Is(err, errHelpShown) {
		return nil
	}
	if err != nil {
		return err
	}
	req.attemptID, err = resolveTargetAttemptID(ctx, req.endpoint, req.controlFallback, req.attemptID, req.jobID)
	if err != nil {
		return err
	}
	if req.follow {
		return followAttemptLogs(ctx, req, stdout)
	}
	if req.all {
		return fetchAllAttemptLogs(ctx, req, stdout)
	}
	return telemetryGetPath(ctx, req.endpoint, req.controlFallback, attemptLogsPath(req.attemptID, req.cursor), stdout)
}

func parseLogsRequest(args []string, stderr io.Writer) (logsRequest, error) {
	var zero logsRequest
	fs := pflag.NewFlagSet("logs", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", telemetryEndpointFlagHelp)
	jobIDFlag := fs.String("job", "", "resolve logs for the latest attempt of this job ID (cannot be combined with positional attempt ID)")
	cursor := fs.String("cursor", "", "exclusive log offset cursor to start after")
	follow := fs.Bool("follow", false, "poll and stream log lines as plain text until the attempt reaches a terminal state (pass --json for newline-delimited JSON)")
	asJSON := fs.Bool("json", false, "emit newline-delimited JSON records with offset and message when --follow is set (one-shot and --all always emit JSON)")
	all := fs.Bool("all", false, "follow next_cursor to fetch all log pages as one JSON document (cannot be combined with --follow)")
	pollInterval := fs.Duration("poll-interval", defaultLogPollInterval, "poll interval when --follow is set (clamped to >= 100ms)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return zero, errHelpShown
		}
		return zero, err
	}
	if *all && *follow {
		return zero, fmt.Errorf("--all and --follow cannot be combined")
	}
	attID, jobID, err := parseAttemptOrJobTarget(fs, *jobIDFlag, "logs", "logs id")
	if err != nil {
		return zero, err
	}
	ep, err := resolveTelemetryEndpoint(*endpoint)
	if err != nil {
		return zero, err
	}
	var parsedCursor string
	if fs.Changed("cursor") {
		c := strings.TrimSpace(*cursor)
		n, parseErr := strconv.ParseInt(c, 10, 64)
		if parseErr != nil || n < 0 {
			return zero, fmt.Errorf("invalid --cursor %q: want non-negative integer offset", *cursor)
		}
		parsedCursor = strconv.FormatInt(n, 10)
	}
	interval := *pollInterval
	if interval <= 0 {
		return zero, fmt.Errorf("--poll-interval must be positive")
	}
	if interval < minLogPollInterval {
		interval = minLogPollInterval
	}
	return logsRequest{
		endpoint:        ep.baseURL,
		controlFallback: ep.controlFallback,
		attemptID:       attID,
		jobID:           jobID,
		cursor:          parsedCursor,
		follow:          *follow,
		asJSON:          *asJSON,
		all:             *all,
		pollInterval:    interval,
	}, nil
}

func fetchAllAttemptLogs(ctx context.Context, req logsRequest, stdout io.Writer) error {
	allItems := make([]attemptLogRecord, 0)
	cursor := req.cursor
	seen := map[string]bool{}
	if cursor != "" {
		seen[cursor] = true
	}
	for {
		page, err := callWithFollowRetry(ctx, req.pollInterval, func() (attemptLogsPage, error) {
			return fetchAttemptLogsPage(ctx, req.endpoint, req.controlFallback, req.attemptID, cursor)
		})
		if err != nil {
			return err
		}
		allItems = append(allItems, page.Items...)
		if page.NextCursor == "" || seen[page.NextCursor] {
			break
		}
		seen[page.NextCursor] = true
		cursor = page.NextCursor
	}
	return writeJSONLine(stdout, attemptLogsPage{Items: allItems})
}

func attemptLogsPath(attemptID, cursor string) string {
	path := "/v1/telemetry/attempts/" + attemptID + "/logs"
	if cursor != "" {
		q := url.Values{}
		q.Set("cursor", cursor)
		path += "?" + q.Encode()
	}
	return path
}

func followAttemptLogs(ctx context.Context, req logsRequest, stdout io.Writer) error {
	fallback, cursor, err := telemetry.FollowAttemptLogStream(ctx, telemetry.LogStreamClientOptions{
		AttemptID:     req.attemptID,
		InitialCursor: req.cursor,
		RetryDelay:    req.pollInterval,
		MaxRetries:    maxFollowRetries,
		Open: func(callCtx context.Context, path string, hdr http.Header) (*http.Response, error) {
			return apiDo(callCtx, http.MethodGet, req.endpoint+path, nil, hdr, false)
		},
		ReadBody: readBody,
		HandleError: func(path string, res *http.Response, body []byte) error {
			return annotateTelemetry404(responseError(http.MethodGet, path, res, body), req.controlFallback)
		},
		IsTransient: isTransientFollowError,
		WrapReadError: func(path string, err error) error {
			return &transportError{msg: fmt.Sprintf("read %s stream: %v", path, err), cause: sanitizedTransportCause(err)}
		},
		Backoff: followBackoff,
		Sleep:   sleepWithContext,
		OnRecord: func(rec telemetry.AttemptLogRecord) error {
			_, emitErr := emitLogRecords(stdout, attemptLogsPage{
				Items: []attemptLogRecord{{Offset: rec.Offset, Message: rec.Message}},
			}, "", req.asJSON)
			return emitErr
		},
	})
	if err != nil {
		return err
	}
	if !fallback {
		return nil
	}
	return followAttemptLogsPolling(ctx, req, cursor, stdout)
}

func followAttemptLogsPolling(ctx context.Context, req logsRequest, cursor string, stdout io.Writer) error {
	for {
		page, err := callWithFollowRetry(ctx, req.pollInterval, func() (attemptLogsPage, error) {
			return fetchAttemptLogsPage(ctx, req.endpoint, req.controlFallback, req.attemptID, cursor)
		})
		if err != nil {
			if ctx.Err() != nil {
				return nil //nolint:nilerr // graceful log follow stop on context cancellation
			}
			return err
		}
		var writeErr error
		cursor, writeErr = emitLogRecords(stdout, page, cursor, req.asJSON)
		if writeErr != nil {
			return writeErr
		}
		if page.NextCursor != "" {
			if ctx.Err() != nil {
				return nil //nolint:nilerr // graceful log follow stop on context cancellation
			}
			continue
		}
		terminal, err := callWithFollowRetry(ctx, req.pollInterval, func() (bool, error) {
			return isAttemptTerminal(ctx, req.endpoint, req.controlFallback, req.attemptID)
		})
		if err != nil {
			if ctx.Err() != nil {
				return nil //nolint:nilerr // graceful log follow stop on context cancellation
			}
			return err
		}
		if terminal {
			return drainAttemptLogs(ctx, req, cursor, stdout)
		}
		if !sleepWithContext(ctx, req.pollInterval) {
			return nil
		}
	}
}

func drainAttemptLogs(ctx context.Context, req logsRequest, cursor string, stdout io.Writer) error {
	for {
		page, err := callWithFollowRetry(ctx, req.pollInterval, func() (attemptLogsPage, error) {
			return fetchAttemptLogsPage(ctx, req.endpoint, req.controlFallback, req.attemptID, cursor)
		})
		if err != nil {
			if ctx.Err() != nil {
				return nil //nolint:nilerr // graceful log follow stop on context cancellation
			}
			return err
		}
		cursor, err = emitLogRecords(stdout, page, cursor, req.asJSON)
		if err != nil {
			return err
		}
		if page.NextCursor == "" || ctx.Err() != nil {
			return nil //nolint:nilerr // graceful log follow stop on context cancellation
		}
	}
}

func callWithFollowRetry[T any](ctx context.Context, pollInterval time.Duration, fn func() (T, error)) (T, error) {
	var zero T
	for consecutive := 0; ; {
		val, err := fn()
		if err == nil {
			return val, nil
		}
		if ctx.Err() != nil {
			return zero, ctx.Err()
		}
		if !isTransientFollowError(err) || consecutive >= maxFollowRetries {
			return zero, err
		}
		consecutive++
		if !sleepWithContext(ctx, followBackoff(pollInterval, consecutive)) {
			return zero, ctx.Err()
		}
	}
}

func isTransientFollowError(err error) bool {
	if err == nil {
		return false
	}
	if statusErr, ok := errors.AsType[*httpStatusError](err); ok {
		return isRetryableHTTPStatus(statusErr.statusCode)
	}
	var transErr *transportError
	return errors.As(err, &transErr)
}

func followBackoff(pollInterval time.Duration, attempt int) time.Duration {
	delay := pollInterval
	for i := 1; i < attempt && delay < maxFollowBackoff; i++ {
		if delay > maxFollowBackoff/2 {
			return maxFollowBackoff
		}
		delay *= 2
	}
	if delay > maxFollowBackoff {
		return maxFollowBackoff
	}
	return delay
}

func emitLogRecords(stdout io.Writer, page attemptLogsPage, cursor string, asJSON bool) (string, error) {
	for _, item := range page.Items {
		if asJSON {
			if err := writeJSONLine(stdout, item); err != nil {
				return cursor, err
			}
			continue
		}
		if strings.HasSuffix(item.Message, "\n") {
			if _, err := io.WriteString(stdout, item.Message); err != nil {
				return cursor, err
			}
		} else {
			if _, err := fmt.Fprintln(stdout, item.Message); err != nil {
				return cursor, err
			}
		}
	}
	if page.NextCursor != "" {
		return page.NextCursor, nil
	}
	if len(page.Items) > 0 {
		return strconv.FormatInt(page.Items[len(page.Items)-1].Offset, 10), nil
	}
	return cursor, nil
}

func fetchAttemptLogsPage(ctx context.Context, endpoint string, controlFallback bool, attemptID, cursor string) (attemptLogsPage, error) {
	path := attemptLogsPath(attemptID, cursor)
	body, err := telemetryGetJSONBody(ctx, endpoint, controlFallback, path)
	if err != nil {
		return attemptLogsPage{}, err
	}
	var page attemptLogsPage
	if err := json.Unmarshal(body, &page); err != nil {
		return attemptLogsPage{}, fmt.Errorf("decode %s response: %w", path, err)
	}
	return page, nil
}

func isAttemptTerminal(ctx context.Context, endpoint string, controlFallback bool, attemptID string) (bool, error) {
	path := "/v1/telemetry/attempts/" + attemptID
	body, err := telemetryGetJSONBody(ctx, endpoint, controlFallback, path)
	if err != nil {
		return false, err
	}
	var doc attemptStatusDoc
	if err := json.Unmarshal(body, &doc); err != nil {
		return false, fmt.Errorf("decode %s response: %w", path, err)
	}
	switch domain.AttemptState(doc.State) {
	case domain.AttemptSucceeded, domain.AttemptFailed, domain.AttemptCancelled:
		return true, nil
	default:
		return false, nil
	}
}

func getJSONBody(ctx context.Context, endpoint, path string) ([]byte, error) {
	res, err := apiDo(ctx, http.MethodGet, endpoint+path, nil, nil, false)
	if err != nil {
		return nil, err
	}
	body, err := readBody(res)
	_ = res.Body.Close()
	if err != nil {
		return nil, err
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return nil, responseError(http.MethodGet, path, res, body)
	}
	return body, nil
}

func sleepWithContext(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
