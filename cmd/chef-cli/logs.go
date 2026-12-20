package main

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
)

const (
	defaultLogPollInterval = time.Second
	minLogPollInterval     = 100 * time.Millisecond
	maxFollowRetries       = 5
	maxFollowBackoff       = 5 * time.Second

	logFormatJSON  = "json"
	logFormatJSONL = "jsonl"
	logFormatText  = "text"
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
	endpoint     string
	attemptID    string
	cursor       string
	follow       bool
	all          bool
	format       string
	pollInterval time.Duration
}

func logsCmd(ctx context.Context, args []string, _ io.Reader, stdout, stderr io.Writer) error {
	req, err := parseLogsRequest(args, stderr)
	if errors.Is(err, errHelpShown) {
		return nil
	}
	if err != nil {
		return err
	}
	if req.follow {
		return followAttemptLogs(ctx, req, stdout)
	}
	if req.all {
		return fetchAllAttemptLogs(ctx, req, stdout)
	}
	if req.format == logFormatJSON {
		return getPath(ctx, req.endpoint, attemptLogsPath(req.attemptID, req.cursor), stdout)
	}
	page, err := fetchAttemptLogsPage(ctx, req.endpoint, req.attemptID, req.cursor)
	if err != nil {
		return err
	}
	return writeLogRecords(stdout, page.Items, req.format)
}

func parseLogsRequest(args []string, stderr io.Writer) (logsRequest, error) {
	var zero logsRequest
	fs := pflag.NewFlagSet("logs", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	cursor := fs.String("cursor", "", "exclusive log offset cursor to start after")
	all := fs.Bool("all", false, "follow next_cursor to fetch all log pages")
	follow := fs.Bool("follow", false, "poll and stream log records until the attempt reaches a terminal state (defaults to --format jsonl)")
	format := fs.String("format", "", "output format: json, jsonl, or text (default: json; jsonl with --follow)")
	pollInterval := fs.Duration("poll-interval", defaultLogPollInterval, "poll and retry base interval for --follow and --all (clamped to >= 100ms)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return zero, errHelpShown
		}
		return zero, err
	}
	if fs.NArg() != 1 {
		return zero, fmt.Errorf("logs requires exactly one attempt id")
	}
	attID, err := resourceID(fs.Arg(0), "logs id")
	if err != nil {
		return zero, err
	}
	if *all && *follow {
		return zero, fmt.Errorf("--all and --follow are mutually exclusive")
	}
	resolvedFormat, err := resolveLogsFormat(fs.Changed("format"), *format, *follow)
	if err != nil {
		return zero, err
	}
	parsedCursor, err := parseLogsCursor(fs.Changed("cursor"), *cursor)
	if err != nil {
		return zero, err
	}
	interval := *pollInterval
	if interval <= 0 {
		return zero, fmt.Errorf("--poll-interval must be positive")
	}
	if interval < minLogPollInterval {
		interval = minLogPollInterval
	}
	ep, err := resolveEndpoint(*endpoint)
	if err != nil {
		return zero, err
	}
	return logsRequest{
		endpoint:     ep,
		attemptID:    attID,
		cursor:       parsedCursor,
		follow:       *follow,
		all:          *all,
		format:       resolvedFormat,
		pollInterval: interval,
	}, nil
}

func resolveLogsFormat(changed bool, raw string, follow bool) (string, error) {
	if !changed {
		if follow {
			return logFormatJSONL, nil
		}
		return logFormatJSON, nil
	}
	val := strings.TrimSpace(raw)
	switch val {
	case logFormatJSON:
		if follow {
			return "", fmt.Errorf("--format json cannot be used with --follow; use --format jsonl or --format text")
		}
		return logFormatJSON, nil
	case logFormatJSONL, logFormatText:
		return val, nil
	default:
		return "", fmt.Errorf("invalid --format %q: want json, jsonl, or text", raw)
	}
}

func parseLogsCursor(changed bool, raw string) (string, error) {
	if !changed {
		return "", nil
	}
	c := strings.TrimSpace(raw)
	n, err := strconv.ParseInt(c, 10, 64)
	if err != nil || n < 0 {
		return "", fmt.Errorf("invalid --cursor %q: want non-negative integer offset", raw)
	}
	return strconv.FormatInt(n, 10), nil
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
			return fetchAttemptLogsPage(ctx, req.endpoint, req.attemptID, cursor)
		})
		if err != nil {
			return err
		}
		if req.format == logFormatJSON {
			allItems = append(allItems, page.Items...)
		} else if err := writeLogRecords(stdout, page.Items, req.format); err != nil {
			return err
		}
		if page.NextCursor == "" || seen[page.NextCursor] {
			break
		}
		seen[page.NextCursor] = true
		cursor = page.NextCursor
	}
	if req.format == logFormatJSON {
		return writeJSONLine(stdout, attemptLogsPage{Items: allItems})
	}
	return nil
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
	cursor := req.cursor
	for {
		page, err := callWithFollowRetry(ctx, req.pollInterval, func() (attemptLogsPage, error) {
			return fetchAttemptLogsPage(ctx, req.endpoint, req.attemptID, cursor)
		})
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		var writeErr error
		cursor, writeErr = emitLogRecords(stdout, page, cursor, req.format)
		if writeErr != nil {
			return writeErr
		}
		if page.NextCursor != "" {
			if ctx.Err() != nil {
				return nil
			}
			continue
		}
		terminal, err := callWithFollowRetry(ctx, req.pollInterval, func() (bool, error) {
			return isAttemptTerminal(ctx, req.endpoint, req.attemptID)
		})
		if err != nil {
			if ctx.Err() != nil {
				return nil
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
			return fetchAttemptLogsPage(ctx, req.endpoint, req.attemptID, cursor)
		})
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		cursor, err = emitLogRecords(stdout, page, cursor, req.format)
		if err != nil {
			return err
		}
		if page.NextCursor == "" || ctx.Err() != nil {
			return nil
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
	var statusErr *httpStatusError
	if errors.As(err, &statusErr) {
		return statusErr.statusCode == http.StatusTooManyRequests || statusErr.statusCode >= http.StatusInternalServerError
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

func emitLogRecords(stdout io.Writer, page attemptLogsPage, cursor, format string) (string, error) {
	if err := writeLogRecords(stdout, page.Items, format); err != nil {
		return cursor, err
	}
	if page.NextCursor != "" {
		return page.NextCursor, nil
	}
	if len(page.Items) > 0 {
		return strconv.FormatInt(page.Items[len(page.Items)-1].Offset, 10), nil
	}
	return cursor, nil
}

func writeLogRecords(stdout io.Writer, items []attemptLogRecord, format string) error {
	for _, item := range items {
		if format == logFormatText {
			if strings.HasSuffix(item.Message, "\n") {
				if _, err := io.WriteString(stdout, item.Message); err != nil {
					return err
				}
			} else if _, err := fmt.Fprintln(stdout, item.Message); err != nil {
				return err
			}
			continue
		}
		if err := writeJSONLine(stdout, item); err != nil {
			return err
		}
	}
	return nil
}

func fetchAttemptLogsPage(ctx context.Context, endpoint, attemptID, cursor string) (attemptLogsPage, error) {
	path := attemptLogsPath(attemptID, cursor)
	body, err := getJSONBody(ctx, endpoint, path)
	if err != nil {
		return attemptLogsPage{}, err
	}
	var page attemptLogsPage
	if err := json.Unmarshal(body, &page); err != nil {
		return attemptLogsPage{}, fmt.Errorf("decode %s response: %w", path, err)
	}
	return page, nil
}

func isAttemptTerminal(ctx context.Context, endpoint, attemptID string) (bool, error) {
	path := "/v1/telemetry/attempts/" + attemptID
	body, err := getJSONBody(ctx, endpoint, path)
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
