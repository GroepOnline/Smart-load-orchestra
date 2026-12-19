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

	"github.com/spf13/pflag"
)

type dlqSummaryItem struct {
	EventID       string `json:"event_id"`
	Endpoint      string `json:"endpoint"`
	EventType     string `json:"event_type"`
	StatusCode    int    `json:"status_code"`
	LastError     string `json:"last_error"`
	Attempts      int    `json:"attempts"`
	FirstFailedAt string `json:"first_failed_at"`
	LastFailedAt  string `json:"last_failed_at"`
	PayloadSHA256 string `json:"payload_sha256"`
	PayloadBytes  int    `json:"payload_bytes"`
}

type dlqListPage struct {
	Items      []dlqSummaryItem `json:"items"`
	NextCursor string           `json:"next_cursor,omitempty"`
	TotalDepth int              `json:"total_depth"`
}

type dlqListRequest struct {
	endpoint string
	subID    string
	cursor   string
	limit    int
	hasLimit bool
	all      bool
}

type dlqReplayRequest struct {
	endpoint       string
	subID          string
	eventID        string
	oldest         int
	hasEventID     bool
	hasOldest      bool
	dryRun         bool
	stopOn4xx      bool
	idempotencyKey string
	explicitKey    bool
}

type dlqDryRunReport struct {
	SubscriptionID string           `json:"subscription_id"`
	DryRun         bool             `json:"dry_run"`
	TotalDepth     int              `json:"total_depth,omitempty"`
	Count          int              `json:"count"`
	EventIDs       []string         `json:"event_ids"`
	Items          []dlqSummaryItem `json:"items,omitempty"`
}

type dlqProblem struct {
	Title            string `json:"title,omitempty"`
	Status           int    `json:"status,omitempty"`
	Detail           string `json:"detail,omitempty"`
	Code             string `json:"code,omitempty"`
	FailureClass     string `json:"failure_class,omitempty"`
	Retryable        *bool  `json:"retryable,omitempty"`
	DownstreamStatus int    `json:"downstream_status,omitempty"`
}

type dlqReplayOutcome struct {
	EventID          string `json:"event_id"`
	Status           string `json:"status"`
	StatusCode       int    `json:"status_code,omitempty"`
	Code             string `json:"code,omitempty"`
	FailureClass     string `json:"failure_class,omitempty"`
	DownstreamStatus int    `json:"downstream_status,omitempty"`
	Retryable        *bool  `json:"retryable,omitempty"`
	IdempotencyKey   string `json:"idempotency_key"`
	Error            string `json:"error,omitempty"`
}

type dlqBatchReplayReport struct {
	SubscriptionID string             `json:"subscription_id"`
	Requested      int                `json:"requested"`
	Accepted       int                `json:"accepted"`
	NotFound       int                `json:"not_found,omitempty"`
	Failed         int                `json:"failed"`
	StoppedOn4xx   bool               `json:"stopped_on_4xx,omitempty"`
	Results        []dlqReplayOutcome `json:"results"`
}

func dlqUsage(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage:
  chef-cli dlq list <subId> [--cursor <cursor>] [--limit <n>] [--all] [--endpoint <url>]
  chef-cli dlq replay <subId> --event-id <eventId> [--dry-run] [--idempotency-key <key>] [--endpoint <url>]
  chef-cli dlq replay <subId> --oldest <n> [--dry-run] [--stop-on-4xx] [--endpoint <url>]
`)
}

func extractDLQAction(args []string) (string, []string, bool) {
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			return "", nil, false
		}
		if strings.HasPrefix(arg, "-") {
			if !strings.Contains(arg, "=") && dlqFlagTakesValue(arg) && i+1 < len(args) {
				i++
			}
			continue
		}
		if arg == "list" || arg == "replay" {
			remaining := make([]string, 0, len(args)-1)
			remaining = append(remaining, args[:i]...)
			remaining = append(remaining, args[i+1:]...)
			return arg, remaining, true
		}
		return "", nil, false
	}
	return "", nil, false
}

func dlqFlagTakesValue(flag string) bool {
	switch flag {
	case "--endpoint", "--cursor", "--limit", "--event-id", "--oldest", "--idempotency-key":
		return true
	default:
		return false
	}
}

func dlqCmd(ctx context.Context, args []string, _ io.Reader, stdout, stderr io.Writer) error {
	if len(args) > 0 && (args[0] == "help" || args[0] == "-h" || args[0] == "--help") {
		dlqUsage(stdout)
		return nil
	}
	action, remaining, ok := extractDLQAction(args)
	if !ok {
		dlqUsage(stderr)
		return fmt.Errorf("dlq requires a subcommand (list or replay)")
	}
	if action == "list" {
		return dlqListCmd(ctx, remaining, stdout, stderr)
	}
	return dlqReplayCmd(ctx, remaining, stdout, stderr)
}

func parseDLQListRequest(args []string, stderr io.Writer) (dlqListRequest, error) {
	var zero dlqListRequest
	fs := pflag.NewFlagSet("dlq list", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	cursor := fs.String("cursor", "", "exclusive pagination cursor from the previous page")
	limit := fs.Int("limit", 0, "maximum number of dead letters per page (>= 1; bounded by server page limit)")
	all := fs.Bool("all", false, "follow next_cursor to fetch all dead-letter pages")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return zero, errHelpShown
		}
		return zero, err
	}
	if fs.NArg() != 1 {
		return zero, fmt.Errorf("dlq list requires exactly one subscription id")
	}
	subID, err := resourceID(fs.Arg(0), "subscription id")
	if err != nil {
		return zero, err
	}
	if fs.Changed("limit") && *limit < 1 {
		return zero, fmt.Errorf("--limit must be at least 1")
	}
	ep, err := resolveEndpoint(*endpoint)
	if err != nil {
		return zero, err
	}
	return dlqListRequest{
		endpoint: ep,
		subID:    subID,
		cursor:   strings.TrimSpace(*cursor),
		limit:    *limit,
		hasLimit: fs.Changed("limit"),
		all:      *all,
	}, nil
}

func dlqListPath(subID, cursor string, limit int, hasLimit bool) string {
	path := "/v1/telemetry/dlq/" + subID
	q := url.Values{}
	if cursor != "" {
		q.Set("cursor", cursor)
	}
	if hasLimit {
		q.Set("limit", strconv.Itoa(limit))
	}
	if encoded := q.Encode(); encoded != "" {
		path += "?" + encoded
	}
	return path
}

func fetchDLQPage(ctx context.Context, endpoint, subID, cursor string, limit int, hasLimit bool) (dlqListPage, error) {
	path := dlqListPath(subID, cursor, limit, hasLimit)
	res, err := apiDo(ctx, http.MethodGet, endpoint+path, nil, nil, false)
	if err != nil {
		return dlqListPage{}, err
	}
	body, err := readBody(res)
	if err != nil {
		return dlqListPage{}, err
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return dlqListPage{}, responseError(http.MethodGet, path, res, body)
	}
	var page dlqListPage
	if err := json.Unmarshal(body, &page); err != nil {
		return dlqListPage{}, fmt.Errorf("decode dlq list response: %w", err)
	}
	return page, nil
}

func dlqListCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	req, err := parseDLQListRequest(args, stderr)
	if errors.Is(err, errHelpShown) {
		return nil
	}
	if err != nil {
		return err
	}
	if !req.all {
		return getPath(ctx, req.endpoint, dlqListPath(req.subID, req.cursor, req.limit, req.hasLimit), stdout)
	}
	allItems := make([]dlqSummaryItem, 0)
	totalDepth := 0
	cursor := req.cursor
	seen := map[string]bool{}
	for {
		page, err := fetchDLQPage(ctx, req.endpoint, req.subID, cursor, req.limit, req.hasLimit)
		if err != nil {
			return err
		}
		totalDepth = page.TotalDepth
		allItems = append(allItems, page.Items...)
		if page.NextCursor == "" || seen[page.NextCursor] {
			break
		}
		seen[page.NextCursor] = true
		cursor = page.NextCursor
	}
	return writeJSONLine(stdout, dlqListPage{Items: allItems, TotalDepth: totalDepth})
}

func parseDLQReplayRequest(args []string, stderr io.Writer) (dlqReplayRequest, error) {
	var zero dlqReplayRequest
	fs := pflag.NewFlagSet("dlq replay", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	eventID := fs.String("event-id", "", "single dead-letter event ID to replay")
	oldest := fs.Int("oldest", 0, "replay up to N oldest dead-letter entries")
	dryRun := fs.Bool("dry-run", false, "preview target event IDs without sending POST replay requests")
	stopOn4xx := fs.Bool("stop-on-4xx", false, "halt batch replay on the first non-404 HTTP 4xx rejection (treats 404 ERR_NOT_FOUND as already drained)")
	idempotencyKey := fs.String("idempotency-key", "", "explicit Idempotency-Key header (only valid with --event-id)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return zero, errHelpShown
		}
		return zero, err
	}
	if fs.NArg() != 1 {
		return zero, fmt.Errorf("dlq replay requires exactly one subscription id")
	}
	subID, err := resourceID(fs.Arg(0), "subscription id")
	if err != nil {
		return zero, err
	}
	req := dlqReplayRequest{
		subID:          subID,
		eventID:        strings.TrimSpace(*eventID),
		oldest:         *oldest,
		hasEventID:     fs.Changed("event-id"),
		hasOldest:      fs.Changed("oldest"),
		dryRun:         *dryRun,
		stopOn4xx:      *stopOn4xx,
		idempotencyKey: *idempotencyKey,
		explicitKey:    fs.Changed("idempotency-key"),
	}
	if err := validateDLQReplayFlags(&req); err != nil {
		return zero, err
	}
	ep, err := resolveEndpoint(*endpoint)
	if err != nil {
		return zero, err
	}
	req.endpoint = ep
	return req, nil
}

func validateDLQReplayFlags(req *dlqReplayRequest) error {
	if req.hasEventID && req.hasOldest {
		return fmt.Errorf("--event-id and --oldest cannot be used together")
	}
	if !req.hasEventID && !req.hasOldest {
		return fmt.Errorf("dlq replay requires either --event-id or --oldest")
	}
	if req.hasEventID && req.eventID == "" {
		return fmt.Errorf("--event-id must not be empty")
	}
	if req.hasOldest {
		if req.oldest < 1 {
			return fmt.Errorf("--oldest must be at least 1")
		}
		if req.explicitKey {
			return fmt.Errorf("--idempotency-key cannot be used with --oldest")
		}
		return nil
	}
	key, err := resolveIdempotencyKey("dlq-replay", req.eventID, req.dryRun, req.idempotencyKey, req.explicitKey)
	if err != nil {
		return err
	}
	req.idempotencyKey = key
	return nil
}

func dlqReplayCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	req, err := parseDLQReplayRequest(args, stderr)
	if errors.Is(err, errHelpShown) {
		return nil
	}
	if err != nil {
		return err
	}
	if req.hasEventID {
		return dlqReplaySingle(ctx, req, stdout)
	}
	return dlqReplayOldest(ctx, req, stdout, stderr)
}

func postDLQReplay(ctx context.Context, endpoint, subID, eventID, idemKey string, generatedKey bool) (int, []byte, error) {
	path := "/v1/telemetry/dlq/" + subID + "/replay"
	payload, err := json.Marshal(struct {
		EventID string `json:"event_id"`
	}{EventID: eventID})
	if err != nil {
		return 0, nil, err
	}
	hdr := http.Header{"Idempotency-Key": {idemKey}}
	res, err := apiDo(ctx, http.MethodPost, endpoint+path, payload, hdr, false)
	if err != nil {
		return 0, nil, withReplayHint(err, eventID, idemKey, generatedKey)
	}
	body, err := readBody(res)
	if err != nil {
		return 0, nil, withReplayHint(err, eventID, idemKey, generatedKey)
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return res.StatusCode, body, responseError(http.MethodPost, path, res, body)
	}
	return res.StatusCode, body, nil
}

func withReplayHint(err error, eventID, idemKey string, generatedKey bool) error {
	if !generatedKey {
		return err
	}
	return fmt.Errorf("%w (retry safely with --event-id %s --idempotency-key %s)", err, eventID, idemKey)
}

func dlqReplaySingle(ctx context.Context, req dlqReplayRequest, stdout io.Writer) error {
	if req.dryRun {
		return writeJSONLine(stdout, dlqDryRunReport{
			SubscriptionID: req.subID,
			DryRun:         true,
			Count:          1,
			EventIDs:       []string{req.eventID},
		})
	}
	_, body, err := postDLQReplay(ctx, req.endpoint, req.subID, req.eventID, req.idempotencyKey, !req.explicitKey)
	if err != nil {
		return err
	}
	return writeBody(stdout, body)
}

func fetchOldestDLQEntries(ctx context.Context, endpoint, subID string, count int) ([]dlqSummaryItem, int, error) {
	entries := make([]dlqSummaryItem, 0, count)
	totalDepth := 0
	cursor := ""
	seen := map[string]bool{}
	for len(entries) < count {
		remaining := count - len(entries)
		page, err := fetchDLQPage(ctx, endpoint, subID, cursor, remaining, true)
		if err != nil {
			return nil, 0, err
		}
		totalDepth = page.TotalDepth
		for _, item := range page.Items {
			entries = append(entries, item)
			if len(entries) == count {
				break
			}
		}
		if page.NextCursor == "" || seen[page.NextCursor] {
			break
		}
		seen[page.NextCursor] = true
		cursor = page.NextCursor
	}
	return entries, totalDepth, nil
}

func dlqReplayOldest(ctx context.Context, req dlqReplayRequest, stdout, stderr io.Writer) error {
	entries, totalDepth, err := fetchOldestDLQEntries(ctx, req.endpoint, req.subID, req.oldest)
	if err != nil {
		return err
	}
	if req.dryRun {
		ids := make([]string, 0, len(entries))
		for _, item := range entries {
			ids = append(ids, item.EventID)
		}
		return writeJSONLine(stdout, dlqDryRunReport{
			SubscriptionID: req.subID,
			DryRun:         true,
			TotalDepth:     totalDepth,
			Count:          len(entries),
			EventIDs:       ids,
			Items:          entries,
		})
	}
	return executeDLQBatchReplay(ctx, req, entries, stdout, stderr)
}

func decodeDLQProblem(body []byte) *dlqProblem {
	if len(body) == 0 {
		return nil
	}
	var p dlqProblem
	if err := json.Unmarshal(body, &p); err != nil {
		return nil
	}
	if p.Code == "" && p.FailureClass == "" && p.Retryable == nil && p.DownstreamStatus == 0 && p.Title == "" && p.Detail == "" && p.Status == 0 {
		return nil
	}
	return &p
}

func isReplayNotFound(status int, problem *dlqProblem) bool {
	if status != http.StatusNotFound {
		return false
	}
	if problem == nil {
		return true
	}
	if problem.FailureClass != "" {
		return problem.FailureClass == "not_found"
	}
	return problem.Code == "" || problem.Code == "ERR_NOT_FOUND"
}

func shouldStopOn4xx(status int, problem *dlqProblem) bool {
	if isReplayNotFound(status, problem) {
		return false
	}
	return status >= http.StatusBadRequest && status < http.StatusInternalServerError
}

func buildDLQReplayErrorOutcome(eventID, key string, status int, problem *dlqProblem, replayErr error, notFound bool) dlqReplayOutcome {
	outcome := dlqReplayOutcome{
		EventID:        eventID,
		Status:         "failed",
		StatusCode:     status,
		IdempotencyKey: key,
		Error:          replayErr.Error(),
	}
	if notFound {
		outcome.Status = "not_found"
	}
	if problem != nil {
		outcome.Code = problem.Code
		outcome.FailureClass = problem.FailureClass
		outcome.DownstreamStatus = problem.DownstreamStatus
		outcome.Retryable = problem.Retryable
	}
	if notFound && outcome.FailureClass == "" {
		outcome.FailureClass = "not_found"
	}
	return outcome
}

func executeDLQBatchReplay(ctx context.Context, req dlqReplayRequest, entries []dlqSummaryItem, stdout, stderr io.Writer) error {
	report := dlqBatchReplayReport{
		SubscriptionID: req.subID,
		Requested:      len(entries),
		Results:        make([]dlqReplayOutcome, 0, len(entries)),
	}
	for _, entry := range entries {
		key, err := resolveIdempotencyKey("dlq-replay", entry.EventID, false, "", false)
		if err != nil {
			return err
		}
		status, body, replayErr := postDLQReplay(ctx, req.endpoint, req.subID, entry.EventID, key, true)
		if replayErr == nil {
			report.Accepted++
			report.Results = append(report.Results, dlqReplayOutcome{
				EventID:        entry.EventID,
				Status:         "accepted",
				StatusCode:     status,
				IdempotencyKey: key,
			})
			continue
		}
		problem := decodeDLQProblem(body)
		if isReplayNotFound(status, problem) {
			report.NotFound++
			_, _ = fmt.Fprintf(stderr, "dlq replay warning: %s not found (already drained)\n", entry.EventID)
			report.Results = append(report.Results, buildDLQReplayErrorOutcome(entry.EventID, key, status, problem, replayErr, true))
			continue
		}
		report.Failed++
		var te *transportError
		if errors.As(replayErr, &te) {
			_, _ = fmt.Fprintf(stderr, "dlq replay transport error for %s: %v\n", entry.EventID, replayErr)
		}
		report.Results = append(report.Results, buildDLQReplayErrorOutcome(entry.EventID, key, status, problem, replayErr, false))
		if req.stopOn4xx && shouldStopOn4xx(status, problem) {
			report.StoppedOn4xx = true
			break
		}
	}
	if err := writeJSONLine(stdout, report); err != nil {
		return err
	}
	if report.Failed > 0 {
		return fmt.Errorf("dlq replay: %d of %d deliveries failed", report.Failed, len(report.Results))
	}
	return nil
}

func writeJSONLine(w io.Writer, v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return writeBody(w, raw)
}
